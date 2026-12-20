"""Reusable immutable fixtures for AirSQL static SQL analysis tests."""

from __future__ import annotations

from dataclasses import dataclass
from typing import TYPE_CHECKING, Any, Literal

if TYPE_CHECKING:
    from collections.abc import Mapping

    from airsql.analysis.types import (
        SchemaCatalogInput,
        TableColumnsInput,
        TableIdentifier,
    )

type DialectName = Literal['postgres', 'bigquery']


@dataclass(frozen=True, slots=True)
class ExpectedSource:
    """Expected bound physical table source."""

    qualified_name: str
    alias: str | None = None
    has_explicit_alias: bool | None = None
    scope_kind: str | None = None
    is_schema_known: bool | None = None


@dataclass(frozen=True, slots=True)
class ExpectedEdge:
    """Expected column lineage edge."""

    output_column: str
    source: str
    source_column: str
    transformation: Literal['direct', 'computed', 'unknown'] = 'direct'
    via_ctes: tuple[str, ...] = ()


@dataclass(frozen=True, slots=True)
class SourceBindingFixture:
    """Fixture describing SQL, schema, and expected bound physical sources."""

    name: str
    dialect: DialectName
    sql: str
    schema: SchemaCatalogInput | None = None
    default_catalog: str | None = None
    default_schema: str | None = None
    expected_sources: tuple[ExpectedSource, ...] = ()
    expected_ctes: tuple[str, ...] = ()
    expect_shadowing_cte: str | None = None


@dataclass(frozen=True, slots=True)
class LineageFixture:
    """Fixture describing SQL, schema, and expected column lineage edges."""

    name: str
    dialect: DialectName
    sql: str
    schema: SchemaCatalogInput | None = None
    default_catalog: str | None = None
    default_schema: str | None = None
    expected_edges: tuple[ExpectedEdge, ...] = ()
    expected_output_names: tuple[str, ...] = ()
    require_exact_edges: bool = True


@dataclass(frozen=True, slots=True)
class RewriteFixture:
    """Fixture describing a table rewrite scenario and assertions."""

    name: str
    dialect: DialectName
    sql: str
    replacements: tuple[tuple[str, str], ...]
    default_catalog: str | None = None
    default_schema: str | None = None
    preserve_implicit_alias: bool = True
    expected_rewrites: int = 1
    expected_implicit_aliases: tuple[bool, ...] = ()
    expected_substrings: tuple[str, ...] = ()
    forbidden_substrings: tuple[str, ...] = ()
    expected_preserved_ctes: tuple[str, ...] = ()
    expected_parameter_raws: tuple[str, ...] = ()


@dataclass(frozen=True, slots=True)
class RejectedSQLFixture:
    """Fixture describing SQL or dialect input that analysis must reject."""

    name: str
    dialect: str
    sql: str
    expected_error_name: str
    match: str | None = None


# ---------------------------------------------------------------------------
# Reusable schemas
# ---------------------------------------------------------------------------

PG_USERS_COLS: dict[str, str] = {
    'id': 'int',
    'email': 'text',
    'country': 'text',
}
PG_ORDERS_COLS: dict[str, str] = {
    'id': 'int',
    'user_id': 'int',
    'amount': 'numeric',
    'status': 'text',
    'created_at': 'timestamp',
}
PG_PAYMENTS_COLS: dict[str, str] = {
    'id': 'int',
    'order_id': 'int',
    'paid_amount': 'numeric',
}
PG_ANALYTICS_SCHEMA: dict[
    str | TableIdentifier, TableColumnsInput | Mapping[str, Any]
] = {
    'public.users': PG_USERS_COLS,
    'public.orders': PG_ORDERS_COLS,
    'public.payments': PG_PAYMENTS_COLS,
    'sales.orders': PG_ORDERS_COLS,
    'archive.orders': PG_ORDERS_COLS,
}

PG_MIXED_SCHEMA: dict[str | TableIdentifier, TableColumnsInput | Mapping[str, Any]] = {
    '"MixedSchema"."MixedTable"': {
        '"MixedId"': 'int',
        '"mixedid"': 'int',
        '"MixedCol"': 'text',
    },
}

BQ_ANALYTICS_SCHEMA: dict[
    str | TableIdentifier, TableColumnsInput | Mapping[str, Any]
] = {
    'my-proj.analytics.users': {
        'id': 'INT64',
        'email': 'STRING',
        'country': 'STRING',
    },
    'my-proj.analytics.orders': {
        'id': 'INT64',
        'user_id': 'INT64',
        'amount': 'FLOAT64',
        'status': 'STRING',
        'tags': 'ARRAY<STRING>',
    },
    'my-proj.analytics.payments': {
        'id': 'INT64',
        'order_id': 'INT64',
        'paid_amount': 'FLOAT64',
    },
    'my-proj.my_ds.orders': {
        'id': 'INT64',
        'amount': 'FLOAT64',
    },
}

BQ_CASE_SCHEMA: dict[str | TableIdentifier, TableColumnsInput | Mapping[str, Any]] = {
    'ds.Orders': {'Id': 'INT64', 'UpperOnly': 'STRING'},
    'ds.orders': {'Id': 'INT64', 'LowerOnly': 'STRING'},
}

# ---------------------------------------------------------------------------
# Multi-CTE analytics pipelines
# ---------------------------------------------------------------------------

SQL_PG_MULTI_CTE = """
WITH base_orders AS (
    SELECT o.id, o.user_id, o.amount
    FROM public.orders o
),
enriched AS (
    SELECT b.id, b.amount, u.email
    FROM base_orders b
    JOIN public.users u ON b.user_id = u.id
)
SELECT e.id, e.email, e.amount * 2 AS doubled_amount
FROM enriched e
""".strip()

SQL_BQ_MULTI_CTE = """
WITH base_orders AS (
    SELECT o.id, o.user_id, o.amount
    FROM `my-proj.analytics.orders` o
),
enriched AS (
    SELECT b.id, b.amount, u.email
    FROM base_orders b
    JOIN `my-proj.analytics.users` u ON b.user_id = u.id
)
SELECT e.id, e.email, e.amount * 2 AS doubled_amount
FROM enriched e
""".strip()

SQL_PG_CTE_SHADOW = """
WITH orders AS (
    SELECT o.id, o.user_id, o.amount
    FROM public.orders o
    WHERE o.status = 'paid'
)
SELECT c.id, r.amount AS raw_amount
FROM orders c
JOIN public.orders r ON c.id = r.id
""".strip()

SQL_PG_NESTED_CTE_SHADOW = """
WITH orders AS (
    SELECT o.id, o.amount
    FROM public.orders o
)
SELECT sub.id, sub.amount
FROM (
    WITH orders AS (
        SELECT o2.id, o2.amount * 10 AS amount
        FROM public.orders o2
    )
    SELECT id, amount FROM orders
) sub
""".strip()

SQL_PG_RECURSIVE_EXPLICIT = """
WITH RECURSIVE t(n) AS (
    SELECT 1
    UNION ALL
    SELECT n + 1 FROM t WHERE n < 5
)
SELECT n FROM t
""".strip()

SQL_PG_RECURSIVE_IMPLICIT = """
WITH RECURSIVE t AS (
    SELECT 1 AS n
    UNION ALL
    SELECT n + 1 FROM t WHERE n < 5
)
SELECT n FROM t
""".strip()

# ---------------------------------------------------------------------------
# Self-joins and same relation name in multiple schemas
# ---------------------------------------------------------------------------

SQL_PG_SELF_JOIN_ALIASED = """
SELECT u1.id AS left_id, u2.id AS right_id
FROM public.users u1
JOIN public.users u2 ON u1.id = u2.id
""".strip()

SQL_PG_SELF_JOIN_UNALIASED = """
SELECT *
FROM public.users
JOIN public.users ON TRUE
""".strip()

SQL_PG_TWO_SCHEMAS_ALIASED = """
SELECT s.id AS sales_id, a.id AS archive_id
FROM sales.orders s
JOIN archive.orders a ON s.id = a.id
""".strip()

SQL_PG_TWO_SCHEMAS_UNALIASED = """
SELECT sales.orders.id AS sales_id, archive.orders.id AS archive_id
FROM sales.orders
JOIN archive.orders ON sales.orders.id = archive.orders.id
""".strip()

# ---------------------------------------------------------------------------
# Quoted identifiers
# ---------------------------------------------------------------------------

SQL_PG_QUOTED_MIXED = (
    'SELECT m."MixedId", m."mixedid", m."MixedCol" FROM "MixedSchema"."MixedTable" m'
)
PG_ESCAPED_QUOTE_IDENTIFIER = '"Odd""Schema"."Odd""Table"'

SQL_BQ_SINGLE_BACKTICK = 'SELECT id, amount FROM `my-proj.analytics.orders`'
SQL_BQ_THREE_BACKTICKS = 'SELECT id, amount FROM `my-proj`.`analytics`.`orders`'
SQL_BQ_PARTIAL_BACKTICK = 'SELECT id, amount FROM `my-proj.my_ds`.orders'

# ---------------------------------------------------------------------------
# Nested & correlated subqueries, derived tables, UNNEST
# ---------------------------------------------------------------------------

SQL_PG_SCALAR_SUBQUERY_QUALIFIED = """
SELECT u.id,
       (SELECT COUNT(*) FROM public.orders o WHERE o.user_id = u.id) AS order_cnt
FROM public.users u
""".strip()

SQL_PG_SCALAR_SUBQUERY_CORRELATED_UNQUALIFIED = """
SELECT id
FROM public.users
WHERE (SELECT COUNT(*) FROM public.orders a WHERE id = a.user_id) > 0
""".strip()

SQL_PG_EXISTS_SUBQUERY = """
SELECT u.id
FROM public.users u
WHERE EXISTS (
    SELECT 1 FROM public.orders o WHERE o.user_id = u.id
)
""".strip()

SQL_PG_IN_SUBQUERY = """
SELECT u.id
FROM public.users u
WHERE u.id IN (SELECT o.user_id FROM public.orders o)
""".strip()

SQL_PG_DERIVED_TABLE = """
SELECT d.id, d.amount
FROM (
    SELECT o.id, o.amount FROM public.orders o WHERE o.status = 'paid'
) d
""".strip()

SQL_BQ_UNNEST = """
SELECT o.id, tag
FROM `my-proj.analytics.orders` o,
UNNEST(o.tags) AS tag
""".strip()

# ---------------------------------------------------------------------------
# Stars & ambiguity
# ---------------------------------------------------------------------------

SQL_PG_STAR_FULL = 'SELECT * FROM public.users'
SQL_PG_QUALIFIED_STAR = 'SELECT u.* FROM public.users u'
SQL_PG_STAR_PARTIAL = (
    'SELECT * FROM public.users u JOIN public.unknown_tbl x ON u.id = x.id'
)
SQL_PG_STAR_UNKNOWN = 'SELECT * FROM public.mystery_table'
SQL_PG_QUALIFIED_STAR_UNKNOWN = 'SELECT m.* FROM public.mystery_table m'
SQL_PG_COUNT_STAR = 'SELECT COUNT(*) AS total FROM public.mystery_table'

SQL_PG_AMBIGUOUS_SHARED = """
SELECT id
FROM public.users u
JOIN public.orders o ON u.id = o.user_id
""".strip()

SQL_PG_AMBIGUOUS_SELF_JOIN = """
SELECT id
FROM public.users u1
JOIN public.users u2 ON u1.id = u2.id
""".strip()

SQL_PG_AMBIGUOUS_NO_SCHEMA = """
SELECT shared_col
FROM public.alpha a
JOIN public.beta b ON a.id = b.id
""".strip()

SQL_PG_UNIQUE_UNQUALIFIED = """
SELECT email, amount
FROM public.users u
JOIN public.orders o ON u.id = o.user_id
""".strip()

# ---------------------------------------------------------------------------
# Set operations
# ---------------------------------------------------------------------------

SQL_PG_UNION_ALL = 'SELECT id FROM sales.orders UNION ALL SELECT id FROM archive.orders'
SQL_PG_INTERSECT = 'SELECT id FROM sales.orders INTERSECT SELECT id FROM archive.orders'
SQL_PG_EXCEPT = 'SELECT id FROM sales.orders EXCEPT SELECT id FROM archive.orders'

# ---------------------------------------------------------------------------
# Computed & duplicate columns
# ---------------------------------------------------------------------------

SQL_PG_COMPUTED_COLUMNS = """
SELECT
    o.amount + p.paid_amount AS total_amt,
    u.email || ':' || u.country AS user_tag,
    CASE WHEN o.status = 'paid' THEN 1 ELSE 0 END AS is_paid,
    CAST(o.amount AS TEXT) AS amount_text,
    SUM(o.amount) OVER (PARTITION BY o.user_id) AS user_total,
    1 AS one
FROM public.orders o
JOIN public.payments p ON o.id = p.order_id
JOIN public.users u ON o.user_id = u.id
""".strip()

SQL_PG_AGGREGATE_COLUMN = """
SELECT o.user_id, COUNT(o.id) AS order_count, SUM(o.amount) AS gross_amount
FROM public.orders o
GROUP BY o.user_id
""".strip()

SQL_PG_DUPLICATE_OUTPUT_COLS = """
SELECT u.id, o.id
FROM public.users u
JOIN public.orders o ON u.id = o.user_id
""".strip()

# ---------------------------------------------------------------------------
# Source binding fixture catalog
# ---------------------------------------------------------------------------

SOURCE_BINDING_FIXTURES: tuple[SourceBindingFixture, ...] = (
    SourceBindingFixture(
        name='pg_multi_cte',
        dialect='postgres',
        sql=SQL_PG_MULTI_CTE,
        schema=PG_ANALYTICS_SCHEMA,
        expected_sources=(
            ExpectedSource('public.orders', 'o', True, 'cte', True),
            ExpectedSource('public.users', 'u', True, 'cte', True),
        ),
        expected_ctes=('base_orders', 'enriched'),
    ),
    SourceBindingFixture(
        name='bq_multi_cte',
        dialect='bigquery',
        sql=SQL_BQ_MULTI_CTE,
        schema=BQ_ANALYTICS_SCHEMA,
        expected_sources=(
            ExpectedSource('my-proj.analytics.orders', 'o', True, 'cte', True),
            ExpectedSource('my-proj.analytics.users', 'u', True, 'cte', True),
        ),
        expected_ctes=('base_orders', 'enriched'),
    ),
    SourceBindingFixture(
        name='pg_cte_shadowing',
        dialect='postgres',
        sql=SQL_PG_CTE_SHADOW,
        schema=PG_ANALYTICS_SCHEMA,
        expected_sources=(
            ExpectedSource('public.orders', 'r', True, 'root', True),
            ExpectedSource('public.orders', 'o', True, 'cte', True),
        ),
        expected_ctes=('orders',),
        expect_shadowing_cte='orders',
    ),
    SourceBindingFixture(
        name='pg_nested_cte_shadowing',
        dialect='postgres',
        sql=SQL_PG_NESTED_CTE_SHADOW,
        schema=PG_ANALYTICS_SCHEMA,
        expected_sources=(
            ExpectedSource('public.orders', 'o', True, 'cte', True),
            ExpectedSource('public.orders', 'o2', True, 'cte', True),
        ),
        expected_ctes=('orders', 'orders'),
        expect_shadowing_cte='orders',
    ),
    SourceBindingFixture(
        name='pg_self_join_aliased',
        dialect='postgres',
        sql=SQL_PG_SELF_JOIN_ALIASED,
        schema=PG_ANALYTICS_SCHEMA,
        expected_sources=(
            ExpectedSource('public.users', 'u1', True, 'root', True),
            ExpectedSource('public.users', 'u2', True, 'root', True),
        ),
    ),
    SourceBindingFixture(
        name='pg_two_schemas_aliased',
        dialect='postgres',
        sql=SQL_PG_TWO_SCHEMAS_ALIASED,
        schema=PG_ANALYTICS_SCHEMA,
        expected_sources=(
            ExpectedSource('sales.orders', 's', True, 'root', True),
            ExpectedSource('archive.orders', 'a', True, 'root', True),
        ),
    ),
    SourceBindingFixture(
        name='pg_quoted_mixed',
        dialect='postgres',
        sql=SQL_PG_QUOTED_MIXED,
        schema=PG_MIXED_SCHEMA,
        expected_sources=(
            ExpectedSource('MixedSchema.MixedTable', 'm', True, 'root', True),
        ),
    ),
    SourceBindingFixture(
        name='bq_single_backtick',
        dialect='bigquery',
        sql=SQL_BQ_SINGLE_BACKTICK,
        schema=BQ_ANALYTICS_SCHEMA,
        expected_sources=(
            ExpectedSource('my-proj.analytics.orders', 'orders', False, 'root', True),
        ),
    ),
    SourceBindingFixture(
        name='bq_three_backticks',
        dialect='bigquery',
        sql=SQL_BQ_THREE_BACKTICKS,
        schema=BQ_ANALYTICS_SCHEMA,
        expected_sources=(
            ExpectedSource('my-proj.analytics.orders', 'orders', False, 'root', True),
        ),
    ),
    SourceBindingFixture(
        name='bq_partial_backtick',
        dialect='bigquery',
        sql=SQL_BQ_PARTIAL_BACKTICK,
        schema=BQ_ANALYTICS_SCHEMA,
        expected_sources=(
            ExpectedSource('my-proj.my_ds.orders', 'orders', False, 'root', True),
        ),
    ),
    SourceBindingFixture(
        name='pg_scalar_subquery_qualified',
        dialect='postgres',
        sql=SQL_PG_SCALAR_SUBQUERY_QUALIFIED,
        schema=PG_ANALYTICS_SCHEMA,
        expected_sources=(
            ExpectedSource('public.users', 'u', True, 'root', True),
            ExpectedSource('public.orders', 'o', True, 'subquery', True),
        ),
    ),
    SourceBindingFixture(
        name='pg_exists_subquery',
        dialect='postgres',
        sql=SQL_PG_EXISTS_SUBQUERY,
        schema=PG_ANALYTICS_SCHEMA,
        expected_sources=(
            ExpectedSource('public.users', 'u', True, 'root', True),
            ExpectedSource('public.orders', 'o', True, 'subquery', True),
        ),
    ),
    SourceBindingFixture(
        name='pg_in_subquery',
        dialect='postgres',
        sql=SQL_PG_IN_SUBQUERY,
        schema=PG_ANALYTICS_SCHEMA,
        expected_sources=(
            ExpectedSource('public.users', 'u', True, 'root', True),
            ExpectedSource('public.orders', 'o', True, 'subquery', True),
        ),
    ),
    SourceBindingFixture(
        name='pg_derived_table',
        dialect='postgres',
        sql=SQL_PG_DERIVED_TABLE,
        schema=PG_ANALYTICS_SCHEMA,
        expected_sources=(
            ExpectedSource('public.orders', 'o', True, 'derived_table', True),
        ),
    ),
    SourceBindingFixture(
        name='bq_unnest',
        dialect='bigquery',
        sql=SQL_BQ_UNNEST,
        schema=BQ_ANALYTICS_SCHEMA,
        expected_sources=(
            ExpectedSource('my-proj.analytics.orders', 'o', True, 'root', True),
        ),
    ),
)

# ---------------------------------------------------------------------------
# Golden lineage fixture catalog
# ---------------------------------------------------------------------------

LINEAGE_FIXTURES: tuple[LineageFixture, ...] = (
    LineageFixture(
        name='pg_multi_cte_pipeline',
        dialect='postgres',
        sql=SQL_PG_MULTI_CTE,
        schema=PG_ANALYTICS_SCHEMA,
        expected_output_names=('id', 'email', 'doubled_amount'),
        expected_edges=(
            ExpectedEdge(
                'id',
                'public.orders',
                'id',
                'direct',
                ('enriched', 'base_orders'),
            ),
            ExpectedEdge(
                'email',
                'public.users',
                'email',
                'direct',
                ('enriched',),
            ),
            ExpectedEdge(
                'doubled_amount',
                'public.orders',
                'amount',
                'computed',
                ('enriched', 'base_orders'),
            ),
        ),
    ),
    LineageFixture(
        name='bq_multi_cte_pipeline',
        dialect='bigquery',
        sql=SQL_BQ_MULTI_CTE,
        schema=BQ_ANALYTICS_SCHEMA,
        expected_output_names=('id', 'email', 'doubled_amount'),
        expected_edges=(
            ExpectedEdge(
                'id',
                'my-proj.analytics.orders',
                'id',
                'direct',
                ('enriched', 'base_orders'),
            ),
            ExpectedEdge(
                'email',
                'my-proj.analytics.users',
                'email',
                'direct',
                ('enriched',),
            ),
            ExpectedEdge(
                'doubled_amount',
                'my-proj.analytics.orders',
                'amount',
                'computed',
                ('enriched', 'base_orders'),
            ),
        ),
    ),
    LineageFixture(
        name='pg_cte_shadowing_physical',
        dialect='postgres',
        sql=SQL_PG_CTE_SHADOW,
        schema=PG_ANALYTICS_SCHEMA,
        expected_output_names=('id', 'raw_amount'),
        expected_edges=(
            ExpectedEdge('id', 'public.orders', 'id', 'direct', ('orders',)),
            ExpectedEdge('raw_amount', 'public.orders', 'amount', 'direct', ()),
        ),
    ),
    LineageFixture(
        name='pg_self_join_aliased',
        dialect='postgres',
        sql=SQL_PG_SELF_JOIN_ALIASED,
        schema=PG_ANALYTICS_SCHEMA,
        expected_output_names=('left_id', 'right_id'),
        expected_edges=(
            ExpectedEdge('left_id', 'public.users', 'id', 'direct', ()),
            ExpectedEdge('right_id', 'public.users', 'id', 'direct', ()),
        ),
    ),
    LineageFixture(
        name='pg_two_schemas_aliased',
        dialect='postgres',
        sql=SQL_PG_TWO_SCHEMAS_ALIASED,
        schema=PG_ANALYTICS_SCHEMA,
        expected_output_names=('sales_id', 'archive_id'),
        expected_edges=(
            ExpectedEdge('sales_id', 'sales.orders', 'id', 'direct', ()),
            ExpectedEdge('archive_id', 'archive.orders', 'id', 'direct', ()),
        ),
    ),
    LineageFixture(
        name='pg_two_schemas_unaliased',
        dialect='postgres',
        sql=SQL_PG_TWO_SCHEMAS_UNALIASED,
        schema=PG_ANALYTICS_SCHEMA,
        expected_output_names=('sales_id', 'archive_id'),
        expected_edges=(
            ExpectedEdge('sales_id', 'sales.orders', 'id', 'direct', ()),
            ExpectedEdge('archive_id', 'archive.orders', 'id', 'direct', ()),
        ),
    ),
    LineageFixture(
        name='pg_quoted_mixed_case',
        dialect='postgres',
        sql=SQL_PG_QUOTED_MIXED,
        schema=PG_MIXED_SCHEMA,
        expected_output_names=('MixedId', 'mixedid', 'MixedCol'),
        expected_edges=(
            ExpectedEdge('MixedId', 'MixedSchema.MixedTable', 'MixedId', 'direct', ()),
            ExpectedEdge('mixedid', 'MixedSchema.MixedTable', 'mixedid', 'direct', ()),
            ExpectedEdge(
                'MixedCol', 'MixedSchema.MixedTable', 'MixedCol', 'direct', ()
            ),
        ),
    ),
    LineageFixture(
        name='pg_derived_table',
        dialect='postgres',
        sql=SQL_PG_DERIVED_TABLE,
        schema=PG_ANALYTICS_SCHEMA,
        expected_output_names=('id', 'amount'),
        expected_edges=(
            ExpectedEdge('id', 'public.orders', 'id', 'direct', ()),
            ExpectedEdge('amount', 'public.orders', 'amount', 'direct', ()),
        ),
    ),
    LineageFixture(
        name='pg_union_all',
        dialect='postgres',
        sql=SQL_PG_UNION_ALL,
        schema=PG_ANALYTICS_SCHEMA,
        expected_output_names=('id',),
        expected_edges=(
            ExpectedEdge('id', 'sales.orders', 'id', 'computed', ()),
            ExpectedEdge('id', 'archive.orders', 'id', 'computed', ()),
        ),
    ),
    LineageFixture(
        name='pg_intersect',
        dialect='postgres',
        sql=SQL_PG_INTERSECT,
        schema=PG_ANALYTICS_SCHEMA,
        expected_output_names=('id',),
        expected_edges=(
            ExpectedEdge('id', 'sales.orders', 'id', 'computed', ()),
            ExpectedEdge('id', 'archive.orders', 'id', 'computed', ()),
        ),
    ),
    LineageFixture(
        name='pg_except',
        dialect='postgres',
        sql=SQL_PG_EXCEPT,
        schema=PG_ANALYTICS_SCHEMA,
        expected_output_names=('id',),
        expected_edges=(
            ExpectedEdge('id', 'sales.orders', 'id', 'computed', ()),
            ExpectedEdge('id', 'archive.orders', 'id', 'computed', ()),
        ),
    ),
    LineageFixture(
        name='pg_computed_columns',
        dialect='postgres',
        sql=SQL_PG_COMPUTED_COLUMNS,
        schema=PG_ANALYTICS_SCHEMA,
        expected_output_names=(
            'total_amt',
            'user_tag',
            'is_paid',
            'amount_text',
            'user_total',
            'one',
        ),
        expected_edges=(
            ExpectedEdge('total_amt', 'public.payments', 'paid_amount', 'computed', ()),
            ExpectedEdge('total_amt', 'public.orders', 'amount', 'computed', ()),
            ExpectedEdge('user_tag', 'public.users', 'email', 'computed', ()),
            ExpectedEdge('user_tag', 'public.users', 'country', 'computed', ()),
            ExpectedEdge('is_paid', 'public.orders', 'status', 'computed', ()),
            ExpectedEdge('amount_text', 'public.orders', 'amount', 'computed', ()),
            ExpectedEdge('user_total', 'public.orders', 'user_id', 'computed', ()),
            ExpectedEdge('user_total', 'public.orders', 'amount', 'computed', ()),
        ),
    ),
    LineageFixture(
        name='pg_aggregate_columns',
        dialect='postgres',
        sql=SQL_PG_AGGREGATE_COLUMN,
        schema=PG_ANALYTICS_SCHEMA,
        expected_output_names=('user_id', 'order_count', 'gross_amount'),
        expected_edges=(
            ExpectedEdge('user_id', 'public.orders', 'user_id', 'direct', ()),
            ExpectedEdge('order_count', 'public.orders', 'id', 'computed', ()),
            ExpectedEdge('gross_amount', 'public.orders', 'amount', 'computed', ()),
        ),
    ),
    LineageFixture(
        name='pg_duplicate_output_cols',
        dialect='postgres',
        sql=SQL_PG_DUPLICATE_OUTPUT_COLS,
        schema=PG_ANALYTICS_SCHEMA,
        expected_output_names=('id', 'id'),
        expected_edges=(
            ExpectedEdge('id', 'public.users', 'id', 'direct', ()),
            ExpectedEdge('id', 'public.orders', 'id', 'direct', ()),
        ),
    ),
)

# ---------------------------------------------------------------------------
# Rewrite fixture catalog
# ---------------------------------------------------------------------------

REWRITE_FIXTURES: tuple[RewriteFixture, ...] = (
    RewriteFixture(
        name='pg_explicit_alias_preserved',
        dialect='postgres',
        sql='SELECT o.id FROM public.orders o WHERE o.amount > 10',
        replacements=(('public.orders', 'staging.orders_v2'),),
        expected_implicit_aliases=(False,),
        expected_substrings=('staging.orders_v2 AS o',),
        forbidden_substrings=('public.orders',),
    ),
    RewriteFixture(
        name='pg_implicit_alias_added_on_rename',
        dialect='postgres',
        sql='SELECT orders.id FROM public.orders WHERE orders.amount > 10',
        replacements=(('public.orders', 'staging.orders_v2'),),
        expected_implicit_aliases=(True,),
        expected_substrings=('staging.orders_v2 AS orders',),
    ),
    RewriteFixture(
        name='pg_preserve_implicit_alias_false',
        dialect='postgres',
        sql='SELECT id FROM public.orders',
        replacements=(('public.orders', 'staging.orders_v2'),),
        preserve_implicit_alias=False,
        expected_implicit_aliases=(False,),
        expected_substrings=('staging.orders_v2',),
        forbidden_substrings=('AS orders',),
    ),
    RewriteFixture(
        name='pg_string_literal_and_params_preserved',
        dialect='postgres',
        sql=(
            'SELECT o.id FROM public.orders o '
            "WHERE o.tag = 'public.orders' AND o.id = %(x)s "
            'AND o.status = %s AND o.amount > $1'
        ),
        replacements=(('public.orders', 'staging.orders_v2'),),
        expected_implicit_aliases=(False,),
        expected_substrings=(
            'staging.orders_v2 AS o',
            "'public.orders'",
            '%(x)s',
            '%s',
            '$1',
        ),
        expected_parameter_raws=('$1', '%s', '%(x)s'),
    ),
    RewriteFixture(
        name='bq_params_and_hyphenated_target',
        dialect='bigquery',
        sql=(
            'SELECT id FROM `my-proj.analytics.orders` WHERE dt = @run_date AND id = ?'
        ),
        replacements=(('my-proj.analytics.orders', 'other-proj.curated_ds.orders_v2'),),
        expected_implicit_aliases=(True,),
        expected_substrings=(
            '`other-proj.curated_ds.orders_v2` AS `orders`',
            '@run_date',
            '?',
        ),
        expected_parameter_raws=('@run_date', '?'),
    ),
    RewriteFixture(
        name='pg_cte_definitions_and_refs_untouched',
        dialect='postgres',
        sql=SQL_PG_CTE_SHADOW,
        replacements=(('public.orders', 'staging.orders_v2'),),
        expected_rewrites=2,
        expected_implicit_aliases=(False, False),
        expected_substrings=(
            'WITH orders AS',
            'FROM orders AS c',
            'staging.orders_v2 AS o',
            'staging.orders_v2 AS r',
        ),
        expected_preserved_ctes=('orders',),
    ),
    RewriteFixture(
        name='pg_cte_alias_collision_suppressed',
        dialect='postgres',
        sql=(
            'WITH orders AS (SELECT id FROM public.seed) SELECT id FROM public.orders'
        ),
        replacements=(('public.orders', 'staging.orders_v2'),),
        expected_implicit_aliases=(False,),
        expected_substrings=('staging.orders_v2',),
        forbidden_substrings=('AS orders',),
        expected_preserved_ctes=('orders',),
    ),
    RewriteFixture(
        name='bq_cte_collision_unreferenced',
        dialect='bigquery',
        sql=(
            'WITH Orders AS (SELECT id FROM `my-proj.raw.seed`) '
            'SELECT id FROM `my-proj.analytics.orders`'
        ),
        replacements=(('my-proj.analytics.orders', 'my-proj.staging.orders_v2'),),
        expected_implicit_aliases=(False,),
        expected_substrings=('`my-proj.staging.orders_v2`',),
        forbidden_substrings=('AS orders', 'AS Orders'),
        expected_preserved_ctes=('Orders',),
    ),
    RewriteFixture(
        name='bq_cte_collision_referenced',
        dialect='bigquery',
        sql=(
            'WITH Orders AS (SELECT id FROM `my-proj.raw.seed`) '
            'SELECT o.id FROM Orders o '
            'JOIN `my-proj.analytics.orders` ON o.id = `my-proj.analytics.orders`.id'
        ),
        replacements=(('my-proj.analytics.orders', 'my-proj.staging.orders_v2'),),
        expected_implicit_aliases=(False,),
        expected_substrings=('`my-proj.staging.orders_v2`',),
        forbidden_substrings=('AS orders', 'AS Orders'),
        expected_preserved_ctes=('Orders',),
    ),
)

# ---------------------------------------------------------------------------
# Rejected SQL fixture catalog
# ---------------------------------------------------------------------------

REJECTED_SQL_FIXTURES: tuple[RejectedSQLFixture, ...] = (
    RejectedSQLFixture(
        'multi_statement', 'postgres', 'SELECT 1; SELECT 2', 'MultiStatementSQLError'
    ),
    RejectedSQLFixture('empty', 'postgres', '', 'UnsupportedStatementError'),
    RejectedSQLFixture(
        'whitespace_only', 'postgres', '   \n\t  ', 'UnsupportedStatementError'
    ),
    RejectedSQLFixture(
        'comment_only', 'postgres', '-- just a comment', 'UnsupportedStatementError'
    ),
    RejectedSQLFixture(
        'ddl_create_table',
        'postgres',
        'CREATE TABLE public.t (id INT)',
        'UnsupportedStatementError',
    ),
    RejectedSQLFixture(
        'ddl_drop_table',
        'postgres',
        'DROP TABLE public.t',
        'UnsupportedStatementError',
    ),
    RejectedSQLFixture(
        'ddl_alter_table',
        'postgres',
        'ALTER TABLE public.t ADD COLUMN x INT',
        'UnsupportedStatementError',
    ),
    RejectedSQLFixture(
        'ddl_truncate',
        'postgres',
        'TRUNCATE TABLE public.t',
        'UnsupportedStatementError',
    ),
    RejectedSQLFixture(
        'ddl_select_into',
        'postgres',
        'SELECT id INTO public.t2 FROM public.t',
        'UnsupportedStatementError',
    ),
    RejectedSQLFixture(
        'dml_insert',
        'postgres',
        'INSERT INTO public.t (id) VALUES (1)',
        'UnsupportedStatementError',
    ),
    RejectedSQLFixture(
        'dml_update',
        'postgres',
        'UPDATE public.t SET id = 2 WHERE id = 1',
        'UnsupportedStatementError',
    ),
    RejectedSQLFixture(
        'dml_delete',
        'postgres',
        'DELETE FROM public.t WHERE id = 1',
        'UnsupportedStatementError',
    ),
    RejectedSQLFixture(
        'dml_merge',
        'postgres',
        (
            'MERGE INTO public.t tgt USING public.s src '
            'ON tgt.id = src.id WHEN MATCHED THEN UPDATE SET id = src.id'
        ),
        'UnsupportedStatementError',
    ),
    RejectedSQLFixture(
        'command_vacuum',
        'postgres',
        'VACUUM public.t',
        'UnsupportedStatementError',
    ),
    RejectedSQLFixture(
        'command_explain_analyze',
        'postgres',
        'EXPLAIN ANALYZE SELECT 1',
        'UnsupportedStatementError',
    ),
    RejectedSQLFixture('dialect_mysql', 'mysql', 'SELECT 1', 'UnsupportedDialectError'),
    RejectedSQLFixture(
        'dialect_snowflake', 'snowflake', 'SELECT 1', 'UnsupportedDialectError'
    ),
    RejectedSQLFixture('dialect_tsql', 'tsql', 'SELECT 1', 'UnsupportedDialectError'),
    RejectedSQLFixture(
        'dialect_duckdb', 'duckdb', 'SELECT 1', 'UnsupportedDialectError'
    ),
    RejectedSQLFixture(
        'syntax_error', 'postgres', 'SELECT FROM WHERE (((', 'SQLParseError'
    ),
    RejectedSQLFixture(
        'unrendered_jinja',
        'postgres',
        'SELECT * FROM {{ table }}',
        'SQLParseError',
        match='Jinja',
    ),
)

__all__ = [
    'BQ_ANALYTICS_SCHEMA',
    'BQ_CASE_SCHEMA',
    'LINEAGE_FIXTURES',
    'PG_ANALYTICS_SCHEMA',
    'PG_ESCAPED_QUOTE_IDENTIFIER',
    'PG_MIXED_SCHEMA',
    'PG_ORDERS_COLS',
    'PG_PAYMENTS_COLS',
    'PG_USERS_COLS',
    'REJECTED_SQL_FIXTURES',
    'REWRITE_FIXTURES',
    'SOURCE_BINDING_FIXTURES',
    'SQL_BQ_MULTI_CTE',
    'SQL_BQ_PARTIAL_BACKTICK',
    'SQL_BQ_SINGLE_BACKTICK',
    'SQL_BQ_THREE_BACKTICKS',
    'SQL_BQ_UNNEST',
    'SQL_PG_AGGREGATE_COLUMN',
    'SQL_PG_AMBIGUOUS_NO_SCHEMA',
    'SQL_PG_AMBIGUOUS_SELF_JOIN',
    'SQL_PG_AMBIGUOUS_SHARED',
    'SQL_PG_COMPUTED_COLUMNS',
    'SQL_PG_COUNT_STAR',
    'SQL_PG_CTE_SHADOW',
    'SQL_PG_DERIVED_TABLE',
    'SQL_PG_DUPLICATE_OUTPUT_COLS',
    'SQL_PG_EXCEPT',
    'SQL_PG_EXISTS_SUBQUERY',
    'SQL_PG_INTERSECT',
    'SQL_PG_IN_SUBQUERY',
    'SQL_PG_MULTI_CTE',
    'SQL_PG_NESTED_CTE_SHADOW',
    'SQL_PG_QUALIFIED_STAR',
    'SQL_PG_QUALIFIED_STAR_UNKNOWN',
    'SQL_PG_QUOTED_MIXED',
    'SQL_PG_RECURSIVE_EXPLICIT',
    'SQL_PG_RECURSIVE_IMPLICIT',
    'SQL_PG_SCALAR_SUBQUERY_CORRELATED_UNQUALIFIED',
    'SQL_PG_SCALAR_SUBQUERY_QUALIFIED',
    'SQL_PG_SELF_JOIN_ALIASED',
    'SQL_PG_SELF_JOIN_UNALIASED',
    'SQL_PG_STAR_FULL',
    'SQL_PG_STAR_PARTIAL',
    'SQL_PG_STAR_UNKNOWN',
    'SQL_PG_TWO_SCHEMAS_ALIASED',
    'SQL_PG_TWO_SCHEMAS_UNALIASED',
    'SQL_PG_UNION_ALL',
    'SQL_PG_UNIQUE_UNQUALIFIED',
    'DialectName',
    'ExpectedEdge',
    'ExpectedSource',
    'LineageFixture',
    'RejectedSQLFixture',
    'RewriteFixture',
    'SourceBindingFixture',
]
