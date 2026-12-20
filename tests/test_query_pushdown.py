"""Unit tests for sound projection pruning and predicate pushdown (#84)."""

from __future__ import annotations

from typing import Any

import pytest

from airsql.analysis.types import (
    SchemaCatalogInput,
    SQLParseError,
    UnsupportedDialectError,
)
from airsql.planner.pushdown import (
    PushdownOptions,
    PushdownRejectionCode,
    QueryOptimizationPlan,
    SourceOptimizationPlan,
    TableStatistics,
    optimize_query_pushdown,
)
from airsql.table import Table

ORDERS = 'public.orders'
USERS = 'public.users'

SCHEMA: SchemaCatalogInput = {
    ORDERS: {
        'id': 'integer',
        'user_id': 'integer',
        'amount': 'numeric',
        'status': 'text',
        'note': 'text',
    },
    USERS: {'id': 'integer', 'email': 'text', 'name': 'text'},
}
ORDERS_COLUMNS = ('id', 'user_id', 'amount', 'status', 'note')
ORDERS_TABLE = Table(conn_id='pg', table_name=ORDERS)
USERS_COLUMNS = ('id', 'email', 'name')


def plan_for(
    sql: str,
    *,
    dialect: str = 'postgres',
    schema: SchemaCatalogInput | None = SCHEMA,
    **kwargs: Any,
) -> QueryOptimizationPlan:
    return optimize_query_pushdown(sql, dialect=dialect, schema=schema, **kwargs)


def source_by_alias(plan: QueryOptimizationPlan, alias: str) -> SourceOptimizationPlan:
    matches = [source for source in plan.sources if source.alias == alias]
    assert len(matches) == 1, f'expected one source named {alias!r}'
    return matches[0]


def rejection_codes(plan: QueryOptimizationPlan) -> list[str]:
    return [
        decision.rejection_code.value
        for decision in plan.predicate_decisions
        if decision.rejection_code is not None
    ]


class TestProjectionPruning:
    """Every clause that reads a column keeps that column in the projection."""

    def test_select_and_where_columns_survive(self) -> None:
        plan = plan_for(
            "SELECT o.id, o.status FROM public.orders AS o WHERE o.status = 'paid'"
        )
        source = source_by_alias(plan, 'o')

        assert source.required_columns == ('id', 'status')
        assert source.pruned_columns == ('user_id', 'amount', 'note')
        assert source.projection_pruned is True
        assert plan.modified is True
        assert 'SELECT id, status FROM public.orders' in plan.optimized_sql

    def test_join_on_columns_survive(self) -> None:
        plan = plan_for(
            'SELECT o.id, u.email FROM public.orders o JOIN public.users u ON o.user_id = u.id'
        )

        assert source_by_alias(plan, 'o').required_columns == ('id', 'user_id')
        assert source_by_alias(plan, 'u').required_columns == ('id', 'email')

    def test_join_using_columns_survive(self) -> None:
        plan = plan_for(
            'SELECT o.id FROM public.orders o JOIN public.users u USING (id)'
        )

        assert source_by_alias(plan, 'o').required_columns == ('id',)
        assert source_by_alias(plan, 'u').required_columns == ('id',)

    def test_group_by_and_having_columns_survive(self) -> None:
        plan = plan_for(
            'SELECT o.status, COUNT(*) AS c FROM public.orders o '
            'GROUP BY o.status HAVING COUNT(*) > 1'
        )

        assert source_by_alias(plan, 'o').required_columns == ('status',)

    def test_order_by_column_survives(self) -> None:
        plan = plan_for('SELECT o.id FROM public.orders o ORDER BY o.amount NULLS LAST')

        assert source_by_alias(plan, 'o').required_columns == ('id', 'amount')

    def test_window_columns_survive(self) -> None:
        plan = plan_for(
            'SELECT o.id, ROW_NUMBER() OVER (PARTITION BY o.status '
            'ORDER BY o.amount) AS rn FROM public.orders o'
        )

        assert source_by_alias(plan, 'o').required_columns == (
            'id',
            'amount',
            'status',
        )

    def test_qualify_columns_survive(self) -> None:
        plan = plan_for(
            'SELECT o.id, ROW_NUMBER() OVER (PARTITION BY o.status) AS rn '
            'FROM public.orders o QUALIFY rn = 1',
            dialect='bigquery',
        )

        assert source_by_alias(plan, 'o').required_columns == ('id', 'status')

    def test_distinct_on_columns_survive(self) -> None:
        plan = plan_for(
            'SELECT DISTINCT ON (o.status) o.id, o.status FROM public.orders o'
        )

        assert source_by_alias(plan, 'o').required_columns == ('id', 'status')

    def test_correlated_subquery_columns_survive(self) -> None:
        plan = plan_for(
            'SELECT o.id FROM public.orders o WHERE EXISTS '
            '(SELECT 1 FROM public.users u WHERE u.id = o.user_id)'
        )

        assert source_by_alias(plan, 'o').required_columns == ('id', 'user_id')
        assert source_by_alias(plan, 'u').required_columns == ('id',)

    def test_metrics_reconcile_available_required_and_pruned(self) -> None:
        plan = plan_for("SELECT o.id FROM public.orders o WHERE o.status = 'x'")
        metrics = plan.metrics

        assert metrics.total_available_columns == len(ORDERS_COLUMNS)
        assert metrics.total_required_columns == 2
        assert (
            metrics.total_available_columns
            == metrics.total_required_columns + metrics.total_pruned_columns
        )


class TestProjectionRefusals:
    """Pruning is refused whenever the column set cannot be proven complete."""

    def test_unknown_schema_keeps_everything(self) -> None:
        plan = plan_for('SELECT o.id FROM public.orders o', schema=None)
        source = source_by_alias(plan, 'o')

        assert source.projection_pruned is False
        assert (
            source.projection_reason == 'Table schema is unknown; keeping all columns'
        )
        assert source.required_columns == ()
        assert plan.modified is False

    def test_unqualified_star_blocks_every_source(self) -> None:
        plan = plan_for('SELECT * FROM public.orders o')

        assert source_by_alias(plan, 'o').projection_reason == (
            'Unqualified wildcard * prevents safe pruning'
        )
        assert plan.modified is False

    def test_qualified_star_blocks_that_source(self) -> None:
        plan = plan_for('SELECT o.* FROM public.orders o')

        source = source_by_alias(plan, 'o')
        assert source.projection_reason == ('Qualified wildcard o.* prevents pruning')
        assert source.required_columns == ORDERS_COLUMNS

    def test_ambiguous_unqualified_column_blocks_pruning(self) -> None:
        plan = plan_for(
            'SELECT id FROM public.orders o JOIN public.users u ON o.user_id = u.id'
        )

        for alias in ('o', 'u'):
            assert (
                source_by_alias(plan, alias).projection_reason
                == "Ambiguous unqualified column 'id' prevents pruning"
            )
        assert plan.modified is False

    def test_natural_join_blocks_pruning(self) -> None:
        plan = plan_for('SELECT o.id FROM public.orders o NATURAL JOIN public.users u')

        for alias in ('o', 'u'):
            assert (
                source_by_alias(plan, alias).projection_reason
                == 'NATURAL JOIN prevents safe projection pruning'
            )
        assert plan.modified is False

    def test_disabled_by_policy(self) -> None:
        plan = plan_for(
            'SELECT o.id FROM public.orders o',
            options=PushdownOptions(enable_projection_pruning=False),
        )
        source = source_by_alias(plan, 'o')

        assert source.projection_pruned is False
        assert source.projection_reason == 'Projection pruning is disabled by policy'
        assert source.required_columns == ORDERS_COLUMNS
        assert plan.modified is False


class TestZeroColumnSources:
    """Sources whose columns are never read keep row cardinality only."""

    @pytest.mark.parametrize(
        'sql',
        [
            'SELECT COUNT(*) AS c FROM public.orders o',
            'SELECT 1 AS one FROM public.orders o',
        ],
    )
    def test_zero_column_projection_keeps_one_dummy_row(self, sql: str) -> None:
        plan = plan_for(sql)
        source = source_by_alias(plan, 'o')

        assert source.required_columns == ()
        assert source.pruned_columns == ORDERS_COLUMNS
        assert 'SELECT 1 AS __airsql_row FROM public.orders' in plan.optimized_sql


class TestSelfJoin:
    """Each occurrence of a self-joined table is pruned independently."""

    def test_each_occurrence_prunes_and_pushes_independently(self) -> None:
        plan = plan_for(
            'SELECT a.id FROM public.orders a JOIN public.orders b ON a.id = b.id '
            "WHERE a.status = 'x' AND b.status = 'y'"
        )

        assert source_by_alias(plan, 'a').required_columns == ('id', 'status')
        assert source_by_alias(plan, 'b').required_columns == ('id', 'status')
        assert source_by_alias(plan, 'a').pushed_predicates == ("status = 'x'",)
        assert source_by_alias(plan, 'b').pushed_predicates == ("status = 'y'",)
        assert plan.metrics.predicates_pushed == 2
        assert plan.optimized_sql.count('AS a') == 1
        assert plan.optimized_sql.count('AS b') == 1


class TestTableStatistics:
    """Statistics are validated and only ever used for honest estimates."""

    @pytest.mark.parametrize(
        'kwargs',
        [
            {'row_count': -1},
            {'total_bytes': True},
            {'row_count': 1.5},
            {'column_bytes': {'id': -2}},
            {'column_bytes': {'id': True}},
        ],
    )
    def test_rejects_invalid_statistics(self, kwargs: dict[str, Any]) -> None:
        with pytest.raises(ValueError, match='non-negative integer'):
            TableStatistics(**kwargs)

    def test_column_bytes_method(self) -> None:
        stats = TableStatistics(
            column_bytes={
                'id': 10,
                'user_id': 10,
                'amount': 10,
                'status': 20,
                'note': 30,
            }
        )
        plan = plan_for(
            "SELECT o.id, o.status FROM public.orders o WHERE o.status = 'x'",
            source_stats={'public.orders': stats},
        )
        source = source_by_alias(plan, 'o')

        assert source.bytes_estimate_method == 'column_bytes'
        assert source.estimated_bytes_before == 80
        assert source.estimated_bytes_after == 30
        assert source.estimated_bytes_avoided == 50

    def test_type_weighted_method(self) -> None:
        plan = plan_for(
            "SELECT o.id, o.status FROM public.orders o WHERE o.status = 'x'",
            source_stats={'public.orders': TableStatistics(total_bytes=1000)},
        )
        source = source_by_alias(plan, 'o')

        assert source.bytes_estimate_method == 'type_weighted'
        assert source.estimated_bytes_before == 1000
        assert source.estimated_bytes_after is not None
        assert source.estimated_bytes_after < 1000
        assert source.estimated_bytes_avoided == (1000 - source.estimated_bytes_after)

    def test_proportional_method(self) -> None:
        plan = plan_for(
            "SELECT o.id FROM public.orders o WHERE o.status = 'x'",
            schema={ORDERS: {'id': 'unknown', 'status': 'unknown', 'note': 'unknown'}},
            source_stats={'public.orders': TableStatistics(total_bytes=900)},
        )
        source = source_by_alias(plan, 'o')

        assert source.bytes_estimate_method == 'proportional'
        assert source.estimated_bytes_before == 900
        assert source.estimated_bytes_after == 600
        assert source.estimated_bytes_avoided == 300

    def test_unavailable_method(self) -> None:
        plan = plan_for(
            'SELECT o.id FROM public.orders o',
            source_stats={'public.orders': TableStatistics(row_count=10)},
        )
        source = source_by_alias(plan, 'o')

        assert source.bytes_estimate_method == 'unavailable'
        assert source.estimated_bytes_before is None
        assert plan.metrics.estimated_bytes_avoided is None

    def test_metrics_reconcile_bytes(self) -> None:
        plan = plan_for(
            "SELECT o.id FROM public.orders o WHERE o.status = 'x'",
            source_stats={'public.orders': TableStatistics(total_bytes=1000)},
        )
        metrics = plan.metrics

        before = metrics.estimated_bytes_before
        after = metrics.estimated_bytes_after
        avoided = metrics.estimated_bytes_avoided
        assert before is not None
        assert after is not None
        assert avoided == before - after


class TestOuterJoinPushdown:
    """Predicates move only to sides that a join cannot null-extend."""

    _LEFT_JOIN = 'SELECT o.id, u.email FROM public.orders o LEFT JOIN public.users u ON o.user_id = u.id'

    def test_left_join_pushes_preserved_side(self) -> None:
        plan = plan_for(f"{self._LEFT_JOIN} WHERE o.status = 'paid'")

        decision = plan.predicate_decisions[0]
        assert decision.pushed is True
        assert decision.target_alias == 'o'
        assert decision.target_source is not None
        assert decision.target_source.qualified_name == ORDERS

    def test_left_join_refuses_nullable_side(self) -> None:
        plan = plan_for(f"{self._LEFT_JOIN} WHERE u.email = 'a'")

        decision = plan.predicate_decisions[0]
        assert decision.pushed is False
        assert decision.rejection_code is (
            PushdownRejectionCode.NULLABLE_OUTER_JOIN_SIDE
        )
        assert decision.target_alias is None
        assert 'nullable side of an outer join' in decision.reason

    def test_left_join_refuses_is_null_on_nullable_side(self) -> None:
        plan = plan_for(f'{self._LEFT_JOIN} WHERE u.id IS NULL')

        assert plan.predicate_decisions[0].rejection_code is (
            PushdownRejectionCode.NULLABLE_OUTER_JOIN_SIDE
        )

    def test_right_join_refuses_nullable_side(self) -> None:
        plan = plan_for(
            'SELECT o.id, u.email FROM public.orders o RIGHT JOIN public.users u '
            "ON o.user_id = u.id WHERE o.status = 'paid'"
        )

        assert plan.predicate_decisions[0].rejection_code is (
            PushdownRejectionCode.NULLABLE_OUTER_JOIN_SIDE
        )

    def test_right_join_pushes_preserved_side(self) -> None:
        plan = plan_for(
            'SELECT o.id, u.email FROM public.orders o RIGHT JOIN public.users u '
            "ON o.user_id = u.id WHERE u.email = 'a'"
        )

        assert plan.predicate_decisions[0].pushed is True
        assert plan.predicate_decisions[0].target_alias == 'u'

    def test_full_outer_join_refuses_both_sides(self) -> None:
        plan = plan_for(
            'SELECT o.id, u.email FROM public.orders o FULL JOIN public.users u '
            "ON o.user_id = u.id WHERE o.status = 'paid'"
        )

        assert plan.predicate_decisions[0].rejection_code is (
            PushdownRejectionCode.NULLABLE_OUTER_JOIN_SIDE
        )

    @pytest.mark.parametrize(
        ('sql', 'code', 'pushed'),
        [
            (
                'SELECT a.id FROM public.orders a LEFT JOIN public.users b ON a.user_id = b.id '
                "JOIN public.users c ON a.id = c.id WHERE c.email = 'x'",
                None,
                True,
            ),
            (
                'SELECT a.id FROM public.orders a LEFT JOIN public.users b ON a.user_id = b.id '
                "JOIN public.users c ON a.id = c.id WHERE b.email = 'x'",
                'nullable_outer_join_side',
                False,
            ),
            (
                'SELECT a.id FROM public.orders a JOIN public.users b ON a.user_id = b.id '
                "RIGHT JOIN public.users c ON b.id = c.id WHERE a.status = 'x'",
                'nullable_outer_join_side',
                False,
            ),
            (
                'SELECT a.id FROM public.orders a LEFT JOIN public.users b ON a.user_id = b.id '
                "FULL JOIN public.users c ON b.id = c.id WHERE a.status = 'x'",
                'nullable_outer_join_side',
                False,
            ),
        ],
    )
    def test_chained_outer_joins(
        self, sql: str, code: str | None, pushed: bool
    ) -> None:
        decision = plan_for(sql).predicate_decisions[0]

        assert decision.pushed is pushed
        expected = None if code is None else PushdownRejectionCode(code)
        assert decision.rejection_code is expected


class TestPredicateSafety:
    """Every unsafe predicate shape is retained with a machine-readable code."""

    def test_or_is_never_split(self) -> None:
        plan = plan_for(
            "SELECT o.id FROM public.orders o WHERE o.status = 'a' OR o.status = 'b'"
        )

        assert len(plan.predicate_decisions) == 1
        decision = plan.predicate_decisions[0]
        assert decision.pushed is True
        assert decision.pushed_sql is not None
        assert ' OR ' in decision.pushed_sql

    def test_mixed_and_or_pushes_only_attributable_conjuncts(self) -> None:
        plan = plan_for(
            'SELECT o.id FROM public.orders o '
            "WHERE o.status = 'a' AND (o.id = 1 OR o.id = 2)"
        )

        assert len(plan.predicate_decisions) == 2
        assert {decision.target_alias for decision in plan.predicate_decisions} == {'o'}
        assert {decision.pushed for decision in plan.predicate_decisions} == {True}
        assert 'OR' in plan.predicate_decisions[1].predicate_sql

    def test_having_is_never_pushed(self) -> None:
        plan = plan_for(
            'SELECT o.status FROM public.orders o GROUP BY o.status HAVING COUNT(*) > 1'
        )

        assert plan.predicate_decisions == ()
        assert plan.metrics.predicates_evaluated == 0

    @pytest.mark.parametrize(
        ('sql', 'expected_reason'),
        [
            (
                'SELECT d.id FROM (SELECT id, status FROM public.orders LIMIT 10) d '
                "WHERE d.status = 'x'",
                'Derived source contains a LIMIT clause barrier',
            ),
            (
                'SELECT d.id FROM (SELECT id FROM public.orders OFFSET 5) d WHERE d.id > 1',
                'Derived source contains a OFFSET clause barrier',
            ),
            (
                'SELECT d.id FROM (SELECT id, status FROM public.orders ORDER BY id NULLS LAST '
                'FETCH FIRST 5 ROWS ONLY) d WHERE d.id > 1',
                'Derived source contains a LIMIT clause barrier',
            ),
            (
                'SELECT d.id FROM (SELECT DISTINCT id, status FROM public.orders) d '
                "WHERE d.status = 'x'",
                'Derived source contains a DISTINCT clause barrier',
            ),
            (
                'SELECT d.id FROM (SELECT DISTINCT ON (status) id, status FROM public.orders) d '
                'WHERE d.id > 1',
                'Derived source contains a DISTINCT clause barrier',
            ),
            (
                'SELECT d.id FROM (SELECT id FROM public.orders '
                'QUALIFY ROW_NUMBER() OVER () = 1) d WHERE d.id > 1',
                'Derived source contains a QUALIFY clause barrier',
            ),
            (
                'SELECT d.id FROM (SELECT id FROM public.orders UNION SELECT id FROM public.users) d '
                'WHERE d.id > 1',
                'Derived source contains a set operation barrier',
            ),
            (
                'SELECT d.n FROM (SELECT COUNT(*) AS n FROM public.orders) d WHERE d.n > 1',
                'Derived source contains an aggregate or window barrier',
            ),
            (
                'SELECT d.id FROM (SELECT id, ROW_NUMBER() OVER () AS rn FROM public.orders) d '
                'WHERE d.id > 1',
                'Derived source contains an aggregate or window barrier',
            ),
            (
                'SELECT d.id FROM (SELECT id FROM public.orders '
                'TABLESAMPLE SYSTEM (10)) d WHERE d.id > 1',
                "Source 'd' is a CTE or derived table; pushdown blocked",
            ),
        ],
    )
    def test_derived_barriers_refuse_pushdown(
        self, sql: str, expected_reason: str
    ) -> None:
        decision = plan_for(sql).predicate_decisions[0]

        assert decision.pushed is False
        assert decision.rejection_code is PushdownRejectionCode.UNSAFE_CLAUSE_BARRIER
        assert decision.reason == expected_reason

    def test_cte_with_group_by_refuses_pushdown(self) -> None:
        plan = plan_for(
            'WITH c AS (SELECT status, COUNT(*) AS n FROM public.orders GROUP BY status) '
            'SELECT o.id FROM public.orders o JOIN c ON c.status = o.status '
            "WHERE c.status = 'x'"
        )

        decision = plan.predicate_decisions[0]
        assert decision.rejection_code is PushdownRejectionCode.UNSAFE_CLAUSE_BARRIER
        assert 'GROUP clause barrier' in decision.reason

    def test_plain_cte_refuses_pushdown(self) -> None:
        plan = plan_for(
            'WITH c AS (SELECT id, status FROM public.orders) '
            "SELECT c.id FROM c WHERE c.status = 'x'"
        )

        decision = plan.predicate_decisions[0]
        assert decision.rejection_code is PushdownRejectionCode.UNSAFE_CLAUSE_BARRIER
        assert 'CTE or derived table' in decision.reason

    def test_subquery_predicate_refused(self) -> None:
        plan = plan_for(
            'SELECT o.id FROM public.orders o WHERE EXISTS '
            '(SELECT 1 FROM public.users u WHERE u.id = o.user_id)'
        )

        assert plan.predicate_decisions[0].rejection_code is (
            PushdownRejectionCode.CONTAINS_SUBQUERY
        )

    @pytest.mark.parametrize(
        'predicate',
        [
            'o.id > RANDOM()',
            'o.id > EXTRACT(EPOCH FROM NOW())',
            'o.note = GEN_RANDOM_UUID()',
            'o.note = UUID()',
            'o.id < NEXTVAL(1)',
            'o.id > EXTRACT(EPOCH FROM CURRENT_TIMESTAMP)',
        ],
    )
    def test_volatile_functions_refused(self, predicate: str) -> None:
        sql = f'SELECT o.id FROM public.orders o WHERE {predicate}'  # noqa: S608
        plan = plan_for(sql)
        decision = plan.predicate_decisions[0]

        assert decision.pushed is False
        assert decision.rejection_code is (
            PushdownRejectionCode.NON_DETERMINISTIC_OR_VOLATILE
        )

    def test_zero_source_predicate_refused(self) -> None:
        plan = plan_for('SELECT o.id FROM public.orders o WHERE 1 = 0')

        assert plan.predicate_decisions[0].rejection_code is (
            PushdownRejectionCode.MULTI_SOURCE_PREDICATE
        )

    def test_multi_source_predicate_refused(self) -> None:
        plan = plan_for(
            'SELECT o.id FROM public.orders o JOIN public.users u ON o.user_id = u.id '
            'WHERE o.id = u.id'
        )

        decision = plan.predicate_decisions[0]
        assert decision.rejection_code is (PushdownRejectionCode.MULTI_SOURCE_PREDICATE)
        assert 'o, u' in decision.reason

    def test_ambiguous_unqualified_predicate_column_refused(self) -> None:
        plan = plan_for(
            'SELECT o.id FROM public.orders o JOIN public.users u ON o.user_id = u.id '
            'WHERE id = 1'
        )

        decision = plan.predicate_decisions[0]
        assert decision.rejection_code is (
            PushdownRejectionCode.AMBIGUOUS_OR_UNRESOLVED_COLUMN
        )
        assert 'ambiguous across sources' in decision.reason

    def test_unknown_qualifier_refused(self) -> None:
        plan = plan_for('SELECT o.id FROM public.orders o WHERE z.id = 1')

        decision = plan.predicate_decisions[0]
        assert decision.rejection_code is (
            PushdownRejectionCode.AMBIGUOUS_OR_UNRESOLVED_COLUMN
        )
        assert "qualifier 'z' does not match" in decision.reason

    def test_unqualified_column_missing_from_source_refused(self) -> None:
        plan = plan_for('SELECT o.id FROM public.orders o WHERE missing = 1')

        decision = plan.predicate_decisions[0]
        assert decision.rejection_code is (
            PushdownRejectionCode.AMBIGUOUS_OR_UNRESOLVED_COLUMN
        )

    @pytest.mark.parametrize(
        'sql',
        [
            'SELECT o.id, x.v FROM public.orders o JOIN LATERAL (SELECT 1 AS v) x '
            "ON TRUE WHERE o.status = 'x'",
            "SELECT o.id FROM public.orders o NATURAL JOIN public.users p WHERE o.status = 'x'",
        ],
    )
    def test_unsupported_join_kind_refused(self, sql: str) -> None:
        plan = plan_for(sql)
        decision = plan.predicate_decisions[0]

        assert decision.rejection_code is (PushdownRejectionCode.UNSUPPORTED_JOIN_KIND)
        assert 'Cannot push predicate across' in decision.reason
        assert plan.warnings
        assert 'predicate pushdown skipped' in plan.warnings[0]

    def test_disabled_by_policy(self) -> None:
        plan = plan_for(
            "SELECT o.id, o.status FROM public.orders o WHERE o.status = 'x'",
            options=PushdownOptions(enable_predicate_pushdown=False),
        )

        decision = plan.predicate_decisions[0]
        assert decision.pushed is False
        assert decision.rejection_code is PushdownRejectionCode.DISABLED_BY_POLICY
        assert source_by_alias(plan, 'o').pushed_predicates == ()


class TestCrossDialectPushdown:
    """A predicate crosses dialects only when the guard proves equivalence."""

    def test_proven_predicate_pushed_to_bigquery_source(self) -> None:
        plan = plan_for(
            "SELECT o.id FROM public.orders o WHERE o.status = 'x'",
            source_dialects={'orders': 'bigquery'},
        )
        source = source_by_alias(plan, 'o')

        assert source.dialect == 'bigquery'
        assert source.pushed_predicates == ("status = 'x'",)
        assert source.source_select_sql is not None
        assert "WHERE status = 'x'" in source.source_select_sql

    @pytest.mark.parametrize(
        'predicate',
        [
            'o.amount / 2 > 1',
            "o.status < 'b'",
            "CAST(o.id AS text) = '1'",
            "o.note LIKE '%a%'",
        ],
    )
    def test_unproven_predicate_refused(self, predicate: str) -> None:
        sql = f'SELECT o.id FROM public.orders o WHERE {predicate}'  # noqa: S608
        plan = plan_for(sql, source_dialects={'orders': 'bigquery'})
        decision = plan.predicate_decisions[0]

        assert decision.pushed is False
        assert decision.rejection_code is (PushdownRejectionCode.UNPROVEN_CROSS_DIALECT)
        assert 'postgres -> bigquery' in decision.reason
        assert source_by_alias(plan, 'o').pushed_predicates == ()


class TestRewriteDetails:
    """Rewrites strip outer qualifiers and drop the outer WHERE when emptied."""

    def test_schema_qualifiers_stripped_in_pushed_subquery(self) -> None:
        plan = plan_for(
            'SELECT public.t1.id FROM public.t1 WHERE public.t1.id > 1',
            schema={'public.t1': {'id': 'integer'}},
        )

        assert plan.optimized_sql == (
            'SELECT t1.id FROM (SELECT id FROM public.t1 WHERE id > 1) AS t1'
        )

    def test_outer_where_dropped_when_everything_is_pushed(self) -> None:
        plan = plan_for('SELECT o.id FROM public.orders o WHERE o.id > 1')

        assert 'WHERE' not in plan.optimized_sql.split('AS o')[-1]
        assert plan.optimized_sql == (
            'SELECT o.id FROM (SELECT id FROM public.orders WHERE id > 1) AS o'
        )

    def test_retained_predicate_stays_in_outer_where(self) -> None:
        plan = plan_for(
            'SELECT o.id FROM public.orders o JOIN public.users u ON o.user_id = u.id '
            'WHERE o.id = u.id'
        )

        assert 'WHERE o.id = u.id' in plan.optimized_sql
        assert plan.modified is True

    def test_unmodified_query_is_preserved_verbatim(self) -> None:
        sql = 'SELECT o.id FROM public.orders o'
        plan = plan_for(sql, options=PushdownOptions(enable_projection_pruning=False))

        assert plan.modified is False
        assert plan.optimized_sql == sql
        assert plan.optimized_sql == plan.original_sql

    def test_source_select_sql_present_only_when_rewritten(self) -> None:
        rewriten = plan_for("SELECT o.id FROM public.orders o WHERE o.status = 'x'")
        untouched = plan_for(
            'SELECT o.id FROM public.orders o',
            options=PushdownOptions(enable_projection_pruning=False),
        )

        assert source_by_alias(rewriten, 'o').source_select_sql is not None
        assert source_by_alias(untouched, 'o').source_select_sql is None

    def test_pushed_predicate_records_target_metadata(self) -> None:
        plan = plan_for(
            "SELECT o.id FROM public.orders o WHERE o.status = 'x'",
            table_bindings={'orders': ORDERS_TABLE},
        )
        decision = plan.predicate_decisions[0]

        assert decision.target_alias == 'o'
        assert decision.target_binding_name == 'orders'
        assert decision.target_dialect == 'postgres'
        assert decision.pushed_sql == "status = 'x'"


class TestNoLeakageAndRedaction:
    """Serialized plans stay JSON-safe and never leak credentials."""

    def test_to_dict_has_no_sqlglot_objects(self) -> None:
        plan = plan_for("SELECT o.id FROM public.orders o WHERE o.status = 'x'")
        payload = plan.to_dict()

        assert set(payload) == {
            'dialect',
            'original_sql',
            'optimized_sql',
            'modified',
            'sources',
            'predicate_decisions',
            'metrics',
            'warnings',
        }
        assert 'sqlglot' not in repr(payload).lower()

    def test_executable_sql_preserved_while_serialized_views_redact(self) -> None:
        schema: SchemaCatalogInput = {ORDERS: {'id': 'integer', 'token': 'text'}}
        plan = plan_for(
            "SELECT o.id FROM public.orders o WHERE o.token = 'hunter2'", schema=schema
        )

        assert 'hunter2' in plan.optimized_sql
        assert 'hunter2' not in plan.to_dict()['optimized_sql']
        assert 'hunter2' not in plan.explain()
        assert '[REDACTED]' in plan.to_dict()['optimized_sql']

    def test_explain_is_redacted_and_stable(self) -> None:
        plan = plan_for("SELECT o.id FROM public.orders o WHERE o.status = 'x'")
        first = plan.explain()

        assert first == plan.explain()
        assert 'pushdown plan: dialect=postgres' in first
        assert 'columns: available=5 required=2 pruned=3' in first
        assert 'predicates: evaluated=1 pushed=1 retained=0' in first


class TestInputValidation:
    """Invalid input fails before any rewrite is attempted."""

    @pytest.mark.parametrize('sql', ['', '   '])
    def test_empty_sql_rejected(self, sql: str) -> None:
        with pytest.raises(SQLParseError, match='non-empty'):
            plan_for(sql)

    @pytest.mark.parametrize('dialect', ['snowflake', 'mysql', 'duckdb'])
    def test_unsupported_dialect_rejected(self, dialect: str) -> None:
        with pytest.raises(UnsupportedDialectError):
            plan_for('SELECT 1', dialect=dialect)
