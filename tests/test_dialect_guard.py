"""Unit tests for the fail-closed cross-dialect translation guard (#84)."""

from __future__ import annotations

import subprocess
import sys
from dataclasses import FrozenInstanceError
from typing import Any, cast

import pytest

from airsql.analysis.types import (
    MultiStatementSQLError,
    SchemaCatalogInput,
    SQLAnalysisError,
    SQLParseError,
    UnsupportedDialectError,
    UnsupportedStatementError,
)
from airsql.planner.dialect import (
    DialectCategory,
    DialectGuardResult,
    DialectTranslationPolicy,
    TranslationStatus,
    UnprovenDialectTranslationError,
    guard_dialect_translation,
    guard_predicate_translation,
)
from tests.fixtures.differential_sql import (
    DIFFERENTIAL_SQL_CASES,
    DifferentialSQLCase,
)

PG = 'postgres'
BQ = 'bigquery'

_TEXT_VS_INTEGER_SCHEMA: SchemaCatalogInput = {
    's1.t': {'x': 'text'},
    's2.t': {'x': 'integer'},
}
_TEXT_VS_INTEGER_SCHEMA_REVERSED: SchemaCatalogInput = {
    's2.t': {'x': 'integer'},
    's1.t': {'x': 'text'},
}
_BOTH_SCHEMA_ORDERS = (
    _TEXT_VS_INTEGER_SCHEMA,
    _TEXT_VS_INTEGER_SCHEMA_REVERSED,
)

_PG_ONLY_SQL = """-- keep this comment
SELECT DISTINCT ON (status) id,   status
FROM public.orders   -- trailing comment
WHERE note ILIKE '%paid%'
ORDER BY status, id;
"""

_PROVEN_EQUIVALENT_SQL = (
    (
        'left-join',
        'SELECT t.a FROM public.orders AS t LEFT JOIN public.users AS u '
        "ON t.user_id = u.id WHERE t.status = 'paid'",
    ),
    (
        'alias-and-limit',
        'SELECT id, name AS alias_name FROM public.t ORDER BY id NULLS LAST LIMIT 10',
    ),
    ('union-all', 'SELECT a FROM t1 UNION ALL SELECT a FROM t2'),
    (
        'case-when-text',
        "SELECT CASE WHEN status = 'a' THEN 1 ELSE 2 END AS k FROM public.orders",
    ),
    ('count-star', 'SELECT COUNT(*) FROM public.orders'),
    (
        'group-by-having',
        'SELECT t.a, COUNT(*) AS c FROM t GROUP BY t.a HAVING COUNT(*) > 1',
    ),
    ('nulls-last', 'SELECT a FROM t ORDER BY a DESC NULLS LAST'),
)


class TestNativePreservation:
    """Same-dialect SQL is never re-rendered and never parsed."""

    @pytest.mark.parametrize('dialect', [PG, BQ])
    def test_preserves_dialect_specific_sql_verbatim(self, dialect: str) -> None:
        sql = _PG_ONLY_SQL if dialect == PG else 'SELECT `p.d.t`.id FROM `p.d.t`'
        result = guard_dialect_translation(
            sql, authored_dialect=dialect, execution_dialect=dialect
        )

        assert result.status is TranslationStatus.PRESERVED_NATIVE
        assert result.preserved_verbatim is True
        assert result.sql == sql
        assert result.original_sql == sql
        assert result.divergences == ()
        assert result.is_safe is True
        assert result.require_safe() == sql

    def test_native_guard_does_not_import_sqlglot(self) -> None:
        script = (
            'import sys;'
            'from airsql.planner.dialect import guard_dialect_translation;'
            'guard_dialect_translation('
            '"SELECT 1", authored_dialect="postgres", '
            'execution_dialect="postgres");'
            'print("sqlglot" in sys.modules)'
        )
        completed = subprocess.run(  # noqa: S603
            [sys.executable, '-c', script],
            capture_output=True,
            text=True,
            check=True,
        )

        assert completed.stdout.strip() == 'False'

    def test_preserve_native_false_parses_and_re_renders(self) -> None:
        sql = 'SELECT   1   AS  x  -- comment'
        result = guard_dialect_translation(
            sql,
            authored_dialect=PG,
            execution_dialect=PG,
            policy=DialectTranslationPolicy(preserve_native=False),
        )

        assert result.status is TranslationStatus.PRESERVED_NATIVE
        assert result.preserved_verbatim is False
        assert result.sql is not None
        assert result.sql != sql
        assert 'SELECT 1 AS x' in result.sql

    def test_result_is_frozen(self) -> None:
        result = guard_dialect_translation(
            'SELECT 1', authored_dialect=PG, execution_dialect=PG
        )

        with pytest.raises(FrozenInstanceError):
            cast('Any', result).status = TranslationStatus.REFUSED


class TestIntegerDivisionRefusal:
    """SQLGlot 30.40+ renders PostgreSQL integer division as BigQuery `/`."""

    def test_pg_to_bq_refused_with_structured_divergence(self) -> None:
        result = guard_dialect_translation(
            'SELECT 1/2', authored_dialect=PG, execution_dialect=BQ
        )

        assert result.status is TranslationStatus.REFUSED
        assert result.sql is None
        assert result.is_safe is False
        assert len(result.divergences) == 1
        divergence = result.divergences[0]
        assert divergence.category is DialectCategory.INTEGER_DIVISION
        assert divergence.code == 'integer_division'
        assert divergence.expression_sql == '1 / 2'
        assert divergence.authored_dialect == PG
        assert divergence.execution_dialect == BQ
        assert divergence.remediation is not None
        assert 'cast operands explicitly' in divergence.remediation
        assert 'Division, integer division and modulo' in divergence.message

    def test_bq_to_pg_refused(self) -> None:
        result = guard_dialect_translation(
            'SELECT 1 / 2', authored_dialect=BQ, execution_dialect=PG
        )

        assert result.status is TranslationStatus.REFUSED
        assert result.divergences[0].category is DialectCategory.INTEGER_DIVISION
        assert result.divergences[0].authored_dialect == BQ

    def test_divergence_to_dict_is_json_safe(self) -> None:
        result = guard_dialect_translation(
            'SELECT 1/2', authored_dialect=PG, execution_dialect=BQ
        )

        payload = result.to_dict()
        assert payload['status'] == 'refused'
        assert payload['sql'] is None
        assert payload['original_sql'] == 'SELECT 1/2'
        assert payload['divergences'][0]['category'] == 'integer_division'
        assert payload['divergences'][0]['code'] == 'integer_division'
        assert set(payload['checked_categories']) == {
            'integer_division',
            'decimal_precision',
            'timezone',
            'null_ordering',
            'text_comparison',
            'cast',
            'json',
        }


class TestDifferentialFixtureCoverage:
    """Every differential case is preserved natively and refused cross-engine."""

    def test_fixture_covers_every_category(self) -> None:
        counted: dict[DialectCategory, int] = {}
        divergent: dict[DialectCategory, int] = {}
        for case in DIFFERENTIAL_SQL_CASES:
            counted[case.category] = counted.get(case.category, 0) + 1
            if (
                case.diverges_across_engines
                and case.postgres_expected != case.bigquery_expected
            ):
                divergent[case.category] = divergent.get(case.category, 0) + 1

        semantic = {
            DialectCategory.INTEGER_DIVISION,
            DialectCategory.DECIMAL_PRECISION,
            DialectCategory.TIMEZONE,
            DialectCategory.NULL_ORDERING,
            DialectCategory.TEXT_COMPARISON,
            DialectCategory.CAST,
            DialectCategory.JSON,
        }
        assert set(counted) == semantic
        for category in sorted(semantic):
            assert counted[category] >= 3, category
            assert divergent.get(category, 0) >= 3, category
        assert len(DIFFERENTIAL_SQL_CASES) >= 21
        assert len({case.case_id for case in DIFFERENTIAL_SQL_CASES}) == len(
            DIFFERENTIAL_SQL_CASES
        )

    def test_divergence_flag_matches_recorded_rows(self) -> None:
        for case in DIFFERENTIAL_SQL_CASES:
            same_rows = case.postgres_expected == case.bigquery_expected
            assert case.diverges_across_engines is not same_rows, case.case_id

    @pytest.mark.parametrize(
        'case',
        DIFFERENTIAL_SQL_CASES,
        ids=[case.case_id for case in DIFFERENTIAL_SQL_CASES],
    )
    def test_native_preservation(self, case: DifferentialSQLCase) -> None:
        result = guard_dialect_translation(
            case.postgres_sql,
            authored_dialect=case.authored_dialect,
            execution_dialect=case.authored_dialect,
        )

        assert result.status is TranslationStatus.PRESERVED_NATIVE
        assert result.sql == case.postgres_sql

    @pytest.mark.parametrize(
        'case',
        DIFFERENTIAL_SQL_CASES,
        ids=[case.case_id for case in DIFFERENTIAL_SQL_CASES],
    )
    def test_cross_dialect_refused_with_expected_category(
        self, case: DifferentialSQLCase
    ) -> None:
        result = guard_dialect_translation(
            case.postgres_sql,
            authored_dialect=case.authored_dialect,
            execution_dialect=case.execution_dialect,
            schema=cast('SchemaCatalogInput | None', case.schema),
        )

        assert result.status is TranslationStatus.REFUSED, case.case_id
        assert case.category in {item.category for item in result.divergences}

    @pytest.mark.parametrize(
        'case',
        DIFFERENTIAL_SQL_CASES,
        ids=[case.case_id for case in DIFFERENTIAL_SQL_CASES],
    )
    def test_every_postgres_sql_parses(self, case: DifferentialSQLCase) -> None:
        result = guard_dialect_translation(
            case.postgres_sql,
            authored_dialect=case.authored_dialect,
            execution_dialect=case.authored_dialect,
            policy=DialectTranslationPolicy(preserve_native=False),
        )

        assert result.status is TranslationStatus.PRESERVED_NATIVE
        assert result.sql is not None


class TestNullOrdering:
    """Implicit NULL placement is refused; an explicit clause is proven."""

    _SOURCE = 'SELECT v FROM (SELECT 1 AS v UNION ALL SELECT NULL) AS t ORDER BY v'

    @pytest.mark.parametrize('suffix', ['', ' DESC'])
    def test_implicit_order_by_refused_pg_to_bq(self, suffix: str) -> None:
        result = guard_dialect_translation(
            f'{self._SOURCE}{suffix}', authored_dialect=PG, execution_dialect=BQ
        )

        assert result.status is TranslationStatus.REFUSED
        categories = {item.category for item in result.divergences}
        assert DialectCategory.NULL_ORDERING in categories

    @pytest.mark.parametrize('suffix', ['', ' DESC'])
    def test_implicit_order_by_refused_bq_to_pg(self, suffix: str) -> None:
        result = guard_dialect_translation(
            f'{self._SOURCE}{suffix}', authored_dialect=BQ, execution_dialect=PG
        )

        assert result.status is TranslationStatus.REFUSED
        categories = {item.category for item in result.divergences}
        assert DialectCategory.NULL_ORDERING in categories

    @pytest.mark.parametrize(
        'suffix',
        [' NULLS FIRST', ' NULLS LAST', ' DESC NULLS FIRST', ' DESC NULLS LAST'],
    )
    @pytest.mark.parametrize(('authored', 'execution'), [(PG, BQ), (BQ, PG)])
    def test_explicit_nulls_clause_is_proven_equivalent(
        self, suffix: str, authored: str, execution: str
    ) -> None:
        result = guard_dialect_translation(
            f'{self._SOURCE}{suffix}',
            authored_dialect=authored,
            execution_dialect=execution,
        )

        assert result.status is TranslationStatus.PROVEN_EQUIVALENT
        assert result.divergences == ()
        assert result.sql is not None
        assert 'ORDER BY' in result.sql.upper()


class TestProvenEquivalentSubset:
    """Statements inside the proven subset translate without divergence."""

    @pytest.mark.parametrize(
        ('name', 'sql'),
        _PROVEN_EQUIVALENT_SQL,
        ids=[item[0] for item in _PROVEN_EQUIVALENT_SQL],
    )
    def test_proven_equivalent(self, name: str, sql: str) -> None:
        result = guard_dialect_translation(
            sql, authored_dialect=PG, execution_dialect=BQ
        )

        assert result.status is TranslationStatus.PROVEN_EQUIVALENT, name
        assert result.divergences == ()
        assert result.preserved_verbatim is False
        assert result.require_safe()


class TestSchemaProvenance:
    """Column types flow from the declared schema, never from column names."""

    @pytest.mark.parametrize('schema', _BOTH_SCHEMA_ORDERS)
    def test_direct_text_column_refused(self, schema: SchemaCatalogInput) -> None:
        sql = 'SELECT x FROM s1.t WHERE x < 5'

        result = guard_dialect_translation(
            sql, authored_dialect=PG, execution_dialect=BQ, schema=schema
        )

        assert result.status is TranslationStatus.REFUSED
        assert {item.category for item in result.divergences} == {
            DialectCategory.TEXT_COMPARISON
        }

    @pytest.mark.parametrize('schema', _BOTH_SCHEMA_ORDERS)
    def test_direct_integer_column_proven(self, schema: SchemaCatalogInput) -> None:
        result = guard_dialect_translation(
            'SELECT x FROM s2.t WHERE x < 5',
            authored_dialect=PG,
            execution_dialect=BQ,
            schema=schema,
        )

        assert result.status is TranslationStatus.PROVEN_EQUIVALENT

    @pytest.mark.parametrize('schema', _BOTH_SCHEMA_ORDERS)
    def test_unqualified_column_uses_merged_types(
        self, schema: SchemaCatalogInput
    ) -> None:
        result = guard_dialect_translation(
            'SELECT x < 5 FROM t',
            authored_dialect=PG,
            execution_dialect=BQ,
            schema=schema,
        )

        assert result.status is TranslationStatus.REFUSED
        assert {item.category for item in result.divergences} == {
            DialectCategory.TEXT_COMPARISON
        }

    @pytest.mark.parametrize(
        'sql',
        [
            'SELECT q.x < 5 FROM (SELECT x FROM s1.t) q',
            'SELECT q.y < 5 FROM (SELECT x AS y FROM s1.t) q',
            'SELECT q.y < 5 FROM (SELECT x FROM s1.t) AS q(y)',
            'WITH c AS (SELECT x FROM s1.t) SELECT x < 5 FROM c',
            'SELECT v < 5 FROM (SELECT x AS v FROM (SELECT x FROM s1.t) i) o',
            'SELECT 1 FROM s1.t WHERE x < 5',
            'SELECT q.x < 5 FROM (SELECT * FROM s1.t) q',
            'SELECT k < 5 FROM (SELECT x AS k FROM s1.t UNION ALL SELECT 1 AS k) u',
            'SELECT "x" < 5 FROM s1.t',
        ],
    )
    def test_derived_scope_types_refused(self, sql: str) -> None:
        result = guard_dialect_translation(
            sql,
            authored_dialect=PG,
            execution_dialect=BQ,
            schema=_TEXT_VS_INTEGER_SCHEMA,
        )

        assert result.status is TranslationStatus.REFUSED, sql
        assert DialectCategory.TEXT_COMPARISON in {
            item.category for item in result.divergences
        }

    def test_order_by_text_output_alias_refused(self) -> None:
        result = guard_dialect_translation(
            'SELECT x AS k FROM s1.t ORDER BY k',
            authored_dialect=PG,
            execution_dialect=BQ,
            schema=_TEXT_VS_INTEGER_SCHEMA,
        )

        assert result.status is TranslationStatus.REFUSED
        assert DialectCategory.NULL_ORDERING in {
            item.category for item in result.divergences
        }

    def test_numeric_arithmetic_on_derived_column_refused(self) -> None:
        result = guard_dialect_translation(
            'SELECT q.v + 0.5 FROM (SELECT x AS v FROM s2.t) q',
            authored_dialect=PG,
            execution_dialect=BQ,
            schema=_TEXT_VS_INTEGER_SCHEMA,
        )

        assert result.status is TranslationStatus.REFUSED
        assert DialectCategory.DECIMAL_PRECISION in {
            item.category for item in result.divergences
        }

    def test_json_column_through_derived_table_refused(self) -> None:
        result = guard_dialect_translation(
            "SELECT u.j -> 'a' FROM (SELECT j FROM s1.t) u",
            authored_dialect=PG,
            execution_dialect=BQ,
            schema={'s1.t': {'j': 'jsonb'}},
        )

        assert result.status is TranslationStatus.REFUSED
        assert DialectCategory.JSON in {item.category for item in result.divergences}

    def test_timestamp_column_refused(self) -> None:
        result = guard_dialect_translation(
            'SELECT created_at > CURRENT_DATE FROM s1.t',
            authored_dialect=PG,
            execution_dialect=BQ,
            schema={'s1.t': {'created_at': 'timestamptz'}},
        )

        assert result.status is TranslationStatus.REFUSED
        assert DialectCategory.TIMEZONE in {
            item.category for item in result.divergences
        }

    def test_bigquery_three_part_name_resolves(self) -> None:
        result = guard_dialect_translation(
            'SELECT `p.d.t`.x < 5 FROM `p.d.t`',
            authored_dialect=BQ,
            execution_dialect=PG,
            schema={'p.d.t': {'x': 'text'}},
        )

        assert result.status is TranslationStatus.REFUSED
        assert DialectCategory.TEXT_COMPARISON in {
            item.category for item in result.divergences
        }

    def test_recursive_cte_terminates(self) -> None:
        result = guard_dialect_translation(
            'WITH RECURSIVE c(n) AS ('
            'SELECT 1 UNION ALL SELECT n + 1 FROM c WHERE n < 5'
            ') SELECT n FROM c',
            authored_dialect=PG,
            execution_dialect=BQ,
        )

        assert result.status is TranslationStatus.PROVEN_EQUIVALENT


class TestPredicateMode:
    """Standalone predicates are validated and guarded like statements."""

    def test_simple_predicate_proven_equivalent(self) -> None:
        result = guard_predicate_translation(
            'a = 1', authored_dialect=PG, execution_dialect=BQ
        )

        assert result.status is TranslationStatus.PROVEN_EQUIVALENT
        assert result.sql == 'a = 1'

    def test_predicate_cross_dialect_divergence_refused(self) -> None:
        result = guard_predicate_translation(
            'a / 2 > 1', authored_dialect=PG, execution_dialect=BQ
        )

        assert result.status is TranslationStatus.REFUSED
        assert result.divergences[0].category is DialectCategory.INTEGER_DIVISION

    @pytest.mark.parametrize(
        'predicate',
        [
            'a = 1 LIMIT 1',
            'a = 1 GROUP BY a',
            'a = 1 ORDER BY a',
            'a = 1 HAVING COUNT(*) > 1',
            'a = 1 QUALIFY ROW_NUMBER() OVER () = 1',
            'a = 1 OFFSET 1',
            'a = 1 FETCH FIRST 1 ROWS ONLY',
        ],
    )
    def test_trailing_clauses_rejected(self, predicate: str) -> None:
        with pytest.raises(SQLParseError, match='trailing clauses'):
            guard_predicate_translation(
                predicate, authored_dialect=PG, execution_dialect=BQ
            )

    @pytest.mark.parametrize(
        'predicate',
        [
            'a = 1 UNION SELECT 1',
            'a INTO target',
            'WITH x AS (SELECT 1) SELECT a = 1',
            'a = 1) OR (1 = 1',
        ],
    )
    def test_non_predicate_shapes_rejected(self, predicate: str) -> None:
        with pytest.raises(SQLParseError):
            guard_predicate_translation(
                predicate, authored_dialect=PG, execution_dialect=BQ
            )

    @pytest.mark.parametrize('predicate', ['', '   ', '\n\t'])
    def test_empty_predicate_rejected(self, predicate: str) -> None:
        with pytest.raises(SQLParseError, match='non-empty'):
            guard_predicate_translation(
                predicate, authored_dialect=PG, execution_dialect=BQ
            )


class TestPolicies:
    """Policy knobs only ever tighten or narrow what the guard accepts."""

    def test_allow_proven_translation_false_refuses_everything(self) -> None:
        result = guard_dialect_translation(
            'SELECT a FROM t',
            authored_dialect=PG,
            execution_dialect=BQ,
            policy=DialectTranslationPolicy(allow_proven_translation=False),
        )

        assert result.status is TranslationStatus.REFUSED
        assert result.divergences[0].category is DialectCategory.DIALECT_SYNTAX
        assert result.divergences[0].code == 'cross_dialect_disabled'

    def test_require_explicit_null_ordering_false_allows_implicit(self) -> None:
        result = guard_dialect_translation(
            'SELECT v FROM (SELECT 1 AS v) AS t ORDER BY v',
            authored_dialect=PG,
            execution_dialect=BQ,
            policy=DialectTranslationPolicy(require_explicit_null_ordering=False),
        )

        assert result.status is TranslationStatus.PROVEN_EQUIVALENT

    def test_allow_text_equality_false_refuses_text_equality(self) -> None:
        result = guard_dialect_translation(
            "SELECT a = 'x' FROM t",
            authored_dialect=PG,
            execution_dialect=BQ,
            policy=DialectTranslationPolicy(allow_text_equality=False),
        )

        assert result.status is TranslationStatus.REFUSED
        assert result.divergences[0].category is DialectCategory.TEXT_COMPARISON
        assert result.divergences[0].code == 'text_equality'

    def test_strict_raises_with_categories_in_message(self) -> None:
        with pytest.raises(UnprovenDialectTranslationError) as excinfo:
            guard_dialect_translation(
                'SELECT 1/2',
                authored_dialect=PG,
                execution_dialect=BQ,
                strict=True,
            )

        error = excinfo.value
        assert isinstance(error, SQLAnalysisError)
        assert error.code == 'unproven_dialect_translation'
        assert 'integer_division' in str(error)
        assert error.result.status is TranslationStatus.REFUSED
        assert error.sql is None
        assert error.divergences == error.result.divergences

    def test_proven_translation_does_not_raise_in_strict_mode(self) -> None:
        result = guard_dialect_translation(
            'SELECT a FROM t', authored_dialect=PG, execution_dialect=BQ, strict=True
        )

        assert result.status is TranslationStatus.PROVEN_EQUIVALENT


class TestUnsupportedInput:
    """Unsupported dialects and non-query statements fail closed."""

    @pytest.mark.parametrize('dialect', ['snowflake', 'mysql', 'duckdb'])
    def test_unsupported_authored_dialect(self, dialect: str) -> None:
        with pytest.raises(UnsupportedDialectError, match='Unsupported SQL dialect'):
            guard_dialect_translation(
                'SELECT 1', authored_dialect=dialect, execution_dialect=PG
            )

    @pytest.mark.parametrize('dialect', ['snowflake', 'mysql', 'duckdb'])
    def test_unsupported_execution_dialect(self, dialect: str) -> None:
        with pytest.raises(UnsupportedDialectError):
            guard_dialect_translation(
                'SELECT 1', authored_dialect=PG, execution_dialect=dialect
            )

    def test_multi_statement_rejected(self) -> None:
        with pytest.raises(MultiStatementSQLError):
            guard_dialect_translation(
                'SELECT 1; SELECT 2', authored_dialect=PG, execution_dialect=BQ
            )

    @pytest.mark.parametrize(
        'sql',
        [
            'DROP TABLE t',
            'INSERT INTO t VALUES (1)',
            'UPDATE t SET a = 1',
            'DELETE FROM t',
            'CREATE TABLE t (a int)',
        ],
    )
    def test_command_sql_rejected(self, sql: str) -> None:
        with pytest.raises(UnsupportedStatementError):
            guard_dialect_translation(sql, authored_dialect=PG, execution_dialect=BQ)

    @pytest.mark.parametrize('sql', ['', '   '])
    def test_empty_sql_rejected(self, sql: str) -> None:
        with pytest.raises(SQLParseError, match='non-empty'):
            guard_dialect_translation(sql, authored_dialect=PG, execution_dialect=BQ)


class TestNoLeakageAndRedaction:
    """Public results never expose SQLGlot internals and never leak secrets."""

    _SQL_WITH_DSN = (
        'SELECT CAST(token AS int) FROM public.t '
        "WHERE dsn = 'postgresql://user:hunter2@host/db'"
    )

    def test_no_sqlglot_objects_in_result(self) -> None:
        for sql, authored, execution in (
            ('SELECT 1', PG, PG),
            ('SELECT 1/2', PG, BQ),
            ('SELECT a FROM t', PG, BQ),
        ):
            result = guard_dialect_translation(
                sql, authored_dialect=authored, execution_dialect=execution
            )
            assert isinstance(result, DialectGuardResult)
            for value in result.to_dict().values():
                assert 'sqlglot' not in repr(type(value)).lower()
            for divergence in result.divergences:
                for value in divergence.to_dict().values():
                    assert 'sqlglot' not in repr(value).lower()

    def test_executable_sql_preserved_while_serialized_views_redact(self) -> None:
        native = guard_dialect_translation(
            self._SQL_WITH_DSN, authored_dialect=PG, execution_dialect=PG
        )

        assert native.sql == self._SQL_WITH_DSN
        assert native.original_sql == self._SQL_WITH_DSN
        assert 'hunter2' not in native.to_dict()['sql']
        assert 'hunter2' not in native.to_dict()['original_sql']
        assert '[REDACTED]' in native.to_dict()['sql']

    def test_explain_redacts_secrets(self) -> None:
        refused = guard_dialect_translation(
            self._SQL_WITH_DSN, authored_dialect=PG, execution_dialect=BQ
        )

        assert refused.original_sql == self._SQL_WITH_DSN
        explanation = refused.explain()
        assert 'hunter2' not in explanation
        assert 'dialect guard: postgres -> bigquery (refused)' in explanation

    def test_divergences_are_deterministically_ordered(self) -> None:
        first = guard_dialect_translation(
            'SELECT CAST(1/2 AS numeric)', authored_dialect=PG, execution_dialect=BQ
        )
        second = guard_dialect_translation(
            'SELECT CAST(1/2 AS numeric)', authored_dialect=PG, execution_dialect=BQ
        )

        assert [item.to_dict() for item in first.divergences] == [
            item.to_dict() for item in second.divergences
        ]
        ordered = [
            (item.category.value, item.code, item.expression_sql or '')
            for item in first.divergences
        ]
        assert ordered == sorted(ordered)
