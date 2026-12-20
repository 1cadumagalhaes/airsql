"""Differential SQL fixtures across every semantic category of #84.

Each case pairs one PostgreSQL statement with the BigQuery statement a naive
translation produces, together with the result rows each engine actually
returns. The pair is the contract: a dialect guard that accepts the
translation would make the two engines disagree, so every ``postgres_sql``
here must be refused when the execution dialect is BigQuery.

Every ``postgres_sql`` is a standalone ``SELECT`` over literals or ``VALUES``
lists, so an integration harness can execute it against a stock PostgreSQL 16
instance without creating any table. ``bigquery_sql`` is the statement a naive
SQLGlot translation of that text produces, and ``bigquery_expected`` records
the rows GoogleSQL returns for it (BigQuery has no ``VALUES`` table
constructor, so those rows document the engine's NULL ordering rather than a
runnable BigQuery query). ``Decimal`` marks exact PostgreSQL ``NUMERIC``
output, plain ``int``/``float`` marks BigQuery ``INT64``/``FLOAT64`` output.
Integrations normalize numerics before comparing.

Every case in this module is a genuine divergence: ``diverges_across_engines``
is ``True`` and ``postgres_expected != bigquery_expected`` for all of them. The
fixtures avoid anything platform dependent, in particular
``ROUND(double precision)`` (ties-to-even in PostgreSQL, away from zero in
BigQuery) and locale-dependent text ordering, so the rows below hold on any
PG16 build and any BigQuery region.

``schema`` exists for column-type-driven cases. None of the cases below needs
one (they carry no tables), so it stays ``None`` here; schema provenance is
covered by the dialect guard tests.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
from decimal import Decimal
from typing import TYPE_CHECKING, Any

from airsql.planner.dialect import DialectCategory

if TYPE_CHECKING:
    from collections.abc import Mapping

    from airsql.analysis.types import AnalysisDialect

__all__ = ['DIFFERENTIAL_SQL_CASES', 'DifferentialSQLCase']

_NULL_VALUES_SOURCE = 'SELECT v FROM (VALUES (1), (NULL), (2)) AS t(v)'
_NULL_KEYED_SOURCE = 'SELECT k, v FROM (VALUES (1, 10), (1, NULL), (2, 5)) AS t(k, v)'
_JSON_NULL_DOCUMENT = '{"a": null}'
_JSON_TEXT_DOCUMENT = '{"a": "hi"}'


@dataclass(frozen=True, slots=True, kw_only=True)
class DifferentialSQLCase:
    """One PostgreSQL/BigQuery pair that must not be translated silently."""

    case_id: str
    category: DialectCategory
    description: str
    postgres_sql: str
    postgres_expected: tuple[tuple[Any, ...], ...]
    bigquery_sql: str
    bigquery_expected: tuple[tuple[Any, ...], ...]
    bigquery_rule_ref: str
    diverges_across_engines: bool = True
    authored_dialect: AnalysisDialect = 'postgres'
    execution_dialect: AnalysisDialect = 'bigquery'
    schema: Mapping[str, Mapping[str, str]] | None = None


DIFFERENTIAL_SQL_CASES: tuple[DifferentialSQLCase, ...] = (
    # -- integer division ---------------------------------------------------
    DifferentialSQLCase(
        case_id='integer-division-literal',
        category=DialectCategory.INTEGER_DIVISION,
        description=(
            'PostgreSQL integer / integer stays integer and truncates to 0; '
            'SQLGlot 30.40+ renders the very same statement as BigQuery '
            '`SELECT 1 / 2`, where `/` always produces FLOAT64 and returns 0.5'
        ),
        postgres_sql='SELECT 1 / 2',
        postgres_expected=((0,),),
        bigquery_sql='SELECT 1 / 2',
        bigquery_expected=((0.5,),),
        bigquery_rule_ref=(
            'BigQuery operators: `/` on INT64 operands returns FLOAT64; DIV() '
            'is the truncating integer division'
        ),
    ),
    DifferentialSQLCase(
        case_id='integer-division-negative',
        category=DialectCategory.INTEGER_DIVISION,
        description=(
            'Negative integer division truncates toward zero in PostgreSQL '
            '(-5 / 2 = -2) and produces the fractional FLOAT64 -2.5 in BigQuery'
        ),
        postgres_sql='SELECT -5 / 2',
        postgres_expected=((-2,),),
        bigquery_sql='SELECT -5 / 2',
        bigquery_expected=((-2.5,),),
        bigquery_rule_ref='BigQuery operators: `/` promotes INT64 to FLOAT64',
    ),
    DifferentialSQLCase(
        case_id='integer-division-truncated-quotient',
        category=DialectCategory.INTEGER_DIVISION,
        description=(
            'Exact integer quotient 7 / 2 truncates to 3 in PostgreSQL while '
            'BigQuery returns 3.5 from the same characters'
        ),
        postgres_sql='SELECT 7 / 2',
        postgres_expected=((3,),),
        bigquery_sql='SELECT 7 / 2',
        bigquery_expected=((3.5,),),
        bigquery_rule_ref=(
            'BigQuery operators: `/` on INT64 returns FLOAT64; use DIV(7, 2) for 3'
        ),
    ),
    # -- decimal precision --------------------------------------------------
    DifferentialSQLCase(
        case_id='round-numeric-half-up-vs-float64',
        category=DialectCategory.DECIMAL_PRECISION,
        description=(
            'PostgreSQL decimal literals are exact NUMERIC, so ROUND(1.005, 2) '
            'sees the exact tie and returns 1.01; BigQuery literals are FLOAT64 '
            'and 1.005 is stored as 1.00499999999999989..., which rounds to 1.0'
        ),
        postgres_sql='SELECT ROUND(1.005, 2)',
        postgres_expected=((Decimal('1.01'),),),
        bigquery_sql='SELECT ROUND(1.005, 2)',
        bigquery_expected=((1.0,),),
        bigquery_rule_ref=(
            'BigQuery data types: untyped decimal literals are FLOAT64, so '
            'ROUND operates on binary floating point; NUMERIC must be written '
            "as NUMERIC '1.005'"
        ),
    ),
    DifferentialSQLCase(
        case_id='round-numeric-below-tie-vs-float64',
        category=DialectCategory.DECIMAL_PRECISION,
        description=(
            'Exact NUMERIC rounding of 0.145 at scale 2 is 0.15 in PostgreSQL '
            'while the same literal as FLOAT64 sits just below the tie '
            '(0.14499999999999999...) and rounds down to 0.14 in BigQuery'
        ),
        postgres_sql='SELECT ROUND(0.145, 2)',
        postgres_expected=((Decimal('0.15'),),),
        bigquery_sql='SELECT ROUND(0.145, 2)',
        bigquery_expected=((0.14,),),
        bigquery_rule_ref=(
            'BigQuery data types: bare decimal literals are FLOAT64, not '
            'NUMERIC, so scale-2 rounding follows IEEE-754 representation'
        ),
    ),
    DifferentialSQLCase(
        case_id='decimal-literals-exact-vs-float64-equality',
        category=DialectCategory.DECIMAL_PRECISION,
        description=(
            'PostgreSQL decimal literals are exact NUMERIC, so 0.1 + 0.2 equals '
            '0.3; BigQuery literals are FLOAT64, so 0.1 + 0.2 is '
            '0.30000000000000004 and the equality is false'
        ),
        postgres_sql='SELECT (0.1 + 0.2) = 0.3',
        postgres_expected=((True,),),
        bigquery_sql='SELECT (0.1 + 0.2) = 0.3',
        bigquery_expected=((False,),),
        bigquery_rule_ref=(
            'BigQuery data types: decimal literals default to FLOAT64 unless '
            "wrapped in NUMERIC '...'"
        ),
    ),
    # -- time zone ----------------------------------------------------------
    DifferentialSQLCase(
        case_id='extract-day-at-time-zone',
        category=DialectCategory.TIMEZONE,
        description=(
            'PostgreSQL converts a timestamptz to the named zone before '
            'extracting, so 2026-01-02T01:30Z is 2026-01-01T22:30 in '
            'America/Sao_Paulo and the day is 1; BigQuery EXTRACT over a '
            'TIMESTAMP without a time zone argument reads the UTC day, 2'
        ),
        postgres_sql=(
            "SELECT EXTRACT(DAY FROM (TIMESTAMPTZ '2026-01-02 01:30:00+00' "
            "AT TIME ZONE 'America/Sao_Paulo'))"
        ),
        postgres_expected=((Decimal(1),),),
        bigquery_sql=("SELECT EXTRACT(DAY FROM TIMESTAMP '2026-01-02 01:30:00+00')"),
        bigquery_expected=((2,),),
        bigquery_rule_ref=(
            'BigQuery date functions: EXTRACT(DAY FROM TIMESTAMP) reads the '
            'UTC day; a zone needs EXTRACT(DAY FROM TIMESTAMP, time_zone)'
        ),
    ),
    DifferentialSQLCase(
        case_id='date-trunc-week-iso-vs-sunday',
        category=DialectCategory.TIMEZONE,
        description=(
            'PostgreSQL DATE_TRUNC week starts on Monday, so Sunday '
            '2026-01-04T12:00Z truncates to 2025-12-29; BigQuery '
            'TIMESTAMP_TRUNC with WEEK starts on Sunday and keeps 2026-01-04'
        ),
        postgres_sql=(
            "SELECT DATE_TRUNC('week', TIMESTAMPTZ '2026-01-04 12:00:00+00')"
        ),
        postgres_expected=((datetime.fromisoformat('2025-12-29T00:00:00'),),),
        bigquery_sql=(
            "SELECT TIMESTAMP_TRUNC(TIMESTAMP '2026-01-04 12:00:00+00', WEEK)"
        ),
        bigquery_expected=((datetime.fromisoformat('2026-01-04T00:00:00'),),),
        bigquery_rule_ref=(
            'BigQuery date functions: TIMESTAMP_TRUNC(..., WEEK) truncates to '
            'the preceding Sunday'
        ),
    ),
    DifferentialSQLCase(
        case_id='extract-week-iso-vs-zero-indexed',
        category=DialectCategory.TIMEZONE,
        description=(
            'PostgreSQL EXTRACT(WEEK) is the ISO week number, so 2026-01-01 is '
            'week 1; BigQuery EXTRACT(WEEK) is 0-indexed from the first Sunday '
            'of the year, so the same date is week 0'
        ),
        postgres_sql="SELECT EXTRACT(WEEK FROM TIMESTAMP '2026-01-01 00:00:00')",
        postgres_expected=((Decimal(1),),),
        bigquery_sql=("SELECT EXTRACT(WEEK FROM DATETIME '2026-01-01 00:00:00')"),
        bigquery_expected=((0,),),
        bigquery_rule_ref=(
            'BigQuery date functions: EXTRACT(WEEK) returns 0..53 and counts '
            'from the first Sunday; ISO_WEEK is the ISO-8601 equivalent'
        ),
    ),
    # -- null ordering ------------------------------------------------------
    DifferentialSQLCase(
        case_id='order-by-asc-null-placement',
        category=DialectCategory.NULL_ORDERING,
        description=(
            'Implicit ascending ORDER BY puts NULLs last in PostgreSQL and '
            'first in BigQuery'
        ),
        postgres_sql=f'{_NULL_VALUES_SOURCE} ORDER BY v ASC',
        postgres_expected=((1,), (2,), (None,)),
        bigquery_sql=f'{_NULL_VALUES_SOURCE} ORDER BY v ASC',
        bigquery_expected=((None,), (1,), (2,)),
        bigquery_rule_ref=(
            'BigQuery query syntax: ORDER BY defaults to NULLS FIRST for ASC'
        ),
    ),
    DifferentialSQLCase(
        case_id='order-by-desc-null-placement',
        category=DialectCategory.NULL_ORDERING,
        description=(
            'Implicit descending ORDER BY puts NULLs first in PostgreSQL and '
            'last in BigQuery'
        ),
        postgres_sql=f'{_NULL_VALUES_SOURCE} ORDER BY v DESC',
        postgres_expected=((None,), (2,), (1,)),
        bigquery_sql=f'{_NULL_VALUES_SOURCE} ORDER BY v DESC',
        bigquery_expected=((2,), (1,), (None,)),
        bigquery_rule_ref=(
            'BigQuery query syntax: ORDER BY defaults to NULLS LAST for DESC'
        ),
    ),
    DifferentialSQLCase(
        case_id='order-by-multi-key-null-placement',
        category=DialectCategory.NULL_ORDERING,
        description=(
            'The implicit NULL placement also reorders ties inside a composite '
            'ORDER BY: PostgreSQL sorts the NULL value first within k = 1 in '
            'DESC order, BigQuery sorts it last'
        ),
        postgres_sql=f'{_NULL_KEYED_SOURCE} ORDER BY k ASC, v DESC',
        postgres_expected=((1, None), (1, 10), (2, 5)),
        bigquery_sql=f'{_NULL_KEYED_SOURCE} ORDER BY k ASC, v DESC',
        bigquery_expected=((1, 10), (1, None), (2, 5)),
        bigquery_rule_ref=(
            'BigQuery query syntax: NULLS LAST is the DESC default, so a tied '
            'key keeps the non-NULL row first'
        ),
    ),
    # -- text comparison ----------------------------------------------------
    DifferentialSQLCase(
        case_id='concat-null-propagation',
        category=DialectCategory.TEXT_COMPARISON,
        description=(
            "PostgreSQL CONCAT ignores NULL arguments and returns 'ab'; BigQuery "
            'CONCAT propagates NULL and returns NULL for the same input'
        ),
        postgres_sql="SELECT CONCAT('a', NULL, 'b')",
        postgres_expected=(('ab',),),
        bigquery_sql="SELECT CONCAT('a', NULL, 'b')",
        bigquery_expected=((None,),),
        bigquery_rule_ref=(
            'BigQuery string functions: CONCAT returns NULL if any argument is NULL'
        ),
    ),
    DifferentialSQLCase(
        case_id='substr-zero-start',
        category=DialectCategory.TEXT_COMPARISON,
        description=(
            'PostgreSQL SUBSTR counts characters before position 0 as missing, '
            "so SUBSTR('abcdef', 0, 3) yields 'ab'; BigQuery clamps a start "
            "position <= 0 to 1 and yields 'abc'"
        ),
        postgres_sql="SELECT SUBSTR('abcdef', 0, 3)",
        postgres_expected=(('ab',),),
        bigquery_sql="SELECT SUBSTR('abcdef', 0, 3)",
        bigquery_expected=(('abc',),),
        bigquery_rule_ref=(
            'BigQuery string functions: SUBSTR start position <= 0 is treated as 1'
        ),
    ),
    DifferentialSQLCase(
        case_id='substr-negative-start',
        category=DialectCategory.TEXT_COMPARISON,
        description=(
            'PostgreSQL SUBSTR with a negative start position returns the empty '
            "string; BigQuery counts from the end of the string and returns 'ef'"
        ),
        postgres_sql="SELECT SUBSTR('abcdef', -2, 2)",
        postgres_expected=(('',),),
        bigquery_sql="SELECT SUBSTR('abcdef', -2, 2)",
        bigquery_expected=(('ef',),),
        bigquery_rule_ref=(
            'BigQuery string functions: a negative SUBSTR position counts back '
            'from the end of the string'
        ),
    ),
    # -- cast ---------------------------------------------------------------
    DifferentialSQLCase(
        case_id='cast-numeric-string-to-boolean',
        category=DialectCategory.CAST,
        description=(
            "PostgreSQL accepts 1/0 as boolean spellings, so CAST('1' AS "
            'BOOLEAN) is true; BigQuery BOOL parsing only accepts true/false, '
            "so CAST('1' AS BOOL) raises and SAFE_CAST returns NULL"
        ),
        postgres_sql="SELECT CAST('1' AS BOOLEAN)",
        postgres_expected=((True,),),
        bigquery_sql="SELECT SAFE_CAST('1' AS BOOL)",
        bigquery_expected=((None,),),
        bigquery_rule_ref=(
            'BigQuery conversion rules: CAST(STRING AS BOOL) accepts only '
            "'true'/'false'; CAST('1' AS BOOL) raises an error"
        ),
    ),
    DifferentialSQLCase(
        case_id='cast-yes-string-to-boolean',
        category=DialectCategory.CAST,
        description=(
            "PostgreSQL accepts the 'yes'/'no' boolean spellings, so CAST('yes' "
            "AS BOOLEAN) is true; BigQuery CAST('yes' AS BOOL) raises and "
            'SAFE_CAST returns NULL'
        ),
        postgres_sql="SELECT CAST('yes' AS BOOLEAN)",
        postgres_expected=((True,),),
        bigquery_sql="SELECT SAFE_CAST('yes' AS BOOL)",
        bigquery_expected=((None,),),
        bigquery_rule_ref=(
            'BigQuery conversion rules: only true/false are valid STRING to BOOL inputs'
        ),
    ),
    DifferentialSQLCase(
        case_id='cast-bytes-to-text',
        category=DialectCategory.CAST,
        description=(
            'PostgreSQL CAST(bytea AS TEXT) applies the bytea output function '
            'and returns the hex notation \\x6162; BigQuery CAST(BYTES AS '
            "STRING) decodes UTF-8 and returns 'ab'"
        ),
        postgres_sql="SELECT CAST(CAST(E'\\\\x6162' AS BYTEA) AS TEXT)",
        postgres_expected=(('\\x6162',),),
        bigquery_sql="SELECT CAST(b'ab' AS STRING)",
        bigquery_expected=(('ab',),),
        bigquery_rule_ref=(
            'BigQuery conversion rules: BYTES to STRING decodes UTF-8, while '
            'PostgreSQL bytea to text emits the hex-escaped representation'
        ),
    ),
    # -- json ---------------------------------------------------------------
    DifferentialSQLCase(
        case_id='json-null-is-not-sql-null',
        category=DialectCategory.JSON,
        description=(
            'PostgreSQL `->` returns the JSON value null for a JSON null, which '
            'is not SQL NULL, so IS NULL is false; BigQuery JSON_VALUE returns '
            'SQL NULL for it, so IS NULL is true'
        ),
        postgres_sql=f"""SELECT ('{_JSON_NULL_DOCUMENT}'::jsonb -> 'a') IS NULL""",
        postgres_expected=((False,),),
        bigquery_sql=(
            f"""SELECT JSON_VALUE(JSON '{_JSON_NULL_DOCUMENT}', '$.a') IS NULL"""
        ),
        bigquery_expected=((True,),),
        bigquery_rule_ref=(
            'BigQuery JSON functions: JSON_VALUE returns SQL NULL for a JSON '
            'null; JSON_QUERY returns the JSON null text'
        ),
    ),
    DifferentialSQLCase(
        case_id='json-arrow-vs-to-json-string',
        category=DialectCategory.JSON,
        description=(
            "PostgreSQL `->>` returns the unquoted scalar text 'hi'; BigQuery "
            'TO_JSON_STRING over JSON_QUERY returns the JSON-encoded string '
            '\'"hi"\''
        ),
        postgres_sql=f"""SELECT '{_JSON_TEXT_DOCUMENT}'::jsonb ->> 'a'""",
        postgres_expected=(('hi',),),
        bigquery_sql=(
            f"""SELECT TO_JSON_STRING(JSON_QUERY(JSON '{_JSON_TEXT_DOCUMENT}', '$.a'))"""
        ),
        bigquery_expected=(('"hi"',),),
        bigquery_rule_ref=(
            'BigQuery JSON functions: JSON_QUERY returns JSON, JSON_VALUE '
            'returns a SQL STRING without quotes'
        ),
    ),
    DifferentialSQLCase(
        case_id='json-typeof-vs-json-value-null',
        category=DialectCategory.JSON,
        description=(
            "PostgreSQL jsonb_typeof over a JSON null returns the text 'null'; "
            'the BigQuery JSON_VALUE equivalent returns SQL NULL, so the two '
            'engines disagree on both type and value'
        ),
        postgres_sql=f"""SELECT jsonb_typeof('{_JSON_NULL_DOCUMENT}'::jsonb -> 'a')""",
        postgres_expected=(('null',),),
        bigquery_sql=f"""SELECT JSON_VALUE(JSON '{_JSON_NULL_DOCUMENT}', '$.a')""",
        bigquery_expected=((None,),),
        bigquery_rule_ref=(
            'BigQuery JSON functions: JSON_VALUE returns SQL NULL for JSON '
            'null rather than a type name'
        ),
    ),
)
