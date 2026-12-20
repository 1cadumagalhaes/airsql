"""Unit, edge-case, and regression tests for :mod:`airsql.analysis`."""

from __future__ import annotations

import dataclasses
import json
from typing import TYPE_CHECKING, Any, cast

import pytest

from airsql import modes
from airsql.analysis import (
    AmbiguousColumnError,
    DiagnosticCode,
    DiagnosticSeverity,
    MultiStatementSQLError,
    ParameterStyle,
    SQLAnalysisError,
    SQLParseError,
    StatementKind,
    TableIdentifier,
    UnresolvedColumnError,
    UnresolvedStarError,
    UnsupportedDialectError,
    UnsupportedStatementError,
    analyze_sql,
    bind_sql_sources,
    extract_column_lineage,
    rewrite_sql_tables,
)
from airsql.analysis._schema import NormalizedSchemaCatalog
from airsql.decorators import _SQLDDLDecoratedOperator, sql
from airsql.schema import CanonicalType, ColumnSpec, SchemaSpec
from airsql.table import Table
from tests.fixtures.sql_analysis import (
    BQ_CASE_SCHEMA,
    LINEAGE_FIXTURES,
    PG_ANALYTICS_SCHEMA,
    PG_ESCAPED_QUOTE_IDENTIFIER,
    PG_MIXED_SCHEMA,
    REJECTED_SQL_FIXTURES,
    REWRITE_FIXTURES,
    SOURCE_BINDING_FIXTURES,
    SQL_PG_AMBIGUOUS_NO_SCHEMA,
    SQL_PG_AMBIGUOUS_SELF_JOIN,
    SQL_PG_AMBIGUOUS_SHARED,
    SQL_PG_COUNT_STAR,
    SQL_PG_MULTI_CTE,
    SQL_PG_QUALIFIED_STAR,
    SQL_PG_QUALIFIED_STAR_UNKNOWN,
    SQL_PG_QUOTED_MIXED,
    SQL_PG_RECURSIVE_EXPLICIT,
    SQL_PG_RECURSIVE_IMPLICIT,
    SQL_PG_SCALAR_SUBQUERY_CORRELATED_UNQUALIFIED,
    SQL_PG_SELF_JOIN_UNALIASED,
    SQL_PG_STAR_FULL,
    SQL_PG_STAR_PARTIAL,
    SQL_PG_STAR_UNKNOWN,
    SQL_PG_TWO_SCHEMAS_UNALIASED,
    SQL_PG_UNIQUE_UNQUALIFIED,
    ExpectedEdge,
    LineageFixture,
    RejectedSQLFixture,
    RewriteFixture,
    SourceBindingFixture,
)

_ERROR_BY_NAME: dict[str, type[SQLAnalysisError]] = {
    'MultiStatementSQLError': MultiStatementSQLError,
    'UnsupportedStatementError': UnsupportedStatementError,
    'UnsupportedDialectError': UnsupportedDialectError,
    'SQLParseError': SQLParseError,
}


if TYPE_CHECKING:
    from collections.abc import Iterator

    from airsql.analysis.types import SchemaCatalogInput


def _iter_child_objects(obj: Any) -> Iterator[Any]:
    if dataclasses.is_dataclass(obj) and not isinstance(obj, type):
        for field in dataclasses.fields(obj):
            yield getattr(obj, field.name)
    elif isinstance(obj, dict):
        for key, value in obj.items():
            yield key
            yield value
    elif isinstance(obj, (list, tuple, set, frozenset)):
        yield from obj
    elif isinstance(obj, BaseException):
        yield from vars(obj).values()
        yield from obj.args


def _assert_no_sqlglot_objects(obj: Any, seen: set[int] | None = None) -> None:
    """Recursively assert that no reachable object originates from sqlglot."""
    if seen is None:
        seen = set()
    obj_id = id(obj)
    if obj_id in seen:
        return
    seen.add(obj_id)

    module = getattr(type(obj), '__module__', '') or ''
    assert not module.startswith('sqlglot'), (
        f'Leaked sqlglot object {obj!r} from module {module!r}'
    )
    for child in _iter_child_objects(obj):
        _assert_no_sqlglot_objects(child, seen)


def _edge_tuples(
    edges: tuple[Any, ...],
) -> list[tuple[str, str, str, str, tuple[str, ...]]]:
    return sorted(
        (
            edge.output_column,
            edge.source.qualified_name,
            edge.source_column,
            edge.transformation,
            edge.via_ctes,
        )
        for edge in edges
    )


def _expected_edge_tuples(
    edges: tuple[ExpectedEdge, ...],
) -> list[tuple[str, str, str, str, tuple[str, ...]]]:
    return sorted(
        (
            edge.output_column,
            edge.source,
            edge.source_column,
            edge.transformation,
            edge.via_ctes,
        )
        for edge in edges
    )


# ---------------------------------------------------------------------------
# Source binding & CTE fixtures
# ---------------------------------------------------------------------------


@pytest.mark.parametrize('fixture', SOURCE_BINDING_FIXTURES, ids=lambda f: f.name)
def test_source_binding_fixtures(fixture: SourceBindingFixture) -> None:
    sources = bind_sql_sources(
        fixture.sql,
        dialect=fixture.dialect,
        schema=fixture.schema,
        default_catalog=fixture.default_catalog,
        default_schema=fixture.default_schema,
    )
    assert len(sources) == len(fixture.expected_sources)
    for actual, expected in zip(sources, fixture.expected_sources, strict=True):
        assert actual.identifier.qualified_name == expected.qualified_name
        if expected.alias is not None:
            assert actual.alias == expected.alias
        if expected.has_explicit_alias is not None:
            assert actual.has_explicit_alias is expected.has_explicit_alias
        if expected.scope_kind is not None:
            assert actual.scope_kind.value == expected.scope_kind
        if expected.is_schema_known is not None:
            assert actual.is_schema_known is expected.is_schema_known

    result = analyze_sql(
        fixture.sql,
        dialect=fixture.dialect,
        schema=fixture.schema,
        default_catalog=fixture.default_catalog,
        default_schema=fixture.default_schema,
    )
    assert tuple(cte.name for cte in result.ctes) == fixture.expected_ctes
    if fixture.expect_shadowing_cte is not None:
        assert any(
            cte.name == fixture.expect_shadowing_cte and cte.shadows_physical_source
            for cte in result.ctes
        )
        assert any(
            diag.code is DiagnosticCode.CTE_SHADOWING
            and diag.source == fixture.expect_shadowing_cte
            for diag in result.diagnostics
        )
    _assert_no_sqlglot_objects(result)


def test_postgres_escaped_double_quote_parse() -> None:
    ident = TableIdentifier.parse(PG_ESCAPED_QUOTE_IDENTIFIER, dialect='postgres')
    assert ident.schema == 'Odd"Schema'
    assert ident.name == 'Odd"Table'
    assert ident.quoted_schema is True
    assert ident.quoted_name is True


def test_unaliased_self_join_and_two_schemas_never_leak_optimize_error() -> None:
    self_join_result = analyze_sql(
        SQL_PG_SELF_JOIN_UNALIASED,
        dialect='postgres',
        schema=PG_ANALYTICS_SCHEMA,
    )
    assert self_join_result.statement_kind is StatementKind.SELECT
    _assert_no_sqlglot_objects(self_join_result)

    two_schema_result = analyze_sql(
        SQL_PG_TWO_SCHEMAS_UNALIASED,
        dialect='postgres',
        schema=PG_ANALYTICS_SCHEMA,
    )
    assert [src.identifier.qualified_name for src in two_schema_result.sources] == [
        'sales.orders',
        'archive.orders',
    ]
    _assert_no_sqlglot_objects(two_schema_result)


def test_dialect_alias_postgresql_is_normalized() -> None:
    result = analyze_sql('SELECT 1 AS one', dialect='postgresql')
    assert result.dialect == 'postgres'


# ---------------------------------------------------------------------------
# Lineage fixtures & computed/literal columns
# ---------------------------------------------------------------------------


@pytest.mark.parametrize('fixture', LINEAGE_FIXTURES, ids=lambda f: f.name)
def test_lineage_fixtures(fixture: LineageFixture) -> None:
    edges = extract_column_lineage(
        fixture.sql,
        dialect=fixture.dialect,
        schema=fixture.schema,
        default_catalog=fixture.default_catalog,
        default_schema=fixture.default_schema,
    )
    assert _edge_tuples(edges) == _expected_edge_tuples(fixture.expected_edges)

    result = analyze_sql(
        fixture.sql,
        dialect=fixture.dialect,
        schema=fixture.schema,
        default_catalog=fixture.default_catalog,
        default_schema=fixture.default_schema,
    )
    if fixture.expected_output_names:
        assert (
            tuple(col.name for col in result.output_columns)
            == fixture.expected_output_names
        )
    assert _edge_tuples(result.lineage_edges) == _expected_edge_tuples(
        fixture.expected_edges
    )
    _assert_no_sqlglot_objects(result)


def test_literal_constant_has_no_source_edges_and_is_computed() -> None:
    result = analyze_sql('SELECT 1 AS one FROM public.users', dialect='postgres')
    col = result.output_columns[0]
    assert col.name == 'one'
    assert col.is_computed is True
    assert col.source_columns == ()
    assert result.lineage_edges == ()


# ---------------------------------------------------------------------------
# Star qualification & ambiguity & strict flags
# ---------------------------------------------------------------------------


def test_star_full_schema_expands_cleanly() -> None:
    result = analyze_sql(
        SQL_PG_STAR_FULL, dialect='postgres', schema=PG_ANALYTICS_SCHEMA
    )
    assert result.has_unresolved_stars is False
    assert [col.name for col in result.output_columns] == ['id', 'email', 'country']


def test_qualified_star_full_schema_expands_cleanly() -> None:
    result = analyze_sql(
        SQL_PG_QUALIFIED_STAR, dialect='postgres', schema=PG_ANALYTICS_SCHEMA
    )
    assert result.has_unresolved_stars is False
    assert [col.name for col in result.output_columns] == ['id', 'email', 'country']


def test_star_partial_and_unknown_schema_emit_warning_and_no_fabricated_columns() -> (
    None
):
    for query in (
        SQL_PG_STAR_PARTIAL,
        SQL_PG_STAR_UNKNOWN,
        SQL_PG_QUALIFIED_STAR_UNKNOWN,
    ):
        result = analyze_sql(query, dialect='postgres', schema=PG_ANALYTICS_SCHEMA)
        assert result.has_unresolved_stars is True
        star_diags = [
            diag
            for diag in result.diagnostics
            if diag.code is DiagnosticCode.UNRESOLVED_STAR
        ]
        assert star_diags
        assert all(diag.severity is DiagnosticSeverity.WARNING for diag in star_diags)
        # Unknown stars must never fabricate source column lineage edges.
        assert result.lineage_edges == ()

        with pytest.raises(UnresolvedStarError) as exc_info:
            analyze_sql(
                query,
                dialect='postgres',
                schema=PG_ANALYTICS_SCHEMA,
                strict_stars=True,
            )
        _assert_no_sqlglot_objects(exc_info.value)


def test_count_star_does_not_trigger_unresolved_star() -> None:
    result = analyze_sql(SQL_PG_COUNT_STAR, dialect='postgres', schema={})
    assert result.has_unresolved_stars is False
    assert not any(
        diag.code is DiagnosticCode.UNRESOLVED_STAR for diag in result.diagnostics
    )


@pytest.mark.parametrize(
    ('query', 'schema'),
    [
        (SQL_PG_AMBIGUOUS_SHARED, PG_ANALYTICS_SCHEMA),
        (SQL_PG_AMBIGUOUS_SELF_JOIN, PG_ANALYTICS_SCHEMA),
        (SQL_PG_AMBIGUOUS_NO_SCHEMA, None),
    ],
)
def test_ambiguous_columns_report_error_severity_and_raise_when_strict(
    query: str,
    schema: SchemaCatalogInput | None,
) -> None:
    result = analyze_sql(query, dialect='postgres', schema=schema)
    assert result.has_ambiguous_columns is True
    ambiguous = [
        diag
        for diag in result.diagnostics
        if diag.code is DiagnosticCode.AMBIGUOUS_COLUMN
    ]
    assert ambiguous
    assert all(diag.severity is DiagnosticSeverity.ERROR for diag in ambiguous)

    with pytest.raises(AmbiguousColumnError) as exc_info:
        analyze_sql(query, dialect='postgres', schema=schema, strict_columns=True)
    _assert_no_sqlglot_objects(exc_info.value)


def test_unique_unqualified_column_not_flagged_ambiguous() -> None:
    result = analyze_sql(
        SQL_PG_UNIQUE_UNQUALIFIED,
        dialect='postgres',
        schema=PG_ANALYTICS_SCHEMA,
        strict_columns=True,
    )
    assert result.has_ambiguous_columns is False
    assert not result.diagnostics


def test_unresolved_column_error_severity_and_strict_mode() -> None:
    query = 'SELECT u.missing_col FROM public.users u'
    result = analyze_sql(query, dialect='postgres', schema=PG_ANALYTICS_SCHEMA)
    unresolved = [
        diag
        for diag in result.diagnostics
        if diag.code is DiagnosticCode.UNRESOLVED_COLUMN
    ]
    assert len(unresolved) == 1
    assert unresolved[0].severity is DiagnosticSeverity.ERROR

    with pytest.raises(UnresolvedColumnError) as exc_info:
        analyze_sql(
            query,
            dialect='postgres',
            schema=PG_ANALYTICS_SCHEMA,
            strict_columns=True,
        )
    _assert_no_sqlglot_objects(exc_info.value)


# ---------------------------------------------------------------------------
# Rewrite fixtures
# ---------------------------------------------------------------------------


@pytest.mark.parametrize('fixture', REWRITE_FIXTURES, ids=lambda f: f.name)
def test_rewrite_fixtures(fixture: RewriteFixture) -> None:
    result = rewrite_sql_tables(
        fixture.sql,
        fixture.replacements,
        dialect=fixture.dialect,
        default_catalog=fixture.default_catalog,
        default_schema=fixture.default_schema,
        preserve_implicit_alias=fixture.preserve_implicit_alias,
    )
    assert len(result.rewrites) == fixture.expected_rewrites
    if fixture.expected_implicit_aliases:
        assert (
            tuple(rw.implicit_alias_added for rw in result.rewrites)
            == fixture.expected_implicit_aliases
        )
    for expected in fixture.expected_substrings:
        assert expected in result.rewritten_sql
    for forbidden in fixture.forbidden_substrings:
        assert forbidden not in result.rewritten_sql
    if fixture.expected_preserved_ctes:
        assert result.preserved_ctes == fixture.expected_preserved_ctes
    if fixture.expected_parameter_raws:
        assert tuple(p.raw for p in result.preserved_parameters) == (
            fixture.expected_parameter_raws
        )
    _assert_no_sqlglot_objects(result)
    assert json.loads(json.dumps(result.to_dict()))['dialect'] == fixture.dialect


def test_parameter_styles_classified() -> None:
    pg = analyze_sql(
        'SELECT id FROM public.orders WHERE id = %(x)s AND s = %s AND a > $1',
        dialect='postgres',
    )
    assert {(p.raw, p.style) for p in pg.parameters} == {
        ('%(x)s', ParameterStyle.PYFORMAT),
        ('%s', ParameterStyle.POSITIONAL_PERCENT),
        ('$1', ParameterStyle.NUMERIC),
    }

    bq = analyze_sql(
        'SELECT id FROM `my-proj.analytics.orders` WHERE dt = @run_date AND id = ?',
        dialect='bigquery',
    )
    assert {(p.raw, p.style) for p in bq.parameters} == {
        ('@run_date', ParameterStyle.AT_NAMED),
        ('?', ParameterStyle.QMARK),
    }


# ---------------------------------------------------------------------------
# Rejected SQL fixtures
# ---------------------------------------------------------------------------


@pytest.mark.parametrize('fixture', REJECTED_SQL_FIXTURES, ids=lambda f: f.name)
def test_rejected_sql_fixtures(fixture: RejectedSQLFixture) -> None:
    error_cls = _ERROR_BY_NAME[fixture.expected_error_name]
    with pytest.raises(error_cls, match=fixture.match) as exc_info:
        analyze_sql(fixture.sql, dialect=fixture.dialect)
    _assert_no_sqlglot_objects(exc_info.value)


# ---------------------------------------------------------------------------
# Stage 1 & Stage 2 review blocker regressions
# ---------------------------------------------------------------------------


def test_regression_bigquery_case_sensitive_tables_case_insensitive_columns() -> None:
    catalog = NormalizedSchemaCatalog.from_input(BQ_CASE_SCHEMA, dialect='bigquery')
    upper = TableIdentifier.parse('ds.Orders', dialect='bigquery')
    lower = TableIdentifier.parse('ds.orders', dialect='bigquery')
    assert upper.normalized_key('bigquery') != lower.normalized_key('bigquery')
    assert catalog.has_column(upper, 'upperonly', dialect='bigquery') is True
    assert catalog.has_column(upper, 'loweronly', dialect='bigquery') is False
    assert catalog.has_column(lower, 'LOWERONLY', dialect='bigquery') is True


def test_regression_postgres_schema_spec_has_column_matches_mapping_dict() -> None:
    spec = SchemaSpec(
        columns=(
            ColumnSpec('user_id', 'INTEGER', CanonicalType.INT32),
            ColumnSpec('MixedCol', 'TEXT', CanonicalType.STRING),
        ),
        dialect='postgres',
    )
    catalog = NormalizedSchemaCatalog.from_input(
        {'public.events': spec},
        dialect='postgres',
    )
    table_id = TableIdentifier.parse('public.events', dialect='postgres')
    assert catalog.has_column(table_id, 'USER_ID', dialect='postgres', quoted=False)
    assert catalog.has_column(table_id, 'MixedCol', dialect='postgres', quoted=True)
    assert not catalog.has_column(table_id, 'mixedcol', dialect='postgres', quoted=True)
    assert not catalog.has_column(
        table_id, 'MixedCol', dialect='postgres', quoted=False
    )

    mapping = catalog.to_sqlglot_mapping_dict('postgres')
    assert mapping['public']['events'] == {
        'user_id': 'INTEGER',
        '"MixedCol"': 'TEXT',
    }


def test_regression_duplicate_catalog_entries_last_wins() -> None:
    catalog = NormalizedSchemaCatalog.from_input(
        {'public.t': {'a': 'int'}, 't': {'b': 'int'}},
        dialect='postgres',
        default_schema='public',
    )
    table_id = TableIdentifier.parse('public.t', dialect='postgres')
    assert catalog.has_column(table_id, 'a', dialect='postgres') is False
    assert catalog.has_column(table_id, 'b', dialect='postgres') is True


def test_regression_table_identifier_catalog_requires_schema() -> None:
    with pytest.raises(ValueError, match='catalog without schema'):
        TableIdentifier(name='t', catalog='p')

    unqualified = TableIdentifier(name='t')
    updated = unqualified.with_defaults(default_catalog='p')
    assert updated.schema is None
    assert updated.catalog is None


@pytest.mark.parametrize('bad_type', [int, None])
def test_regression_non_string_column_type_raises_type_error(bad_type: Any) -> None:
    with pytest.raises(TypeError):
        NormalizedSchemaCatalog.from_input(
            {'t': {'id': bad_type}},
            dialect='postgres',
        )


def test_regression_table_pair_sequence_and_bindings_never_call_resolve_dialect(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    def _forbid_resolve(self: Table) -> Any:
        raise AssertionError(
            'Table.resolve_dialect must never be called during analysis'
        )

    monkeypatch.setattr(Table, 'resolve_dialect', _forbid_resolve)

    users = Table(
        conn_id='postgres_conn', table_name='public.users', db_type='postgres'
    )
    orders = Table(
        conn_id='postgres_conn', table_name='public.orders', db_type='postgres'
    )
    result = analyze_sql(
        'SELECT u.id, o.amount FROM public.users u JOIN public.orders o ON u.id = o.user_id',
        dialect='postgres',
        schema=[
            (users, {'id': 'int'}),
            (orders, {'user_id': 'int', 'amount': 'numeric'}),
        ],
        table_bindings=[users, orders],
        strict_columns=True,
    )
    assert [src.binding_name for src in result.sources] == [
        'public.users',
        'public.orders',
    ]
    assert all(src.table is not None and src.is_schema_known for src in result.sources)
    _assert_no_sqlglot_objects(result)


def test_regression_postgres_quoted_mixed_case_output_column_lineage() -> None:
    result = analyze_sql(
        SQL_PG_QUOTED_MIXED,
        dialect='postgres',
        schema=PG_MIXED_SCHEMA,
    )
    mixed_col = next(col for col in result.output_columns if col.name == 'MixedId')
    assert mixed_col.lineage_complete is True
    assert any(
        edge.output_column == 'MixedId'
        and edge.source_column == 'MixedId'
        and edge.source.qualified_name == 'MixedSchema.MixedTable'
        for edge in result.lineage_edges
    )
    _assert_no_sqlglot_objects(result)


def test_regression_correlated_unqualified_outer_scope_passes_strict_columns() -> None:
    result = analyze_sql(
        SQL_PG_SCALAR_SUBQUERY_CORRELATED_UNQUALIFIED,
        dialect='postgres',
        schema=PG_ANALYTICS_SCHEMA,
        strict_columns=True,
    )
    assert not result.diagnostics
    _assert_no_sqlglot_objects(result)


def test_regression_non_correlated_cte_boundary_rejects_outer_column() -> None:
    query = """
    SELECT u.id
    FROM public.users u
    JOIN (
        WITH c AS (SELECT email FROM public.orders)
        SELECT email FROM c
    ) sub ON TRUE
    """.strip()
    with pytest.raises(UnresolvedColumnError) as exc_info:
        analyze_sql(
            query,
            dialect='postgres',
            schema=PG_ANALYTICS_SCHEMA,
            strict_columns=True,
        )
    assert exc_info.value.column == 'email'
    _assert_no_sqlglot_objects(exc_info.value)


@pytest.mark.parametrize(
    'query',
    [SQL_PG_RECURSIVE_EXPLICIT, SQL_PG_RECURSIVE_IMPLICIT],
    ids=['explicit_col_list', 'implicit_alias'],
)
def test_regression_recursive_cte_passes_strict_columns(query: str) -> None:
    result = analyze_sql(query, dialect='postgres', strict_columns=True)
    assert result.ctes[0].recursive is True
    assert [col.name for col in result.output_columns] == ['n']
    _assert_no_sqlglot_objects(result)


# ---------------------------------------------------------------------------
# Strict zero-leakage serialization & native DDL untouched
# ---------------------------------------------------------------------------


def test_zero_sqlglot_leakage_and_json_round_trip() -> None:
    result = analyze_sql(
        SQL_PG_MULTI_CTE,
        dialect='postgres',
        schema=PG_ANALYTICS_SCHEMA,
    )
    _assert_no_sqlglot_objects(result)
    serialized = json.dumps(result.to_dict())
    decoded = json.loads(serialized)
    assert decoded['dialect'] == 'postgres'
    assert decoded['sqlglot_version'] == result.sqlglot_version


def test_native_ddl_decorator_and_mode_unaffected() -> None:
    @sql.ddl(source_conn='postgres_conn')
    def create_events_table() -> str:
        return 'CREATE TABLE public.events (id INT PRIMARY KEY, payload TEXT)'

    dag_task = create_events_table()
    op = cast('Any', dag_task).operator
    assert isinstance(op, _SQLDDLDecoratedOperator)
    assert isinstance(op.mode, modes.ExecuteDDL)
    assert op.custom_operator_name == '@sql.ddl'
    assert callable(op.python_callable)
    assert 'CREATE TABLE' in op.python_callable()
