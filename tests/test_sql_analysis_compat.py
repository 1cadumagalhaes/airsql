"""SQLGlot version, API contract, golden lineage, and lazy-import tests."""

from __future__ import annotations

import inspect
import re
import subprocess
import sys

import pytest
import sqlglot
from sqlglot import exp
from sqlglot.errors import OptimizeError, ParseError, SqlglotError
from sqlglot.lineage import lineage
from sqlglot.optimizer.qualify import qualify
from sqlglot.optimizer.scope import Scope, ScopeType, build_scope
from sqlglot.schema import MappingSchema

from airsql.analysis import extract_column_lineage
from tests.fixtures.sql_analysis import LINEAGE_FIXTURES, LineageFixture

_MIN_SQLGLOT_VERSION = (30, 40, 0)


def _parse_version(raw: str) -> tuple[int, int, int]:
    parts = re.findall(r'\d+', raw)
    assert len(parts) >= 3, f'Unexpected sqlglot version string: {raw!r}'
    return (int(parts[0]), int(parts[1]), int(parts[2]))


def test_sqlglot_version_meets_minimum_pin() -> None:
    parsed = _parse_version(sqlglot.__version__)
    assert parsed >= _MIN_SQLGLOT_VERSION, (
        f'Expected sqlglot >= {_MIN_SQLGLOT_VERSION}, got {sqlglot.__version__!r}'
    )


def test_pinned_sqlglot_api_symbols_and_parameters() -> None:
    # Module/class symbols relied on by airsql.analysis._adapter
    assert callable(sqlglot.parse)
    assert callable(build_scope)
    assert callable(qualify)
    assert callable(lineage)
    assert inspect.isclass(Scope)
    assert hasattr(ScopeType, 'ROOT')
    assert hasattr(ScopeType, 'CTE')
    assert hasattr(ScopeType, 'SUBQUERY')
    assert hasattr(ScopeType, 'DERIVED_TABLE')
    assert hasattr(ScopeType, 'UDTF')
    assert hasattr(ScopeType, 'SET_OPERATION')
    assert inspect.isclass(MappingSchema)
    assert issubclass(ParseError, SqlglotError)
    assert issubclass(OptimizeError, SqlglotError)

    for expr_name in (
        'Alias',
        'CTE',
        'Column',
        'Command',
        'Identifier',
        'Parameter',
        'Paren',
        'Placeholder',
        'Select',
        'SetOperation',
        'Star',
        'Subquery',
        'Table',
        'TableAlias',
        'column',
        'to_identifier',
    ):
        assert hasattr(exp, expr_name), f'Missing sqlglot.exp.{expr_name}'

    parse_params = inspect.signature(sqlglot.parse).parameters
    assert 'read' in parse_params

    qualify_params = inspect.signature(qualify).parameters
    for name in (
        'dialect',
        'db',
        'catalog',
        'schema',
        'expand_stars',
        'validate_qualify_columns',
        'allow_partial_qualification',
    ):
        assert name in qualify_params, f'Missing qualify() param {name!r}'

    lineage_params = inspect.signature(lineage).parameters
    for name in ('schema', 'dialect', 'trim_selects', 'copy'):
        assert name in lineage_params, f'Missing lineage() param {name!r}'


@pytest.mark.parametrize('fixture', LINEAGE_FIXTURES, ids=lambda f: f.name)
def test_golden_lineage_compat_fixtures(fixture: LineageFixture) -> None:
    edges = extract_column_lineage(
        fixture.sql,
        dialect=fixture.dialect,
        schema=fixture.schema,
        default_catalog=fixture.default_catalog,
        default_schema=fixture.default_schema,
    )
    actual = sorted(
        (
            edge.output_column,
            edge.source.qualified_name,
            edge.source_column,
            edge.transformation,
            edge.via_ctes,
        )
        for edge in edges
    )
    expected = sorted(
        (
            edge.output_column,
            edge.source,
            edge.source_column,
            edge.transformation,
            edge.via_ctes,
        )
        for edge in fixture.expected_edges
    )
    assert actual == expected


@pytest.mark.parametrize('module_name', ['airsql', 'airsql.analysis'])
def test_import_does_not_eagerly_load_sqlglot(module_name: str) -> None:
    code = (
        f'import sys; import {module_name}; '
        "assert 'sqlglot' not in sys.modules, "
        f"'sqlglot was eagerly imported by {module_name}'"
    )
    proc = subprocess.run(  # noqa: S603
        [sys.executable, '-c', code],
        capture_output=True,
        text=True,
        check=False,
    )
    assert proc.returncode == 0, f'stdout={proc.stdout!r} stderr={proc.stderr!r}'
