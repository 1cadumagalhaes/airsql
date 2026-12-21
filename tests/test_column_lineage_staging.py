"""Unit and regression tests for staging-aware column lineage (#66)."""

from __future__ import annotations

import json
import socket
import subprocess
import sys
from typing import Any, Literal

import pytest
from airflow.sdk.bases.hook import BaseHook

import airsql.analysis._adapter as analysis_adapter
from airsql import modes
from airsql._extras import MissingExtraError
from airsql.analysis import (
    DiagnosticCode,
    MultiStatementSQLError,
    SQLParseError,
    StagingSourceMapping,
    TableIdentifier,
    UnsupportedDialectError,
    UnsupportedStatementError,
    is_transient_staging_table,
    trace_plan_column_lineage,
    trace_staged_column_lineage,
)
from airsql.planner.capabilities import (
    ConnectorCapabilities,
    EngineKind,
    StagingRoute,
    TransferRouteKind,
)
from airsql.planner.cross_engine import (
    CrossEnginePlanRequest,
    PlacementKind,
    plan_cross_engine_sql,
)
from airsql.planner.cross_engine_exec import (
    CrossEngineExecutionResult,
    StagedSourceSpec,
    build_attempt_staging_table,
)
from airsql.planner.policies import MovementMode, PlannerPolicy
from airsql.table import Table

PG = 'postgres'
BQ = 'bigquery'

PG_ORDERS = Table(conn_id='pg_src', table_name='public.orders', db_type=PG)
PG_USERS = Table(conn_id='pg_src', table_name='public.users', db_type=PG)
PG_RATES = Table(conn_id='pg_src', table_name='public.fx_rates', db_type=PG)
PG_DEST = Table(conn_id='pg_src', table_name='public.revenue', db_type=PG)

BQ_ORDERS = Table(
    conn_id='bq_main',
    table_name='analytics.orders',
    project='proj_prod',
    location='us-central1',
    db_type=BQ,
)
BQ_USERS = Table(
    conn_id='bq_main',
    table_name='analytics.users',
    project='proj_prod',
    location='us-central1',
    db_type=BQ,
)
BQ_DEST = Table(
    conn_id='bq_main',
    table_name='analytics.revenue',
    project='proj_prod',
    location='us-central1',
    db_type=BQ,
)

PG_CAPS = ConnectorCapabilities(conn_id='pg_src', engine=EngineKind.POSTGRES)
BQ_CAPS = ConnectorCapabilities(
    conn_id='bq_main', engine=EngineKind.BIGQUERY, region='us-central1'
)
BQ_STAGING_ROUTE = StagingRoute(
    bucket='airsql-staging-bucket',
    scheme='gs',
    region='us-central1',
    conn_id='bq_main',
)


@pytest.fixture(autouse=True)
def _strict_offline(monkeypatch: pytest.MonkeyPatch) -> None:
    """Forbid Airflow connection lookups and network sockets in all tests."""

    def _boom(*args: object, **kwargs: object) -> None:
        raise AssertionError(
            'staging column lineage tests must stay offline '
            f'(args={args!r}, kwargs={kwargs!r})'
        )

    monkeypatch.setattr(BaseHook, 'get_connection', classmethod(_boom))
    monkeypatch.setattr(socket, 'create_connection', _boom)


def _edges_for(result: Any, output_column: str) -> list[Any]:
    return [edge for edge in result.edges if edge.output_column == output_column]


def _col_by_name(result: Any, name: str) -> Any:
    return next(col for col in result.output_columns if col.name == name)


def _has_partial_warning(result: Any) -> bool:
    return any(
        diag.code is DiagnosticCode.PARTIAL_LINEAGE for diag in result.diagnostics
    )


def _make_summary() -> modes.OperationSummary:
    return modes.OperationSummary(
        operation_type='cross_engine_materialize',
        rows_extracted=10,
        rows_loaded=10,
        duration_seconds=0.5,
    )


def _build_mixed_bq_plan() -> Any:
    return plan_cross_engine_sql(
        CrossEnginePlanRequest(
            sql=(
                'SELECT o.id AS order_id, u.email, o.amount '
                'FROM pg_orders o '
                'JOIN bq_users u ON o.user_id = u.id'
            ),
            sources={'pg_orders': PG_ORDERS, 'bq_users': BQ_USERS},
            execution_engine=BQ_CAPS,
            destination=BQ_DEST,
            authored_dialect=BQ,
            execution_dialect=BQ,
            endpoint_capabilities={'pg_src': PG_CAPS, 'bq_main': BQ_CAPS},
            staging_routes=(BQ_STAGING_ROUTE,),
            planner_policy=PlannerPolicy(movement=MovementMode.ALLOW),
        )
    )


# ---------------------------------------------------------------------------
# 1. Joins & Bound Aliases (postgres & bigquery)
# ---------------------------------------------------------------------------


def test_postgres_inner_left_and_three_way_joins() -> None:
    sql = (
        'SELECT o.id AS order_id, u.email, fx.rate '
        'FROM public.orders o '
        'INNER JOIN public.users u ON o.user_id = u.id '
        'LEFT JOIN public.fx_rates fx ON o.currency = fx.currency'
    )
    result = trace_staged_column_lineage(sql, dialect=PG)

    assert result.lineage_level == 'column'
    assert result.lineage_status == 'complete'
    assert result.plan_mode == 'native'
    assert {
        (e.output_column, e.source.qualified_name, e.source_column)
        for e in result.edges
    } == {
        ('order_id', 'public.orders', 'id'),
        ('email', 'public.users', 'email'),
        ('rate', 'public.fx_rates', 'rate'),
    }
    assert {src.identifier.qualified_name for src in result.logical_sources} == {
        'public.orders',
        'public.users',
        'public.fx_rates',
    }


def test_postgres_self_join_preserves_aliases_and_deduplicates_sources() -> None:
    sql = (
        'SELECT child.id AS child_id, parent.id AS parent_id '
        'FROM public.orders child '
        'LEFT JOIN public.orders parent ON child.parent_id = parent.id'
    )
    result = trace_staged_column_lineage(sql, dialect=PG)

    assert result.lineage_level == 'column'
    assert len(result.logical_sources) == 1
    assert result.logical_sources[0].identifier.qualified_name == 'public.orders'
    child_edge = _edges_for(result, 'child_id')[0]
    parent_edge = _edges_for(result, 'parent_id')[0]
    assert child_edge.source_alias == 'child'
    assert parent_edge.source_alias == 'parent'
    assert child_edge.source.qualified_name == 'public.orders'
    assert parent_edge.source.qualified_name == 'public.orders'


def test_bound_logical_aliases_rewrite_to_canonical_tables_and_uris() -> None:
    sql = (
        'SELECT o.id AS order_id, u.email '
        'FROM pg_orders o '
        'JOIN bq_users u ON o.user_id = u.id'
    )
    result = trace_staged_column_lineage(
        sql,
        dialect=BQ,
        table_bindings={'pg_orders': PG_ORDERS, 'bq_users': BQ_USERS},
    )

    assert result.lineage_level == 'column'
    order_edge = _edges_for(result, 'order_id')[0]
    email_edge = _edges_for(result, 'email')[0]

    assert order_edge.source.qualified_name == 'public.orders'
    assert order_edge.source_uri == 'airsql://database/pg_src/public.orders'
    assert order_edge.source_conn_id == 'pg_src'
    assert order_edge.binding_name == 'pg_orders'

    assert email_edge.source.qualified_name == 'proj_prod.analytics.users'
    assert (
        email_edge.source_uri == 'airsql://database/bq_main/proj_prod.analytics.users'
    )
    assert email_edge.source_conn_id == 'bq_main'
    assert email_edge.binding_name == 'bq_users'


def test_bigquery_case_insensitive_matching_and_unambiguous_suffix_lookup() -> None:
    staging_tbl = Table(
        conn_id='bq_main',
        table_name='analytics._airsql_xjoin_orders_1',
        project='proj_prod',
        db_type=BQ,
    )
    mapping = StagingSourceMapping(
        staging_table=staging_tbl,
        source_table=PG_ORDERS,
        binding_name='pg_orders',
        source_dialect=PG,
        projected_columns=('OrderId', 'AMOUNT'),
    )
    sql_two_part = (
        'SELECT s.orderid AS id_out, s.amount AS amt_out '
        'FROM analytics._airsql_xjoin_orders_1 s'
    )
    res_two = trace_staged_column_lineage(
        sql_two_part,
        dialect=BQ,
        staging_mappings=[mapping],
    )
    assert res_two.lineage_level == 'column'
    assert res_two.lineage_status == 'complete'
    assert _edges_for(res_two, 'id_out')[0].source.qualified_name == 'public.orders'
    assert _edges_for(res_two, 'amt_out')[0].source_column == 'amount'

    sql_one_part = 'SELECT s.ORDERID AS id_out FROM _airsql_xjoin_orders_1 s'
    res_one = trace_staged_column_lineage(
        sql_one_part,
        dialect=BQ,
        staging_mappings=[mapping],
    )
    assert res_one.lineage_level == 'column'
    assert _edges_for(res_one, 'id_out')[0].source.qualified_name == 'public.orders'

    sql_three_part = (
        'SELECT s.orderid AS id_out FROM proj_prod.analytics._airsql_xjoin_orders_1 s'
    )
    res_three = trace_staged_column_lineage(
        sql_three_part,
        dialect=BQ,
        staging_mappings=[mapping],
    )
    assert res_three.lineage_level == 'column'
    assert _edges_for(res_three, 'id_out')[0].staged is True


def test_bigquery_ambiguous_staging_suffix_refuses_guess() -> None:
    stg_a = Table(
        conn_id='bq_a',
        table_name='analytics._airsql_xjoin_shared',
        project='proj_a',
        db_type=BQ,
    )
    stg_b = Table(
        conn_id='bq_b',
        table_name='analytics._airsql_xjoin_shared',
        project='proj_b',
        db_type=BQ,
    )
    src_a = Table(conn_id='pg_a', table_name='public.orders_a', db_type=PG)
    src_b = Table(conn_id='pg_b', table_name='public.orders_b', db_type=PG)
    mappings = [
        StagingSourceMapping(
            staging_table=stg_a, source_table=src_a, source_dialect=PG
        ),
        StagingSourceMapping(
            staging_table=stg_b, source_table=src_b, source_dialect=PG
        ),
    ]
    result = trace_staged_column_lineage(
        'SELECT s.id FROM analytics._airsql_xjoin_shared s',
        dialect=BQ,
        staging_mappings=mappings,
    )

    assert result.edges == ()
    assert result.lineage_level == 'dataset_only'
    assert result.lineage_status == 'unknown'
    assert _has_partial_warning(result)
    assert any(
        not step.resolved and step.mode == 'unmapped_transient'
        for step in result.staging_steps
    )
    assert all(
        not is_transient_staging_table(src.identifier) for src in result.logical_sources
    )


# ---------------------------------------------------------------------------
# 2. CTEs
# ---------------------------------------------------------------------------


def test_single_and_chained_ctes() -> None:
    single_sql = (
        'WITH paid_orders AS ('
        "  SELECT id, amount FROM public.orders WHERE status = 'paid'"
        ') '
        'SELECT id, amount FROM paid_orders'
    )
    single_res = trace_staged_column_lineage(single_sql, dialect=PG)
    assert single_res.lineage_level == 'column'
    assert _edges_for(single_res, 'id')[0].via_ctes == ('paid_orders',)

    chained_sql = (
        'WITH base AS (SELECT id, user_id, amount FROM public.orders), '
        'filtered AS (SELECT id, user_id, amount FROM base WHERE amount > 0), '
        'enriched AS ('
        '  SELECT f.id, u.email, f.amount '
        '  FROM filtered f JOIN public.users u ON f.user_id = u.id'
        ') '
        'SELECT id, email, amount FROM enriched'
    )
    chained_res = trace_staged_column_lineage(chained_sql, dialect=PG)
    assert chained_res.lineage_level == 'column'
    id_edge = _edges_for(chained_res, 'id')[0]
    assert set(id_edge.via_ctes) >= {'base', 'filtered', 'enriched'}
    email_edge = _edges_for(chained_res, 'email')[0]
    assert 'enriched' in email_edge.via_ctes
    assert email_edge.source.qualified_name == 'public.users'


def test_cte_inside_extract_sql_merges_with_outer_cte() -> None:
    mapping = StagingSourceMapping(
        staging_table='public._airsql_xjoin_orders_cte',
        source_table=PG_ORDERS,
        source_dialect=PG,
        extract_sql=(
            'WITH inner_cte AS (SELECT id, amount FROM public.orders) '
            'SELECT id, amount FROM inner_cte'
        ),
    )
    outer_sql = (
        'WITH outer_cte AS ('
        '  SELECT id, amount FROM public._airsql_xjoin_orders_cte'
        ') '
        'SELECT id, amount FROM outer_cte'
    )
    result = trace_staged_column_lineage(
        outer_sql,
        dialect=PG,
        staging_mappings=[mapping],
    )
    assert result.lineage_level == 'column'
    id_edge = _edges_for(result, 'id')[0]
    assert 'outer_cte' in id_edge.via_ctes
    assert 'inner_cte' in id_edge.via_ctes
    assert id_edge.source.qualified_name == 'public.orders'
    assert id_edge.staged is True


def test_cte_shadowing_physical_table_name() -> None:
    sql = (
        'WITH orders AS (SELECT id, amount FROM public.orders_archive) '
        'SELECT o.id, o.amount FROM orders o'
    )
    result = trace_staged_column_lineage(sql, dialect=PG)
    assert result.lineage_level == 'column'
    id_edge = _edges_for(result, 'id')[0]
    assert id_edge.source.qualified_name == 'public.orders_archive'
    assert any(cte.name == 'orders' for cte in result.ctes)


# ---------------------------------------------------------------------------
# 3. Computed Columns & Set Operations
# ---------------------------------------------------------------------------


def test_computed_expressions_functions_multi_source_and_aggregations() -> None:
    mapping = StagingSourceMapping(
        staging_table='analytics._airsql_xjoin_orders_comp',
        source_table=PG_ORDERS,
        binding_name='pg_orders',
        source_dialect=PG,
        projected_columns=('id', 'user_id', 'amount', 'currency'),
    )
    sql = (
        'SELECT '
        '  o.id, '
        '  LOWER(u.email) AS email_lower, '
        '  o.amount * COALESCE(u.discount_rate, 1.0) AS net_amount, '
        '  CASE WHEN o.amount > 100 THEN u.tier ELSE o.currency END AS label, '
        '  SUM(o.amount) AS total_amount '
        'FROM analytics._airsql_xjoin_orders_comp o '
        'JOIN proj_prod.analytics.users u ON o.user_id = u.id '
        'GROUP BY o.id, u.email, u.discount_rate, o.amount, u.tier, o.currency'
    )
    result = trace_staged_column_lineage(
        sql,
        dialect=BQ,
        staging_mappings=[mapping],
    )
    assert result.lineage_level == 'column'
    assert _edges_for(result, 'email_lower')[0].transformation == 'computed'
    assert _col_by_name(result, 'email_lower').is_computed is True

    net_edges = _edges_for(result, 'net_amount')
    assert {e.source.qualified_name for e in net_edges} == {
        'public.orders',
        'proj_prod.analytics.users',
    }
    assert all(e.transformation == 'computed' for e in net_edges)
    assert any(e.staged for e in net_edges)
    assert any(not e.staged for e in net_edges)

    label_edges = _edges_for(result, 'label')
    assert {e.source.qualified_name for e in label_edges} == {
        'public.orders',
        'proj_prod.analytics.users',
    }
    assert all(e.transformation == 'computed' for e in label_edges)

    sum_edge = _edges_for(result, 'total_amount')[0]
    assert sum_edge.transformation == 'computed'
    assert sum_edge.source_column == 'amount'


def test_union_all_traces_both_branches() -> None:
    sql = (
        'SELECT o.id AS entity_id FROM public.orders o '
        'UNION ALL '
        'SELECT u.id AS entity_id FROM public.users u'
    )
    result = trace_staged_column_lineage(sql, dialect=PG)
    assert result.lineage_level == 'column'
    entity_edges = _edges_for(result, 'entity_id')
    assert {(e.source.qualified_name, e.source_column) for e in entity_edges} == {
        ('public.orders', 'id'),
        ('public.users', 'id'),
    }


def test_extract_and_outer_transformation_composition() -> None:
    mapping = StagingSourceMapping(
        staging_table='public._airsql_xjoin_orders_tx',
        source_table=PG_ORDERS,
        source_dialect=PG,
        extract_sql=(
            'SELECT '
            '  id, '
            '  amount, '
            '  amount_cents / 100.0 AS amount_usd '
            'FROM public.orders'
        ),
    )
    sql = (
        'SELECT '
        '  id AS direct_id, '
        '  amount_usd AS extracted_computed, '
        '  amount * 2 AS outer_computed '
        'FROM public._airsql_xjoin_orders_tx'
    )
    result = trace_staged_column_lineage(sql, dialect=PG, staging_mappings=[mapping])

    assert _edges_for(result, 'direct_id')[0].transformation == 'direct'
    assert _col_by_name(result, 'direct_id').is_computed is False

    extracted_comp_edge = _edges_for(result, 'extracted_computed')[0]
    assert extracted_comp_edge.transformation == 'computed'
    assert extracted_comp_edge.source_column == 'amount_cents'
    assert _col_by_name(result, 'extracted_computed').is_computed is True

    outer_comp_edge = _edges_for(result, 'outer_computed')[0]
    assert outer_comp_edge.transformation == 'computed'
    assert outer_comp_edge.source_column == 'amount'
    assert _col_by_name(result, 'outer_computed').is_computed is True


def test_constant_and_literal_projections_emit_no_fabricated_edges() -> None:
    sql = "SELECT 1 AS flag, 'abc' AS tag, o.id FROM public.orders o"
    result = trace_staged_column_lineage(sql, dialect=PG)

    assert result.lineage_level == 'column'
    assert result.lineage_status == 'complete'
    assert _edges_for(result, 'flag') == []
    assert _edges_for(result, 'tag') == []
    assert _col_by_name(result, 'flag').lineage_complete is True
    assert _col_by_name(result, 'tag').lineage_complete is True
    assert _edges_for(result, 'id')[0].source.qualified_name == 'public.orders'


# ---------------------------------------------------------------------------
# 4. Transient Staging Tables, Multi-Hop, Passthrough & Non-Fabrication
# ---------------------------------------------------------------------------


def test_is_transient_staging_table_variants() -> None:
    assert is_transient_staging_table('public._airsql_xjoin_orders_abc') is True
    assert is_transient_staging_table('ds._airsql_xstg_raw_1') is True
    assert is_transient_staging_table('public.orders') is False
    assert (
        is_transient_staging_table(
            TableIdentifier.parse('public._airsql_xjoin_t1', dialect=PG)
        )
        is True
    )
    assert (
        is_transient_staging_table(
            TableIdentifier.parse('public._airsql_xstg_t1', dialect=PG)
        )
        is True
    )
    assert (
        is_transient_staging_table(TableIdentifier.parse('public.orders', dialect=PG))
        is False
    )
    assert (
        is_transient_staging_table(
            Table(conn_id='pg', table_name='public._airsql_xjoin_t1', db_type=PG)
        )
        is True
    )
    assert (
        is_transient_staging_table(
            Table(conn_id='pg', table_name='public._airsql_xstg_t1', db_type=PG)
        )
        is True
    )
    assert is_transient_staging_table(PG_ORDERS) is False


def test_from_staged_spec_with_build_attempt_staging_table() -> None:
    staging_tbl = build_attempt_staging_table(
        'pg_orders',
        execution_conn_id='bq_main',
        execution_engine=EngineKind.BIGQUERY,
        destination=BQ_DEST,
        sources=[PG_ORDERS, BQ_USERS],
        plan_digest='digest-abc',
        nonce='aabbccdd',
    )
    assert is_transient_staging_table(staging_tbl) is True
    spec = StagedSourceSpec(
        binding_name='pg_orders',
        source_table=PG_ORDERS,
        staging_table=staging_tbl,
        source_dialect=PG,
        execution_dialect=BQ,
        extract_sql='SELECT id, amount FROM public.orders',
        projected_columns=('id', 'amount'),
        selected_route=TransferRouteKind.STAGED_OBJECT_STORAGE,
    )
    mapping = StagingSourceMapping.from_staged_spec(spec)
    fq_stage = f'{staging_tbl.project}.{staging_tbl.table_name}'
    result = trace_staged_column_lineage(
        f'SELECT s.id, s.amount FROM {fq_stage} s',  # noqa: S608
        dialect=BQ,
        staging_mappings=[mapping],
    )
    assert result.lineage_level == 'column'
    id_edge = _edges_for(result, 'id')[0]
    assert id_edge.source.qualified_name == 'public.orders'
    assert id_edge.source_uri == 'airsql://database/pg_src/public.orders'
    assert id_edge.via_staging_tables == (fq_stage,)
    assert id_edge.staged is True


def test_xstg_cross_connection_staging_mapping() -> None:
    mapping = StagingSourceMapping(
        staging_table='analytics._airsql_xstg_orders_99',
        source_table=PG_ORDERS,
        binding_name='orders',
        source_dialect=PG,
        projected_columns=('id', 'status'),
    )
    result = trace_staged_column_lineage(
        'SELECT x.id, x.status FROM analytics._airsql_xstg_orders_99 x',
        dialect=BQ,
        staging_mappings=[mapping],
    )
    assert result.lineage_level == 'column'
    edge = _edges_for(result, 'id')[0]
    assert edge.source.qualified_name == 'public.orders'
    assert edge.source_conn_id == 'pg_src'
    assert edge.staged is True
    assert edge.via_staging_tables == ('analytics._airsql_xstg_orders_99',)


def test_multi_hop_staging_preserves_hop_order() -> None:
    hop1 = StagingSourceMapping(
        staging_table='public._airsql_xstg_raw_1',
        source_table=PG_ORDERS,
        source_dialect=PG,
        projected_columns=('id', 'amount'),
    )
    hop2 = StagingSourceMapping(
        staging_table='public._airsql_xjoin_orders_2',
        source_table='public._airsql_xstg_raw_1',
        source_dialect=PG,
        projected_columns=('id', 'amount'),
    )
    result = trace_staged_column_lineage(
        'SELECT j.id, j.amount FROM public._airsql_xjoin_orders_2 j',
        dialect=PG,
        staging_mappings=[hop1, hop2],
    )
    assert result.lineage_level == 'column'
    assert result.lineage_status == 'complete'
    id_edge = _edges_for(result, 'id')[0]
    assert id_edge.source.qualified_name == 'public.orders'
    assert id_edge.via_staging_tables == (
        'public._airsql_xjoin_orders_2',
        'public._airsql_xstg_raw_1',
    )
    assert id_edge.staged is True
    assert all(
        not is_transient_staging_table(src.identifier) for src in result.logical_sources
    )


@pytest.mark.parametrize(
    ('mode', 'expected_staged', 'expected_via', 'expected_plan_mode'),
    [
        ('staged', True, ('ext.orders_ref',), 'staged'),
        ('federated', False, (), 'native'),
        ('native', False, (), 'native'),
    ],
)
def test_staging_source_mapping_mode_semantics(
    mode: Literal['staged', 'federated', 'native'],
    expected_staged: bool,
    expected_via: tuple[str, ...],
    expected_plan_mode: str,
) -> None:
    mapping = StagingSourceMapping(
        staging_table='ext.orders_ref',
        source_table=PG_ORDERS,
        source_dialect=PG,
        projected_columns=('id', 'amount'),
        mode=mode,
    )
    result = trace_staged_column_lineage(
        'SELECT r.id, r.amount FROM ext.orders_ref r',
        dialect=PG,
        staging_mappings=[mapping],
    )

    assert result.lineage_level == 'column'
    assert result.lineage_status == 'complete'
    assert result.plan_mode == expected_plan_mode
    edge = _edges_for(result, 'id')[0]
    assert edge.source.qualified_name == 'public.orders'
    assert edge.staged is expected_staged
    assert edge.via_staging_tables == expected_via
    assert result.logical_sources[0].staged is expected_staged
    assert result.logical_sources[0].via_staging_tables == expected_via
    assert result.staging_steps[0].mode == mode


def test_combined_join_staged_and_federated_mappings() -> None:
    staged_mapping = StagingSourceMapping(
        staging_table='ext._airsql_xjoin_orders_1',
        source_table=PG_ORDERS,
        source_dialect=PG,
        projected_columns=('id', 'user_id'),
        mode='staged',
    )
    federated_mapping = StagingSourceMapping(
        staging_table='ext.users_ref',
        source_table=PG_USERS,
        source_dialect=PG,
        projected_columns=('id', 'email'),
        mode='federated',
    )
    sql = (
        'SELECT o.id AS order_id, u.email '
        'FROM ext._airsql_xjoin_orders_1 o '
        'JOIN ext.users_ref u ON o.user_id = u.id'
    )
    result = trace_staged_column_lineage(
        sql,
        dialect=PG,
        staging_mappings=[staged_mapping, federated_mapping],
    )

    assert result.lineage_level == 'column'
    assert result.plan_mode == 'mixed'
    order_edge = _edges_for(result, 'order_id')[0]
    email_edge = _edges_for(result, 'email')[0]
    assert order_edge.source.qualified_name == 'public.orders'
    assert order_edge.staged is True
    assert order_edge.via_staging_tables == ('ext._airsql_xjoin_orders_1',)
    assert email_edge.source.qualified_name == 'public.users'
    assert email_edge.staged is False
    assert email_edge.via_staging_tables == ()


def test_multi_hop_outer_staged_inner_native_records_only_staged_hop() -> None:
    inner_native = StagingSourceMapping(
        staging_table='ext.orders_view',
        source_table=PG_ORDERS,
        source_dialect=PG,
        projected_columns=('id', 'amount'),
        mode='native',
    )
    outer_staged = StagingSourceMapping(
        staging_table='public._airsql_xjoin_orders_1',
        source_table='ext.orders_view',
        source_dialect=PG,
        projected_columns=('id', 'amount'),
        mode='staged',
    )
    result = trace_staged_column_lineage(
        'SELECT j.id, j.amount FROM public._airsql_xjoin_orders_1 j',
        dialect=PG,
        staging_mappings=[inner_native, outer_staged],
    )

    assert result.lineage_level == 'column'
    assert result.lineage_status == 'complete'
    id_edge = _edges_for(result, 'id')[0]
    assert id_edge.source.qualified_name == 'public.orders'
    assert id_edge.staged is True
    assert id_edge.via_staging_tables == ('public._airsql_xjoin_orders_1',)
    assert _col_by_name(result, 'id').via_staging_tables == (
        'public._airsql_xjoin_orders_1',
    )


def test_cyclic_staging_mapping_terminates_without_fabricating_edge() -> None:
    cyc_a = StagingSourceMapping(
        staging_table='public._airsql_xstg_a',
        source_table='public._airsql_xstg_b',
        source_dialect=PG,
    )
    cyc_b = StagingSourceMapping(
        staging_table='public._airsql_xstg_b',
        source_table='public._airsql_xstg_a',
        source_dialect=PG,
    )
    result = trace_staged_column_lineage(
        'SELECT a.id FROM public._airsql_xstg_a a',
        dialect=PG,
        staging_mappings=[cyc_a, cyc_b],
    )
    assert result.edges == ()
    assert _col_by_name(result, 'id').lineage_complete is False
    assert _has_partial_warning(result)


@pytest.mark.parametrize(
    'extract_sql',
    [
        "SELECT * FROM public.orders WHERE status = 'paid'",
        'SELECT * FROM (SELECT * FROM public.orders) AS _airsql_lim LIMIT 101',
    ],
)
def test_passthrough_select_star_resolves_explicit_outer_columns(
    extract_sql: str,
) -> None:
    mapping = StagingSourceMapping(
        staging_table='public._airsql_xstg_pass',
        source_table=PG_ORDERS,
        source_dialect=PG,
        extract_sql=extract_sql,
    )
    result = trace_staged_column_lineage(
        'SELECT p.id, p.amount FROM public._airsql_xstg_pass p',
        dialect=PG,
        staging_mappings=[mapping],
    )
    assert result.lineage_level == 'column'
    assert result.lineage_status == 'complete'
    assert {
        (e.output_column, e.source.qualified_name, e.source_column)
        for e in result.edges
    } == {
        ('id', 'public.orders', 'id'),
        ('amount', 'public.orders', 'amount'),
    }


def test_non_passthrough_join_star_does_not_fabricate_edges() -> None:
    mapping = StagingSourceMapping(
        staging_table='public._airsql_xstg_joined',
        source_table=PG_ORDERS,
        source_dialect=PG,
        extract_sql=(
            'SELECT * FROM public.orders o JOIN public.users u ON o.user_id = u.id'
        ),
    )
    result = trace_staged_column_lineage(
        'SELECT j.id FROM public._airsql_xstg_joined j',
        dialect=PG,
        staging_mappings=[mapping],
    )
    assert result.edges == ()
    assert _col_by_name(result, 'id').lineage_complete is False
    assert _has_partial_warning(result)
    assert {src.identifier.qualified_name for src in result.logical_sources} == {
        'public.orders'
    }


def test_projected_columns_column_mapping_and_synthetic_row_column() -> None:
    proj_mapping = StagingSourceMapping(
        staging_table='public._airsql_xstg_proj',
        source_table=PG_ORDERS,
        source_dialect=PG,
        projected_columns=('id', 'amount'),
    )
    proj_ok = trace_staged_column_lineage(
        'SELECT p.id FROM public._airsql_xstg_proj p',
        dialect=PG,
        staging_mappings=[proj_mapping],
    )
    assert _edges_for(proj_ok, 'id')[0].source_column == 'id'
    assert _col_by_name(proj_ok, 'id').lineage_complete is True

    proj_missing = trace_staged_column_lineage(
        'SELECT p.missing_col, p.__airsql_row FROM public._airsql_xstg_proj p',
        dialect=PG,
        staging_mappings=[proj_mapping],
    )
    assert _edges_for(proj_missing, 'missing_col') == []
    assert _col_by_name(proj_missing, 'missing_col').lineage_complete is False
    assert _edges_for(proj_missing, '__airsql_row') == []

    cmap_mapping = StagingSourceMapping(
        staging_table='public._airsql_xstg_cmap',
        source_table=PG_ORDERS,
        source_dialect=PG,
        column_mapping={'order_total': 'amount_cents'},
    )
    cmap_ok = trace_staged_column_lineage(
        'SELECT c.order_total FROM public._airsql_xstg_cmap c',
        dialect=PG,
        staging_mappings=[cmap_mapping],
    )
    assert _edges_for(cmap_ok, 'order_total')[0].source_column == 'amount_cents'
    assert _col_by_name(cmap_ok, 'order_total').lineage_complete is True

    cmap_missing = trace_staged_column_lineage(
        'SELECT c.unmapped_col FROM public._airsql_xstg_cmap c',
        dialect=PG,
        staging_mappings=[cmap_mapping],
    )
    assert _edges_for(cmap_missing, 'unmapped_col') == []
    assert _col_by_name(cmap_missing, 'unmapped_col').lineage_complete is False

    synth_mapping = StagingSourceMapping(
        staging_table='public._airsql_xstg_synth',
        source_table=PG_ORDERS,
        source_dialect=PG,
        extract_sql='SELECT id, 1 AS __airsql_row FROM public.orders',
    )
    synth_res = trace_staged_column_lineage(
        'SELECT s.id, s.__airsql_row FROM public._airsql_xstg_synth s',
        dialect=PG,
        staging_mappings=[synth_mapping],
    )
    assert _edges_for(synth_res, 'id')[0].source_column == 'id'
    assert _edges_for(synth_res, '__airsql_row') == []


# ---------------------------------------------------------------------------
# 5. Staged vs Native Cross-Engine Plans (trace_plan_column_lineage)
# ---------------------------------------------------------------------------


def test_trace_plan_column_lineage_native_same_engine() -> None:
    plan = plan_cross_engine_sql(
        CrossEnginePlanRequest(
            sql='SELECT o.id, u.email FROM orders o JOIN users u ON o.user_id = u.id',
            sources={'orders': PG_ORDERS, 'users': PG_USERS},
            execution_engine=PG_CAPS,
            destination=PG_DEST,
            authored_dialect=PG,
            execution_dialect=PG,
            endpoint_capabilities={'pg_src': PG_CAPS},
        )
    )
    result = trace_plan_column_lineage(
        plan, sources={'orders': PG_ORDERS, 'users': PG_USERS}
    )
    assert result.plan_mode == 'native'
    assert result.lineage_level == 'column'
    assert all(not edge.staged for edge in result.edges)
    assert all(not src.staged for src in result.logical_sources)


def test_trace_plan_column_lineage_mixed_plan_deduplicates_bq_source() -> None:
    plan = _build_mixed_bq_plan()
    placements = {sb.binding_name: sb.placement for sb in plan.source_bindings}
    assert placements['pg_orders'] is PlacementKind.STAGED_MOVE
    assert placements['bq_users'] is PlacementKind.IN_PLACE

    result = trace_plan_column_lineage(
        plan,
        sources={'pg_orders': PG_ORDERS, 'bq_users': BQ_USERS},
    )
    assert result.plan_mode == 'mixed'
    by_binding = {src.binding_name: src for src in result.logical_sources}
    assert set(by_binding) == {'pg_orders', 'bq_users'}
    assert by_binding['pg_orders'].staged is True
    assert by_binding['bq_users'].staged is False
    # No duplicate project-less BigQuery entry.
    bq_entries = [
        src for src in result.logical_sources if src.binding_name == 'bq_users'
    ]
    assert len(bq_entries) == 1
    assert bq_entries[0].identifier.qualified_name == 'proj_prod.analytics.users'


def test_trace_plan_column_lineage_execution_result_resolves_staging() -> None:
    plan = _build_mixed_bq_plan()
    staging_tbl = build_attempt_staging_table(
        'pg_orders',
        execution_conn_id='bq_main',
        execution_engine=EngineKind.BIGQUERY,
        destination=BQ_DEST,
        sources=[PG_ORDERS, BQ_USERS],
        plan_digest=plan.fingerprint.digest,
        nonce='11223344',
    )
    fq_stage = f'{staging_tbl.project}.{staging_tbl.table_name}'
    spec = StagedSourceSpec(
        binding_name='pg_orders',
        source_table=PG_ORDERS,
        staging_table=staging_tbl,
        source_dialect=PG,
        execution_dialect=BQ,
        extract_sql='SELECT id, user_id, amount FROM public.orders',
        projected_columns=('id', 'user_id', 'amount'),
        selected_route=TransferRouteKind.STAGED_OBJECT_STORAGE,
    )
    exec_result = CrossEngineExecutionResult(
        plan=plan,
        execution_sql=(
            'SELECT o.id AS order_id, u.email, o.amount '  # noqa: S608
            f'FROM {fq_stage} o '
            'JOIN proj_prod.analytics.users u ON o.user_id = u.id'
        ),
        staged_sources=(spec,),
        native_sources=('bq_users',),
        summary=_make_summary(),
        destination_table=f'{BQ_DEST.project}.{BQ_DEST.table_name}',
        original_source_uris=(PG_ORDERS.get_asset_uri(), BQ_USERS.get_asset_uri()),
        destination_uri=BQ_DEST.get_asset_uri(),
    )
    result = trace_plan_column_lineage(exec_result)

    assert result.plan_mode == 'mixed'
    assert result.lineage_level == 'column'
    order_edge = _edges_for(result, 'order_id')[0]
    assert order_edge.source.qualified_name == 'public.orders'
    assert order_edge.source_uri == PG_ORDERS.get_asset_uri()
    assert order_edge.via_staging_tables == (fq_stage,)
    assert order_edge.staged is True
    email_edge = _edges_for(result, 'email')[0]
    assert email_edge.source.qualified_name == 'proj_prod.analytics.users'
    assert email_edge.staged is False
    assert all(
        not is_transient_staging_table(src.identifier) for src in result.logical_sources
    )


# ---------------------------------------------------------------------------
# 6. Uncertain / Fallback Dataset-Level Retention
# ---------------------------------------------------------------------------


def test_unmapped_transient_omits_edges_and_retains_peer() -> None:
    sql = (
        'SELECT s.id, u.email '
        'FROM public._airsql_xjoin_unmapped s '
        'JOIN public.users u ON s.user_id = u.id'
    )
    result = trace_staged_column_lineage(sql, dialect=PG)

    assert _edges_for(result, 'id') == []
    assert _edges_for(result, 'email')[0].source.qualified_name == 'public.users'
    assert {src.identifier.qualified_name for src in result.logical_sources} == {
        'public.users'
    }
    assert any(
        not step.resolved and step.mode == 'unmapped_transient'
        for step in result.staging_steps
    )
    assert _has_partial_warning(result)


def test_unresolved_star_retains_dataset() -> None:
    result = trace_staged_column_lineage('SELECT * FROM public.orders', dialect=PG)
    assert result.lineage_level == 'dataset_only'
    assert result.lineage_status == 'unknown'
    assert {src.identifier.qualified_name for src in result.logical_sources} == {
        'public.orders'
    }


def test_unprojected_join_table_retained_in_logical_sources() -> None:
    sql = 'SELECT o.id FROM public.orders o JOIN public.users u ON o.user_id = u.id'
    result = trace_staged_column_lineage(sql, dialect=PG)
    assert result.lineage_level == 'column'
    assert {src.identifier.qualified_name for src in result.logical_sources} == {
        'public.orders',
        'public.users',
    }


def test_ambiguous_column_without_schema_does_not_fabricate_edge() -> None:
    sql = 'SELECT id FROM public.a JOIN public.b ON a.k = b.k'
    result = trace_staged_column_lineage(sql, dialect=PG)
    assert _edges_for(result, 'id') == []
    assert _col_by_name(result, 'id').lineage_complete is False


@pytest.mark.parametrize(
    ('sql', 'dialect', 'expected_reason', 'exc_type'),
    [
        ('SELECT FROM', PG, 'sql_parse_error', SQLParseError),
        ('SELECT 1; SELECT 2', PG, 'multi_statement_sql', MultiStatementSQLError),
        (
            'DELETE FROM public.orders',
            PG,
            'unsupported_statement',
            UnsupportedStatementError,
        ),
        (
            'SELECT id FROM orders',
            'snowflake',
            'unsupported_dialect',
            UnsupportedDialectError,
        ),
        ('   ', PG, 'missing_sql', None),
        (None, PG, 'missing_sql', None),
    ],
)
def test_invalid_or_missing_sql_fallback_and_strict(
    sql: str | None,
    dialect: str,
    expected_reason: str,
    exc_type: type[Exception] | None,
) -> None:
    fallback = trace_staged_column_lineage(
        sql,
        dialect=dialect,
        table_bindings={'orders': PG_ORDERS},
        strict=False,
    )
    assert fallback.lineage_level == 'dataset_only'
    assert fallback.lineage_status == 'unknown'
    assert fallback.fallback_reason == expected_reason
    assert {src.identifier.qualified_name for src in fallback.logical_sources} == {
        'public.orders'
    }
    assert _has_partial_warning(fallback)

    if exc_type is not None:
        with pytest.raises(exc_type):
            trace_staged_column_lineage(
                sql,
                dialect=dialect,
                table_bindings={'orders': PG_ORDERS},
                strict=True,
            )


def test_missing_sqlglot_extra_fallback_and_strict(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    def _raise_missing() -> Any:
        raise MissingExtraError(
            package='sqlglot', extra='analysis', feature='SQL analysis'
        )

    monkeypatch.setattr(analysis_adapter, 'load_sqlglot', _raise_missing)

    fallback = trace_staged_column_lineage(
        'SELECT id FROM public.orders',
        dialect=PG,
        table_bindings={'orders': PG_ORDERS},
        strict=False,
    )
    assert fallback.lineage_level == 'dataset_only'
    assert fallback.lineage_status == 'unknown'
    assert fallback.fallback_reason == 'missing_analysis_extra'
    assert {src.identifier.qualified_name for src in fallback.logical_sources} == {
        'public.orders'
    }

    with pytest.raises(MissingExtraError):
        trace_staged_column_lineage(
            'SELECT id FROM public.orders',
            dialect=PG,
            table_bindings={'orders': PG_ORDERS},
            strict=True,
        )


# ---------------------------------------------------------------------------
# 7. Secret & SQL Non-Disclosure
# ---------------------------------------------------------------------------


def test_serialized_output_never_discloses_secrets_or_raw_sql() -> None:
    secret_dsn = 'postgresql://alice:s3cr3t@host/db'  # noqa: S105
    secret_api_key = 'sk_live_secret_999'  # noqa: S105
    secret_bearer = 'eyJ_super_secret'  # noqa: S105
    secret_literal = 'UNPATTERNED_SECRET_ABC123'  # noqa: S105
    secret_token = 'tok_xyz_999'  # noqa: S105
    broken_secret = 'BROKEN_SECRET_ZZZ'  # noqa: S105

    mapping = StagingSourceMapping(
        staging_table='public._airsql_xjoin_secret',
        source_table=PG_ORDERS,
        source_dialect=PG,
        extract_sql=(
            f"SELECT id, amount FROM public.orders WHERE token = '{secret_token}'"  # noqa: S608
        ),
    )
    outer_sql = (
        'SELECT s.id, s.amount, '  # noqa: S608
        f"'{secret_literal}' AS tag "
        'FROM public._airsql_xjoin_secret s '
        f"WHERE s.dsn = '{secret_dsn}' "
        f"AND s.k = 'api_key={secret_api_key}' "
        f"AND s.auth = 'Bearer {secret_bearer}'"
    )
    result = trace_staged_column_lineage(
        outer_sql, dialect=PG, staging_mappings=[mapping]
    )
    broken_result = trace_staged_column_lineage(
        f"SELECT '{broken_secret}' FROM",
        dialect=PG,
        table_bindings={'orders': PG_ORDERS},
    )

    payload = json.dumps({
        'result': result.to_dict(),
        'broken': broken_result.to_dict(),
        'mapping': mapping.to_dict(),
    })

    for forbidden in (
        secret_dsn,
        's3cr3t',
        secret_api_key,
        secret_bearer,
        secret_literal,
        secret_token,
        broken_secret,
        'extract_sql',
        'expression_sql',
        'WHERE token =',
        'WHERE s.dsn =',
        f"SELECT '{broken_secret}' FROM",
    ):
        assert forbidden not in payload


# ---------------------------------------------------------------------------
# 8. Subprocess Lazy-Import Guard
# ---------------------------------------------------------------------------


def test_importing_lineage_modules_stays_lazy() -> None:
    code = (
        'import sys\n'
        'import airsql\n'
        'import airsql.analysis\n'
        'import airsql.analysis._staging_lineage\n'
        'import airsql._lineage\n'
        'import airsql.cli\n'
        'forbidden = [\n'
        '    name for name in sys.modules\n'
        "    if name == 'openlineage' or name.startswith('openlineage.')\n"
        "    or name == 'sqlglot' or name.startswith('sqlglot.')\n"
        "    or name == 'airsql.planner.cross_engine_exec'\n"
        ']\n'
        "assert not forbidden, f'unexpected eager imports: {forbidden}'\n"
    )
    proc = subprocess.run(  # noqa: S603
        [sys.executable, '-c', code],
        capture_output=True,
        text=True,
        check=False,
    )
    assert proc.returncode == 0, proc.stderr or proc.stdout
