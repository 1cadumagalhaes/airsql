"""Live PostgreSQL 16 integration tests for cross-DB joins (#62) and #63 parity."""

from __future__ import annotations

import copy
import json
import threading
import types
from collections import Counter
from typing import TYPE_CHECKING, Any, cast

import pytest
from sqlalchemy import text

from airsql import Table, modes
from airsql._lineage import build_openlineage_facets, is_transient_staging_uri
from airsql._recovery import RecoveryPlanMismatchError
from airsql.analysis.types import TableColumnsInput, TableIdentifier
from airsql.backends.postgres import PostgresBackend
from airsql.operators import (
    SQLAppendOperator,
    SQLDeleteInsertOperator,
    SQLMergeOperator,
    SQLReplaceOperator,
    SQLToTableOperator,
)
from airsql.planner.capabilities import (
    ConnectorCapabilities,
    EngineKind,
)
from airsql.planner.cross_engine import (
    CrossEnginePlanError,
    PlacementKind,
    SourceBindingPlan,
)
from airsql.planner.cross_engine_exec import (
    ActiveStagingRegistry,
    build_attempt_staging_table,
    build_remote_extract_sql,
    execute_cross_engine_materialization,
)
from airsql.planner.federation import plan_bigquery_federated_source
from airsql.planner.policies import BoundedLocalPolicy, MovementMode, PlannerPolicy
from airsql.planner.pushdown import SourceOptimizationPlan
from tests.fixtures.federation_fixtures import (
    ALLOYDB_SOURCE_CONN_ID,
    CLOUDSQL_SOURCE_CONN_ID,
    PARITY_DATASET_CASES,
    SAFE_CUSTOMER_SCHEMA,
    make_alloydb_mapping,
    make_alloydb_source_caps,
    make_bq_target_caps,
    make_cloudsql_mapping,
    make_cloudsql_source_caps,
)

if TYPE_CHECKING:
    from collections.abc import Callable, Mapping
    from pathlib import Path

    from airflow.sdk.definitions.context import Context
    from sqlalchemy import Engine

pytestmark = pytest.mark.integration

_CRM_CONN = 'pg_crm'
_ORDERS_CONN = 'pg_orders'
_MART_CONN = 'pg_mart'

_CRM_TABLE = Table(conn_id=_CRM_CONN, table_name='crm.customers', db_type='postgres')
_ORDERS_TABLE = Table(
    conn_id=_ORDERS_CONN, table_name='orders.orders', db_type='postgres'
)
_CAMPAIGNS_TABLE = Table(
    conn_id=_MART_CONN, table_name='mart.campaigns', db_type='postgres'
)
_DEST_TABLE = Table(
    conn_id=_MART_CONN, table_name='mart.customer_revenue', db_type='postgres'
)

_JOIN_POLICY = PlannerPolicy(
    movement=MovementMode.ALLOW,
    allow_federation=False,
    allow_staging=False,
    bounded_local=BoundedLocalPolicy(enabled=True, max_rows=10_000),
)

_SOURCES: dict[str, Table] = {
    'customers': _CRM_TABLE,
    'orders': _ORDERS_TABLE,
    'campaigns': _CAMPAIGNS_TABLE,
}

_SOURCE_SCHEMAS: dict[str | TableIdentifier, TableColumnsInput | Mapping[str, Any]] = {
    'customers': {
        'customer_id': 'integer',
        'customer_name': 'text',
        'segment': 'text',
        'unused_blob': 'text',
    },
    'orders': {
        'order_id': 'integer',
        'customer_id': 'integer',
        'campaign_id': 'integer',
        'amount': 'numeric',
        'status': 'text',
        'internal_note': 'text',
    },
    'campaigns': {
        'campaign_id': 'integer',
        'campaign_name': 'text',
    },
}

_ENDPOINT_CAPS: dict[str, ConnectorCapabilities] = {
    _CRM_CONN: ConnectorCapabilities(conn_id=_CRM_CONN, engine=EngineKind.POSTGRES),
    _ORDERS_CONN: ConnectorCapabilities(
        conn_id=_ORDERS_CONN, engine=EngineKind.POSTGRES
    ),
    _MART_CONN: ConnectorCapabilities(conn_id=_MART_CONN, engine=EngineKind.POSTGRES),
}


class _FileTaskStateStore:
    """JSON-file-backed task_state_store stand-in rooted in pytest tmp_path."""

    def __init__(self, path: Path) -> None:
        self._lock = threading.Lock()
        self._path = path

    def _read_all(self) -> dict[str, Any]:
        if not self._path.exists():
            return {}
        return cast(
            'dict[str, Any]', json.loads(self._path.read_text(encoding='utf-8'))
        )

    def _write_all(self, data: dict[str, Any]) -> None:
        self._path.write_text(json.dumps(data), encoding='utf-8')

    def get(self, key: str) -> Any:
        with self._lock:
            val = self._read_all().get(key)
            return copy.deepcopy(val) if val is not None else None

    def set(self, key: str, value: Any, retention: Any = None) -> None:
        _ = retention
        with self._lock:
            data = self._read_all()
            data[key] = copy.deepcopy(value)
            self._write_all(data)

    def delete(self, key: str) -> None:
        with self._lock:
            data = self._read_all()
            data.pop(key, None)
            self._write_all(data)


def _make_ti_context(
    store: _FileTaskStateStore,
    *,
    dag_id: str = 'dag_xjoin',
    run_id: str = 'run_1',
    task_id: str = 'xjoin_task',
    try_number: int = 1,
) -> Context:
    ti = types.SimpleNamespace(
        dag_id=dag_id,
        run_id=run_id,
        task_id=task_id,
        map_index=-1,
        try_number=try_number,
    )
    return cast('Context', {'ti': ti, 'task_state_store': store})


@pytest.fixture(autouse=True)
def _configure_three_pg_conns(
    monkeypatch: pytest.MonkeyPatch,
    pg_conn_url: str,
) -> None:
    """Expose three distinct Airflow connection IDs pointing at PG16."""
    monkeypatch.setenv('AIRFLOW_CONN_PG_CRM', pg_conn_url)
    monkeypatch.setenv('AIRFLOW_CONN_PG_ORDERS', pg_conn_url)
    monkeypatch.setenv('AIRFLOW_CONN_PG_MART', pg_conn_url)


def _exec_sql(pg_engine: Engine, *statements: str) -> None:
    with pg_engine.begin() as conn:
        for stmt in statements:
            conn.execute(text(stmt))


def _fetch_all(
    pg_engine: Engine,
    sql: str,
    params: dict[str, Any] | None = None,
) -> list[tuple[Any, ...]]:
    with pg_engine.connect() as conn:
        return [tuple(r) for r in conn.execute(text(sql), params or {}).fetchall()]


def _reset_isolated_schemas(
    pg_engine: Engine,
    pg_reset: Callable[[], None],
) -> None:
    pg_reset()
    _exec_sql(
        pg_engine,
        'DROP SCHEMA IF EXISTS crm CASCADE',
        'DROP SCHEMA IF EXISTS orders CASCADE',
        'DROP SCHEMA IF EXISTS mart CASCADE',
        'CREATE SCHEMA crm',
        'CREATE SCHEMA orders',
        'CREATE SCHEMA mart',
    )


def _seed_join_tables(pg_engine: Engine, *, empty: bool = False) -> None:
    _exec_sql(
        pg_engine,
        """
        CREATE TABLE crm.customers (
            customer_id INTEGER,
            customer_name TEXT,
            segment TEXT,
            unused_blob TEXT
        )
        """,
        """
        CREATE TABLE orders.orders (
            order_id INTEGER,
            customer_id INTEGER,
            campaign_id INTEGER,
            amount NUMERIC(12, 2),
            status TEXT,
            internal_note TEXT
        )
        """,
        """
        CREATE TABLE mart.campaigns (
            campaign_id INTEGER,
            campaign_name TEXT
        )
        """,
    )
    if empty:
        return
    _exec_sql(
        pg_engine,
        """
        INSERT INTO crm.customers (customer_id, customer_name, segment, unused_blob) VALUES
            (1, 'O''Reilly Media', 'enterprise', 'drop_me_1'),
            (2, 'Ada Lovelace', 'enterprise', 'drop_me_2'),
            (2, 'Ada Lovelace', 'enterprise', 'drop_me_dup'),
            (3, NULL, 'smb', 'drop_me_3'),
            (4, 'Unmatched Co', 'enterprise', 'drop_me_4'),
            (NULL, 'Null Key', 'enterprise', 'drop_me_null')
        """,
        """
        INSERT INTO orders.orders (order_id, customer_id, campaign_id, amount, status, internal_note) VALUES
            (101, 1, 10, 150.00, 'paid', 'note_101'),
            (102, 1, 10, 50.00, 'refunded', 'note_102'),
            (103, 2, 20, 200.00, 'paid', 'note_103'),
            (104, 3, NULL, NULL, 'paid', 'note_104'),
            (105, NULL, 10, 99.00, 'paid', 'note_105')
        """,
        """
        INSERT INTO mart.campaigns (campaign_id, campaign_name) VALUES
            (10, 'Launch'),
            (20, 'Expansion')
        """,
    )


def _leftover_staging_tables(pg_engine: Engine) -> list[tuple[str, str]]:
    rows = _fetch_all(
        pg_engine,
        """
        SELECT n.nspname, c.relname
        FROM pg_class c
        JOIN pg_namespace n ON n.oid = c.relnamespace
        WHERE c.relname LIKE '_airsql_xjoin_%'
           OR c.relname LIKE '_airsql_xstg_%'
        ORDER BY n.nspname, c.relname
        """,
    )
    return [(str(s), str(r)) for s, r in rows]


_LEFT_JOIN_SQL = """
SELECT
    c.customer_id,
    c.customer_name,
    c.segment,
    o.amount,
    camp.campaign_name
FROM crm.customers AS c
LEFT JOIN orders.orders AS o
    ON c.customer_id = o.customer_id AND o.status = 'paid'
LEFT JOIN mart.campaigns AS camp
    ON o.campaign_id = camp.campaign_id
"""


class TestMultiSourceCrossConnectionJoins:
    """Cross-connection joins with local IN_PLACE table across write modes."""

    @pytest.mark.parametrize('empty_inputs', [False, True])
    def test_replace_left_join_matches_live_pg_reference_and_keeps_local_in_place(
        self,
        pg_engine: Engine,
        pg_reset: Callable[[], None],
        empty_inputs: bool,
    ) -> None:
        _reset_isolated_schemas(pg_engine, pg_reset)
        _seed_join_tables(pg_engine, empty=empty_inputs)

        expected = Counter(_fetch_all(pg_engine, _LEFT_JOIN_SQL))

        op = SQLReplaceOperator(
            task_id='xjoin_replace',
            sql=_LEFT_JOIN_SQL,
            output_table=_DEST_TABLE,
            sources=_SOURCES,
            execution_engine=_MART_CONN,
            planner_policy=_JOIN_POLICY,
            source_schemas=_SOURCE_SCHEMAS,
            endpoint_capabilities=_ENDPOINT_CAPS,
            batch_size=2,
            durable=False,
        )
        op.execute({})

        result = op.last_execution_result
        assert result is not None
        assert 'campaigns' in result.native_sources
        staged_names = {spec.binding_name for spec in result.staged_sources}
        assert staged_names == {'customers', 'orders'}
        assert 'campaigns' not in staged_names
        campaign_binding = next(
            b for b in result.plan.source_bindings if b.binding_name == 'campaigns'
        )
        assert campaign_binding.placement is PlacementKind.IN_PLACE

        actual = Counter(
            _fetch_all(
                pg_engine,
                'SELECT customer_id, customer_name, segment, amount, campaign_name '
                'FROM mart.customer_revenue',
            )
        )
        assert actual == expected
        assert _leftover_staging_tables(pg_engine) == []

    def test_append_merge_and_delete_insert_modes(
        self,
        pg_engine: Engine,
        pg_reset: Callable[[], None],
    ) -> None:
        _reset_isolated_schemas(pg_engine, pg_reset)
        _seed_join_tables(pg_engine)

        agg_sql = """
        SELECT
            c.customer_id,
            c.segment,
            COALESCE(SUM(o.amount), 0) AS total_amount,
            MAX(camp.campaign_name) AS campaign_name
        FROM crm.customers AS c
        LEFT JOIN orders.orders AS o
            ON c.customer_id = o.customer_id AND o.status = 'paid'
        LEFT JOIN mart.campaigns AS camp
            ON o.campaign_id = camp.campaign_id
        WHERE c.customer_id IS NOT NULL
        GROUP BY c.customer_id, c.segment
        """
        expected_rows = _fetch_all(
            pg_engine,
            f'SELECT * FROM ({agg_sql}) AS ref ORDER BY customer_id',  # noqa: S608
        )

        # 1) Append into fresh table
        SQLAppendOperator(
            task_id='xjoin_append',
            sql=agg_sql,
            output_table=_DEST_TABLE,
            sources=_SOURCES,
            execution_engine=_MART_CONN,
            planner_policy=_JOIN_POLICY,
            source_schemas=_SOURCE_SCHEMAS,
            endpoint_capabilities=_ENDPOINT_CAPS,
            durable=False,
        ).execute({})
        assert (
            _fetch_all(
                pg_engine,
                'SELECT customer_id, segment, total_amount, campaign_name '
                'FROM mart.customer_revenue ORDER BY customer_id',
            )
            == expected_rows
        )

        # 2) Merge updates existing row and keeps untouched row
        _exec_sql(
            pg_engine,
            'ALTER TABLE mart.customer_revenue ADD PRIMARY KEY (customer_id)',
            'UPDATE mart.customer_revenue SET total_amount = -1 WHERE customer_id = 1',
            "INSERT INTO mart.customer_revenue VALUES (999, 'legacy', 42.00, 'Old')",
        )
        SQLMergeOperator(
            task_id='xjoin_merge',
            sql=agg_sql,
            output_table=_DEST_TABLE,
            conflict_columns=('customer_id',),
            sources=_SOURCES,
            execution_engine=_MART_CONN,
            planner_policy=_JOIN_POLICY,
            source_schemas=_SOURCE_SCHEMAS,
            endpoint_capabilities=_ENDPOINT_CAPS,
            durable=False,
        ).execute({})
        merged = _fetch_all(
            pg_engine,
            'SELECT customer_id, segment, total_amount, campaign_name '
            'FROM mart.customer_revenue ORDER BY customer_id',
        )
        assert [r for r in merged if r[0] != 999] == expected_rows
        assert any(r[0] == 999 for r in merged)

        # 3) DeleteInsert replaces only enterprise segment
        _exec_sql(
            pg_engine,
            "UPDATE mart.customer_revenue SET total_amount = -9 WHERE segment = 'enterprise'",
        )
        SQLDeleteInsertOperator(
            task_id='xjoin_delete_insert',
            sql=f"SELECT * FROM ({agg_sql}) AS t WHERE t.segment = 'enterprise'",  # noqa: S608
            output_table=_DEST_TABLE,
            delete_where="segment = 'enterprise'",
            sources=_SOURCES,
            execution_engine=_MART_CONN,
            planner_policy=_JOIN_POLICY,
            source_schemas=_SOURCE_SCHEMAS,
            endpoint_capabilities=_ENDPOINT_CAPS,
            durable=False,
        ).execute({})
        after_di = _fetch_all(
            pg_engine,
            'SELECT customer_id, segment, total_amount, campaign_name '
            'FROM mart.customer_revenue ORDER BY customer_id',
        )
        assert [r for r in after_di if r[1] == 'enterprise'] == [
            r for r in expected_rows if r[1] == 'enterprise'
        ]
        assert any(r[0] == 999 for r in after_di)
        assert _leftover_staging_tables(pg_engine) == []


class TestPushdownParamsAndCleanup:
    """#84 pushdown pruning, destination-bound params, and cleanup guarantees."""

    def test_projection_pruning_literal_pushdown_and_destination_params(
        self,
        pg_engine: Engine,
        pg_reset: Callable[[], None],
    ) -> None:
        _reset_isolated_schemas(pg_engine, pg_reset)
        _seed_join_tables(pg_engine)

        sql = """
        SELECT
            c.customer_id,
            c.customer_name,
            o.amount
        FROM crm.customers AS c
        JOIN orders.orders AS o ON c.customer_id = o.customer_id
        WHERE o.status = 'paid'
          AND o.amount >= %(min_amount)s
        """
        expected = Counter(
            _fetch_all(
                pg_engine,
                """
                SELECT c.customer_id, c.customer_name, o.amount
                FROM crm.customers AS c
                JOIN orders.orders AS o ON c.customer_id = o.customer_id
                WHERE o.status = 'paid' AND o.amount >= :min_amount
                """,
                {'min_amount': 160},
            )
        )

        op = SQLReplaceOperator(
            task_id='xjoin_pushdown_params',
            sql=sql,
            output_table=_DEST_TABLE,
            sources={
                'customers': _CRM_TABLE,
                'orders': _ORDERS_TABLE,
            },
            execution_engine=_MART_CONN,
            planner_policy=_JOIN_POLICY,
            source_schemas=_SOURCE_SCHEMAS,
            endpoint_capabilities=_ENDPOINT_CAPS,
            query_params={'min_amount': 160},
            durable=False,
        )
        op.execute({})

        result = op.last_execution_result
        assert result is not None
        by_binding = {spec.binding_name: spec for spec in result.staged_sources}
        customers_spec = by_binding['customers']
        orders_spec = by_binding['orders']

        assert 'unused_blob' not in customers_spec.extract_sql
        assert 'internal_note' not in orders_spec.extract_sql
        assert '%(min_amount)s' not in orders_spec.extract_sql
        assert '%(min_amount)s' in result.execution_sql

        actual = Counter(
            _fetch_all(
                pg_engine,
                'SELECT customer_id, customer_name, amount FROM mart.customer_revenue',
            )
        )
        assert actual == expected
        assert _leftover_staging_tables(pg_engine) == []

    def test_cleanup_after_mid_publish_error_and_on_kill(
        self,
        pg_engine: Engine,
        pg_reset: Callable[[], None],
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        _reset_isolated_schemas(pg_engine, pg_reset)
        _seed_join_tables(pg_engine)

        orig_exec = PostgresBackend.execute_sql_to_table

        def _boom(*args: Any, **kwargs: Any) -> Any:
            _ = (args, kwargs)
            raise RuntimeError('simulated mid-publish failure')

        monkeypatch.setattr(PostgresBackend, 'execute_sql_to_table', _boom)
        with pytest.raises(RuntimeError, match='simulated mid-publish failure'):
            execute_cross_engine_materialization(
                sql=_LEFT_JOIN_SQL,
                sources=_SOURCES,
                destination=_DEST_TABLE,
                execution_engine=_MART_CONN,
                mode=modes.Replace(truncate=False),
                planner_policy=_JOIN_POLICY,
                source_schemas=_SOURCE_SCHEMAS,
                endpoint_capabilities=_ENDPOINT_CAPS,
                durable=False,
            )
        monkeypatch.setattr(PostgresBackend, 'execute_sql_to_table', orig_exec)
        assert _leftover_staging_tables(pg_engine) == []

        # on_kill() drops active staging table tracked on operator registry
        mart_backend = PostgresBackend(_MART_CONN)
        stage_table = build_attempt_staging_table(
            'customers',
            execution_conn_id=_MART_CONN,
            execution_engine=EngineKind.POSTGRES,
            destination=_DEST_TABLE,
            sources=tuple(_SOURCES.values()),
            plan_digest='killtestdigest',
            nonce='deadbeef',
        )
        _exec_sql(
            pg_engine,
            f'CREATE TABLE {stage_table.table_name} (id INTEGER)',
        )
        assert _leftover_staging_tables(pg_engine) != []

        registry = ActiveStagingRegistry()
        registry.register_table(mart_backend, stage_table)
        op = SQLToTableOperator(
            task_id='xjoin_kill_test',
            sql=_LEFT_JOIN_SQL,
            output_table=_DEST_TABLE,
            sources=_SOURCES,
            execution_engine=_MART_CONN,
            planner_policy=_JOIN_POLICY,
            source_schemas=_SOURCE_SCHEMAS,
            endpoint_capabilities=_ENDPOINT_CAPS,
        )
        op._active_staging_registry = registry
        op.on_kill()
        assert _leftover_staging_tables(pg_engine) == []


class TestCheckpointsLineageAndFederationParity:
    """Checkpoint recovery, OpenLineage inlets, and live PG16 #62/#63 parity."""

    def test_checkpoint_recovery_mismatch_and_submitted_block(
        self,
        pg_engine: Engine,
        pg_reset: Callable[[], None],
        tmp_path: Path,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        _reset_isolated_schemas(pg_engine, pg_reset)
        _seed_join_tables(pg_engine)

        store = _FileTaskStateStore(tmp_path / 'xjoin_checkpoints.json')
        ctx1 = _make_ti_context(store, task_id='ckpt_task', try_number=1)

        first = execute_cross_engine_materialization(
            sql=_LEFT_JOIN_SQL,
            sources=_SOURCES,
            destination=_DEST_TABLE,
            execution_engine=_MART_CONN,
            mode=modes.Append(),
            context=ctx1,
            planner_policy=_JOIN_POLICY,
            source_schemas=_SOURCE_SCHEMAS,
            endpoint_capabilities=_ENDPOINT_CAPS,
            durable=True,
            task_id='ckpt_task',
        )
        assert first.recovered_from_checkpoint is False
        initial_count = _fetch_all(
            pg_engine, 'SELECT COUNT(*) FROM mart.customer_revenue'
        )[0][0]
        assert initial_count > 0

        # Retry with matching plan skips duplicate Append
        ctx2 = _make_ti_context(store, task_id='ckpt_task', try_number=2)
        second = execute_cross_engine_materialization(
            sql=_LEFT_JOIN_SQL,
            sources=_SOURCES,
            destination=_DEST_TABLE,
            execution_engine=_MART_CONN,
            mode=modes.Append(),
            context=ctx2,
            planner_policy=_JOIN_POLICY,
            source_schemas=_SOURCE_SCHEMAS,
            endpoint_capabilities=_ENDPOINT_CAPS,
            durable=True,
            task_id='ckpt_task',
        )
        assert second.recovered_from_checkpoint is True
        after_retry = _fetch_all(
            pg_engine, 'SELECT COUNT(*) FROM mart.customer_revenue'
        )[0][0]
        assert after_retry == initial_count

        # Changed SQL raises RecoveryPlanMismatchError
        with pytest.raises(RecoveryPlanMismatchError):
            execute_cross_engine_materialization(
                sql=_LEFT_JOIN_SQL + " WHERE c.segment = 'enterprise'",
                sources=_SOURCES,
                destination=_DEST_TABLE,
                execution_engine=_MART_CONN,
                mode=modes.Append(),
                context=_make_ti_context(store, task_id='ckpt_task', try_number=3),
                planner_policy=_JOIN_POLICY,
                source_schemas=_SOURCE_SCHEMAS,
                endpoint_capabilities=_ENDPOINT_CAPS,
                durable=True,
                task_id='ckpt_task',
            )

        # Submitted checkpoint blocks automatic retry on non-idempotent Append
        submitted_store = _FileTaskStateStore(tmp_path / 'submitted_checkpoints.json')
        orig_exec = PostgresBackend.execute_sql_to_table

        def _ambiguous_fail(*args: Any, **kwargs: Any) -> Any:
            _ = (args, kwargs)
            raise RuntimeError('connection dropped mid-publish')

        monkeypatch.setattr(PostgresBackend, 'execute_sql_to_table', _ambiguous_fail)
        with pytest.raises(RuntimeError, match='connection dropped mid-publish'):
            execute_cross_engine_materialization(
                sql=_LEFT_JOIN_SQL,
                sources=_SOURCES,
                destination=_DEST_TABLE,
                execution_engine=_MART_CONN,
                mode=modes.Append(),
                context=_make_ti_context(
                    submitted_store, task_id='submitted_task', try_number=1
                ),
                planner_policy=_JOIN_POLICY,
                source_schemas=_SOURCE_SCHEMAS,
                endpoint_capabilities=_ENDPOINT_CAPS,
                durable=True,
                task_id='submitted_task',
            )
        monkeypatch.setattr(PostgresBackend, 'execute_sql_to_table', orig_exec)

        with pytest.raises(CrossEnginePlanError, match='prevent duplicate publication'):
            execute_cross_engine_materialization(
                sql=_LEFT_JOIN_SQL,
                sources=_SOURCES,
                destination=_DEST_TABLE,
                execution_engine=_MART_CONN,
                mode=modes.Append(),
                context=_make_ti_context(
                    submitted_store, task_id='submitted_task', try_number=2
                ),
                planner_policy=_JOIN_POLICY,
                source_schemas=_SOURCE_SCHEMAS,
                endpoint_capabilities=_ENDPOINT_CAPS,
                durable=True,
                task_id='submitted_task',
            )
        assert _leftover_staging_tables(pg_engine) == []

    def test_openlineage_inlets_exclude_transient_staging_uris(
        self,
        pg_engine: Engine,
        pg_reset: Callable[[], None],
    ) -> None:
        _reset_isolated_schemas(pg_engine, pg_reset)
        _seed_join_tables(pg_engine)

        op = SQLReplaceOperator(
            task_id='xjoin_lineage',
            sql=_LEFT_JOIN_SQL,
            output_table=_DEST_TABLE,
            sources=_SOURCES,
            execution_engine=_MART_CONN,
            planner_policy=_JOIN_POLICY,
            source_schemas=_SOURCE_SCHEMAS,
            endpoint_capabilities=_ENDPOINT_CAPS,
            durable=False,
        )
        op.execute({})

        result = op.last_execution_result
        assert result is not None
        assert len(result.original_source_uris) == 3
        for uri in result.original_source_uris:
            assert not is_transient_staging_uri(uri)

        inlet_uris = [asset.uri for asset in (op.inlets or [])]
        assert set(result.original_source_uris).issubset(set(inlet_uris))
        assert all('_airsql_xjoin_' not in uri for uri in inlet_uris)
        assert all('_airsql_xstg_' not in uri for uri in inlet_uris)

        facets = build_openlineage_facets(op.inlets or [], op.outlets or [])
        if facets is not None:
            inputs = getattr(facets, 'inputs', [])
            assert inputs
            for ds in inputs:
                assert '_airsql_xjoin_' not in ds.name
                assert '_airsql_xstg_' not in ds.name

        assert is_transient_staging_uri(
            'airsql://pg_mart/mart/_airsql_xjoin_customers_1'
        )
        assert is_transient_staging_uri('airsql://pg_mart/mart/_airsql_xstg_temp_1')

    @pytest.mark.parametrize(
        ('source_caps_fn', 'mapping_fn', 'conn_id'),
        [
            (make_cloudsql_source_caps, make_cloudsql_mapping, CLOUDSQL_SOURCE_CONN_ID),
            (make_alloydb_source_caps, make_alloydb_mapping, ALLOYDB_SOURCE_CONN_ID),
        ],
    )
    @pytest.mark.parametrize(('dataset_name', 'rows'), PARITY_DATASET_CASES)
    @pytest.mark.parametrize(
        ('predicate_cols', 'pushed_preds', 'expect_oreilly_only'),
        [
            (('region',), ("region = 'us'",), False),
            (
                ('customer_name', 'region'),
                ("customer_name = 'O''Reilly'", "region = 'us'"),
                True,
            ),
        ],
    )
    def test_live_pg16_parity_federation_remote_sql_vs_stage_extract_sql(
        self,
        pg_engine: Engine,
        pg_reset: Callable[[], None],
        source_caps_fn: Any,
        mapping_fn: Any,
        conn_id: str,
        dataset_name: str,
        rows: tuple[tuple[Any, ...], ...],
        predicate_cols: tuple[str, ...],
        pushed_preds: tuple[str, ...],
        expect_oreilly_only: bool,
    ) -> None:
        _ = dataset_name
        _reset_isolated_schemas(pg_engine, pg_reset)
        _exec_sql(
            pg_engine,
            """
            CREATE TABLE crm.customers (
                customer_id INTEGER,
                customer_name TEXT,
                region TEXT,
                lifetime_value NUMERIC(12, 2),
                tags TEXT[]
            )
            """,
        )
        if rows:
            with pg_engine.begin() as conn:
                conn.execute(
                    text(
                        'INSERT INTO crm.customers '
                        '(customer_id, customer_name, region, lifetime_value, tags) '
                        'VALUES (:id, :name, :region, :ltv, NULL)'
                    ),
                    [
                        {
                            'id': r[0],
                            'name': r[1],
                            'region': r[2],
                            'ltv': r[3],
                        }
                        for r in rows
                    ],
                )

        source_table = Table(
            conn_id=conn_id, table_name='crm.customers', db_type='postgres'
        )
        opt = SourceOptimizationPlan(
            source=TableIdentifier.parse('crm.customers', dialect='postgres'),
            alias='c',
            binding_name='customers',
            dialect='postgres',
            available_columns=tuple(SAFE_CUSTOMER_SCHEMA),
            projected_columns=('customer_id', 'customer_name', 'lifetime_value'),
            required_columns=('customer_id', 'customer_name', 'lifetime_value'),
            predicate_columns=predicate_cols,
            projection_pruned=True,
            projection_reason='pruned tags',
            pushed_predicates=pushed_preds,
        )
        fed_plan = plan_bigquery_federated_source(
            binding_name='customers',
            source_table=source_table,
            source_caps=source_caps_fn(),
            target_caps=make_bq_target_caps(),
            mapping=mapping_fn(),
            policy=PlannerPolicy(movement=MovementMode.FEDERATED_ONLY),
            source_schema=SAFE_CUSTOMER_SCHEMA,
            optimization_plans=(opt,),
        )
        assert fed_plan.is_allowed is True
        assert fed_plan.remote_sql is not None

        binding = SourceBindingPlan(
            binding_name='customers',
            table_name='crm.customers',
            conn_id=conn_id,
            engine=EngineKind.POSTGRES,
            dialect='postgres',
            placement=PlacementKind.STAGED_MOVE,
        )
        stage_sql, _, _, pushed = build_remote_extract_sql(
            binding, source_table, (opt,), source_dialect='postgres'
        )
        assert pushed is True

        fed_rows = _fetch_all(pg_engine, fed_plan.remote_sql)
        stage_rows = _fetch_all(pg_engine, stage_sql)
        assert fed_rows == stage_rows
        if not rows:
            assert fed_rows == []
        elif expect_oreilly_only:
            assert len(fed_rows) == 1
            assert fed_rows[0][1] == "O'Reilly"
        else:
            # Includes duplicate Ada Lovelace rows and NULL name/value row
            assert len(fed_rows) == 4
            assert any(r[1] is None and r[2] is None for r in fed_rows)
            assert sum(1 for r in fed_rows if r[0] == 2 and r[1] == 'Ada Lovelace') == 2
