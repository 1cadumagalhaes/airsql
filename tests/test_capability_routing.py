"""Unit tests for capability-aware transfer routing (#48) and 0.19.1 parity."""

from __future__ import annotations

import io
import json
import logging
import tempfile
from contextlib import contextmanager
from datetime import datetime
from types import SimpleNamespace
from typing import TYPE_CHECKING, Any, cast

import pytest
from airflow.sdk import DAG
from google.cloud import bigquery as bq

from airsql import _cross_conn, _file_io, decorators, modes
from airsql.backends.postgres import PostgresBackend
from airsql.operators import SQLAppendOperator, SQLToTableOperator
from airsql.planner import (
    BoundedLocalPolicy,
    CapabilityState,
    ConnectorCapabilities,
    EngineKind,
    ExecutionPolicyError,
    MovementMode,
    PlannerPolicy,
    StagingRoute,
    TransferRouteKind,
    WriteModeKind,
    describe_connection,
)
from airsql.planner.capabilities import (
    ALLOYDB_SYNC_ROUTE_PROFILE,
    TRANSFER_ROUTE_PROFILES,
    RelationKind,
    get_transfer_route_profiles,
)
from airsql.planner.routing import (
    ExecutionStrategyKind,
    StrategyCandidateEvaluation,
    TransferRoutingDecision,
    TransferRoutingError,
    TransferRoutingRequest,
    plan_transfer_execution,
    select_transfer_strategy,
)
from airsql.schema import SchemaContract
from airsql.table import Table
from airsql.transfers import _common as cmn
from airsql.transfers import _pg_copy
from tests.conftest import (
    FakeBigQueryHook,
    FakeBQClient,
    FakeCursor,
    FakePGConn,
    FakePostgresHook,
)

if TYPE_CHECKING:
    import builtins
    from pathlib import Path

_SUPPORTED = CapabilityState.SUPPORTED
_UNSUPPORTED = CapabilityState.UNSUPPORTED
_BOUNDED_POLICY = PlannerPolicy(
    bounded_local=BoundedLocalPolicy(
        enabled=True, max_rows=10_000_000, max_bytes=10 * 1024**3
    )
)
_ALL_MODULES = lambda _name: True  # noqa: E731

_PG_TEXT = 25


def _pg_desc(*cols: tuple[str, int]) -> list[tuple[Any, ...]]:
    return [(name, oid, None, None, None, None) for name, oid in cols]


def _src_handler(
    rows: list[tuple[Any, ...]],
    cols: list[tuple[str, int]],
    *,
    probe_only: bool = False,
) -> Any:
    desc = _pg_desc(*cols)

    def handler(sql: str, _params: Any) -> dict[str, Any]:
        if 'WHERE 1 = 0' in sql:
            return {'description': desc, 'rows': []}
        if 'SET LOCAL' in sql or sql.startswith('SELECT set_config'):
            return {'rows': []}
        if sql.lstrip().upper().startswith(('SELECT', 'WITH')):
            return {
                'description': None if probe_only else desc,
                'rows': [] if probe_only else list(rows),
            }
        return {'rows': []}

    return handler


class _NamedCursor(FakeCursor):
    def __init__(self, conn: _NamedSourceConn, name: str | None = None) -> None:
        super().__init__(conn)
        self.name = name
        self.closed = False
        conn.cursors.append(self)

    def __exit__(self, *args: object) -> None:
        self.closed = True

    def fetchmany(self, size: int = 0) -> list[tuple[Any, ...]]:
        self.conn.fetchmany_sizes.append(size)  # ty: ignore[missing-attribute]
        if (
            self.conn.fail_fetchmany_at is not None  # ty: ignore[missing-attribute]
            and len(self.conn.fetchmany_sizes) == self.conn.fail_fetchmany_at  # ty: ignore[missing-attribute]
        ):
            raise RuntimeError('source stream failed mid-batch')
        return super().fetchmany(size)

    def fetchall(self) -> list[tuple[Any, ...]]:
        self.conn.fetchall_calls += 1  # ty: ignore[missing-attribute]
        return super().fetchall()


class _NamedSourceConn(FakePGConn):
    def __init__(self, query_handler: Any) -> None:
        super().__init__(query_handler)
        self.cursor_names: list[str | None] = []
        self.cursors: list[_NamedCursor] = []
        self.fetchmany_sizes: list[int] = []
        self.fetchall_calls = 0
        self.fail_fetchmany_at: int | None = None

    def cursor(self, name: str | None = None) -> _NamedCursor:
        self.cursor_names.append(name)
        return _NamedCursor(self, name)


def _pg_source(
    rows: list[tuple[Any, ...]],
    cols: list[tuple[str, int]],
    *,
    probe_only: bool = False,
) -> tuple[PostgresBackend, _NamedSourceConn]:
    conn = _NamedSourceConn(_src_handler(rows, cols, probe_only=probe_only))
    bk = PostgresBackend('pg_src')
    bk._get_hook = lambda: FakePostgresHook('pg_src', conn)  # type: ignore[method-assign]  # ty: ignore[invalid-assignment]
    return bk, conn


class _TrackingPGConn(FakePGConn):
    def __init__(self, handler: Any) -> None:
        super().__init__(handler)
        self.publish_rowcount = 25
        self.snapshot_lock_busy = False

    def cursor(self) -> FakeCursor:
        return _TrackingCursor(self)


class _TrackingCursor(FakeCursor):
    def execute(self, stmt: Any, params: Any = None) -> None:
        super().execute(stmt, params)
        sql = str(stmt.as_string(None) if hasattr(stmt, 'as_string') else stmt)
        if sql.lstrip().upper().startswith((
            'INSERT',
            'WITH _SRC',
            'MERGE',
            'DELETE',
        )) and ('stage' not in sql.lower() or 'INSERT INTO' in sql):
            self.rowcount = self.conn.publish_rowcount  # ty: ignore[missing-attribute]
        if 'pg_try_advisory_xact_lock' in sql:
            self._rows = [(not self.conn.snapshot_lock_busy,)]  # ty: ignore[missing-attribute]
            self._idx = 0
            self.rowcount = 1
        if 'pg_advisory_xact_lock' in sql:
            self._rows = []
            self._idx = 0


def _target_pg(
    existing_schema: dict[str, str] | None = None,
    *,
    exists: bool | None = None,
    relkind: str = 'r',
) -> tuple[PostgresBackend, _TrackingPGConn]:
    schema = existing_schema or {'id': 'integer', 'v': 'text'}
    present = (existing_schema is not None) if exists is None else exists
    state = {'exists': present, 'schema': dict(schema)}

    def handler(sql: str, _params: Any) -> dict[str, Any]:
        if 'SELECT EXISTS' in sql and 'information_schema.tables' in sql:
            return {'rows': [(state['exists'],)]}
        if 'information_schema.columns' in sql:
            return {'rows': list(state['schema'].items())}  # ty: ignore[missing-union-attribute]
        if 'FROM pg_attribute' in sql:
            return {
                'rows': [
                    (name, dtype, True, False, None)
                    for name, dtype in state['schema'].items()  # ty: ignore[missing-union-attribute]
                ]
            }
        if 'SELECT c.oid, c.relkind FROM pg_class' in sql:
            return {'rows': [(12345, relkind)]}
        if 'pg_try_advisory_xact_lock' in sql:
            return {'rows': []}
        return {'rowcount': 0}

    conn = _TrackingPGConn(handler)
    bk = PostgresBackend('pg_dst')
    bk._get_hook = lambda: FakePostgresHook('pg_dst', conn)  # type: ignore[method-assign]  # ty: ignore[invalid-assignment]
    return bk, conn


def _endpoint(
    engine: EngineKind,
    conn_id: str,
    **overrides: Any,
) -> Any:
    overrides.setdefault('provider_available', _SUPPORTED)
    connector = ConnectorCapabilities(conn_id=conn_id, engine=engine, **overrides)
    return describe_connection(connector, check_provider=False)


def _pg(conn_id: str = 'pg_a', **overrides: Any) -> Any:
    return _endpoint(EngineKind.POSTGRES, conn_id, **overrides)


def _bq(conn_id: str = 'bq_a', **overrides: Any) -> Any:
    return _endpoint(EngineKind.BIGQUERY, conn_id, **overrides)


def _route(
    conn_id: str | None = None,
    *,
    bucket: str = 'stage-bucket',
    scheme: str = 'gs',
    formats: tuple[str, ...] = ('parquet', 'csv'),
) -> StagingRoute:
    return StagingRoute(bucket=bucket, scheme=scheme, formats=formats, conn_id=conn_id)


def _request(
    source: Any,
    destination: Any,
    mode: modes.WriteMode | None = None,
    *,
    staging_routes: tuple[StagingRoute, ...] = (),
    **overrides: Any,
) -> TransferRoutingRequest:
    return TransferRoutingRequest(
        source=source,
        destination=destination,
        write_mode=modes.Append() if mode is None else mode,
        staging_routes=staging_routes,
        **overrides,
    )


def _plan(
    request: TransferRoutingRequest,
    policy: PlannerPolicy | None = None,
    *,
    module_checker: Any = _ALL_MODULES,
) -> TransferRoutingDecision:
    return plan_transfer_execution(
        request, policy, module_checker=module_checker or _ALL_MODULES
    )


def _eval(decision: TransferRoutingDecision, strategy: ExecutionStrategyKind) -> Any:
    return next(item for item in decision.evaluations if item.strategy is strategy)


def _arrow_missing(name: str) -> bool:
    return name != 'google.cloud.bigquery_storage'


def _pg_to_bq_staging(destination_conn: str = 'bq_a') -> StagingRoute:
    return StagingRoute(
        bucket='stage-bucket',
        scheme='gs',
        formats=('csv',),
        conn_id=destination_conn,
    )


def _bq_to_pg_staging(source_conn: str = 'bq_a') -> StagingRoute:
    return StagingRoute(
        bucket='stage-bucket',
        scheme='gs',
        formats=('parquet',),
        conn_id=source_conn,
    )


# ---------------------------------------------------------------------------
# Deterministic capability matrix
# ---------------------------------------------------------------------------


def test_same_connection_pg_and_bq_select_same_connection_sql() -> None:
    for source, dest in (
        (_pg('pg_a'), _pg('pg_a')),
        (_bq('bq_a'), _bq('bq_a')),
    ):
        decision = _plan(_request(source, dest, modes.Append()))
        assert decision.selected_strategy is ExecutionStrategyKind.SAME_CONNECTION_SQL
        assert decision.selected_route is TransferRouteKind.SAME_ENGINE_SQL
        assert decision.will_move_data is False


def test_bq_to_pg_matrix_direct_staging_bounded_and_strict_error() -> None:
    source, dest = _bq('bq_a'), _pg('pg_a')
    direct = _plan(
        _request(source, dest, modes.Append(), staging_routes=(_bq_to_pg_staging(),))
    )
    assert direct.selected_strategy is ExecutionStrategyKind.BQ_TO_PG_DIRECT_ARROW

    no_arrow = _plan(
        _request(source, dest, modes.Append(), staging_routes=(_bq_to_pg_staging(),)),
        module_checker=_arrow_missing,
    )
    assert no_arrow.selected_strategy is ExecutionStrategyKind.BQ_TO_PG_GCS_STAGING
    assert no_arrow.selected_staging_route is not None

    huge = _plan(
        _request(
            source,
            dest,
            modes.Append(),
            staging_routes=(_bq_to_pg_staging(),),
            estimated_bytes=3 * 1024**3,
        )
    )
    assert huge.selected_strategy is ExecutionStrategyKind.BQ_TO_PG_GCS_STAGING

    bounded = _plan(
        _request(source, dest, modes.Append()),
        policy=_BOUNDED_POLICY,
        module_checker=_arrow_missing,
    )
    assert bounded.selected_strategy is ExecutionStrategyKind.BOUNDED_GENERIC

    strict_request = _request(source, dest, modes.Append())
    with pytest.raises(TransferRoutingError, match='No eligible execution strategy'):
        select_transfer_strategy(
            strict_request, PlannerPolicy(), module_checker=_arrow_missing
        )
    with pytest.raises(ExecutionPolicyError):
        select_transfer_strategy(
            strict_request, PlannerPolicy(), module_checker=_arrow_missing
        )


def test_pg_to_bq_matrix_gcs_object_storage_bounded_and_strict() -> None:
    source, dest = _pg('pg_a'), _bq('bq_a')
    gcs = _plan(
        _request(source, dest, modes.Append(), staging_routes=(_pg_to_bq_staging(),))
    )
    assert gcs.selected_strategy is ExecutionStrategyKind.PG_TO_BQ_GCS_STAGING
    assert gcs.selected_staging_route is not None

    for route in (
        StagingRoute(bucket='bucket', scheme='s3', formats=('parquet', 'csv')),
        StagingRoute(bucket='container', scheme='abfs', formats=('parquet', 'csv')),
        StagingRoute(bucket='/tmp/stage', scheme='file', formats=('parquet', 'csv')),  # noqa: S108
        _route('other_conn', formats=('parquet', 'csv')),
    ):
        decision = _plan(
            _request(source, dest, modes.Append(), staging_routes=(route,))
        )
        assert decision.selected_strategy is ExecutionStrategyKind.OBJECT_STORAGE_STAGED
        assert decision.selected_staging_route == route

    gcs_only = _request(
        source, dest, modes.Append(), staging_routes=(_pg_to_bq_staging(),)
    )
    assert (
        _plan(gcs_only).selected_strategy is ExecutionStrategyKind.PG_TO_BQ_GCS_STAGING
    )
    bounded = _plan(_request(source, dest, modes.Append()), policy=_BOUNDED_POLICY)
    assert bounded.selected_strategy is ExecutionStrategyKind.BOUNDED_GENERIC

    missing = _request(source, dest, modes.Append())
    with pytest.raises(TransferRoutingError):
        select_transfer_strategy(missing, PlannerPolicy())
    assert (
        _plan(missing, policy=_BOUNDED_POLICY).selected_strategy
        is ExecutionStrategyKind.BOUNDED_GENERIC
    )


def test_cross_connection_same_engine_routes() -> None:
    cases = (
        (_pg('pg_a'), _pg('pg_b')),
        (_bq('bq_a'), _bq('bq_b')),
    )
    for source, dest in cases:
        staged = _plan(
            _request(
                source,
                dest,
                modes.Append(),
                staging_routes=(_route(formats=('parquet',)),),
            )
        )
        assert staged.selected_strategy is ExecutionStrategyKind.OBJECT_STORAGE_STAGED
        bounded = _plan(_request(source, dest, modes.Append()), policy=_BOUNDED_POLICY)
        assert bounded.selected_strategy is ExecutionStrategyKind.BOUNDED_GENERIC
        with pytest.raises(TransferRoutingError):
            select_transfer_strategy(
                _request(source, dest, modes.Append()), PlannerPolicy()
            )


# ---------------------------------------------------------------------------
# Staging route filtering and staging_path rendering
# ---------------------------------------------------------------------------


def test_staging_route_format_filtering() -> None:
    pg_src, bq_dst = _pg('pg_a'), _bq('bq_a')
    csv_only = StagingRoute(bucket='b', scheme='gs', formats=('csv',), conn_id='bq_a')
    decision = _plan(
        _request(pg_src, bq_dst, modes.Append(), staging_routes=(csv_only,))
    )
    assert decision.selected_strategy is ExecutionStrategyKind.PG_TO_BQ_GCS_STAGING
    assert (
        _eval(decision, ExecutionStrategyKind.OBJECT_STORAGE_STAGED).eligible is False
    )

    bq_src, pg_dst = _bq('bq_a'), _pg('pg_a')
    csv_route = StagingRoute(bucket='b', scheme='gs', formats=('csv',), conn_id='bq_a')
    decision2 = _plan(
        _request(bq_src, pg_dst, modes.Append(), staging_routes=(csv_route,))
    )
    assert decision2.selected_strategy is ExecutionStrategyKind.BQ_TO_PG_DIRECT_ARROW
    assert (
        _eval(decision2, ExecutionStrategyKind.BQ_TO_PG_GCS_STAGING).eligible is False
    )
    assert (
        _eval(decision2, ExecutionStrategyKind.OBJECT_STORAGE_STAGED).eligible is False
    )

    pg_parquet = StagingRoute(
        bucket='b', scheme='gs', formats=('parquet',), conn_id='pg_a'
    )
    decision3 = _plan(
        _request(pg_src, bq_dst, modes.Append(), staging_routes=(pg_parquet,))
    )
    assert decision3.selected_strategy is ExecutionStrategyKind.OBJECT_STORAGE_STAGED
    assert (
        _eval(decision3, ExecutionStrategyKind.PG_TO_BQ_GCS_STAGING).eligible is False
    )


def test_staging_route_conn_id_filtering_falls_through() -> None:
    pg_src, bq_dst = _pg('pg_a'), _bq('bq_a')
    other_gs = StagingRoute(
        bucket='b', scheme='gs', formats=('parquet',), conn_id='other_conn'
    )
    decision = _plan(
        _request(pg_src, bq_dst, modes.Append(), staging_routes=(other_gs,))
    )
    assert decision.selected_strategy is ExecutionStrategyKind.OBJECT_STORAGE_STAGED
    assert _eval(decision, ExecutionStrategyKind.PG_TO_BQ_GCS_STAGING).eligible is False

    bq_src, pg_dst = _bq('bq_a'), _pg('pg_a')
    other_bq_gs = StagingRoute(
        bucket='b', scheme='gs', formats=('parquet',), conn_id='other_conn'
    )
    decision2 = _plan(
        _request(bq_src, pg_dst, modes.Append(), staging_routes=(other_bq_gs,)),
        module_checker=_arrow_missing,
    )
    assert decision2.selected_strategy is ExecutionStrategyKind.OBJECT_STORAGE_STAGED
    assert (
        _eval(decision2, ExecutionStrategyKind.BQ_TO_PG_GCS_STAGING).eligible is False
    )


def test_staging_path_normalization_and_prefix_matching() -> None:
    op = SQLToTableOperator(
        task_id='norm',
        sql='SELECT 1',
        source_conn='pg_a',
        output_table=Table(conn_id='bq_a', table_name='ds.t'),
        staging_path='gcs://bucket/pre/sub',
    )
    routes, derived, prefix = op._staging_routes_and_prefix()
    assert derived == ('gs', 'bucket')
    assert prefix == 'pre/sub'
    assert any(r.scheme == 'gs' and r.bucket == 'bucket' for r in routes)

    op_a = SQLToTableOperator(
        task_id='file_a',
        sql='SELECT 1',
        source_conn='pg_a',
        output_table=Table(conn_id='bq_a', table_name='ds.t'),
        staging_path='file:///tmp/stage',
    )
    op_b = SQLToTableOperator(
        task_id='file_b',
        sql='SELECT 1',
        source_conn='pg_a',
        output_table=Table(conn_id='bq_a', table_name='ds.t'),
        staging_path='file:///tmp/stage/',
    )
    _, key_a, _ = op_a._staging_routes_and_prefix()
    _, key_b, _ = op_b._staging_routes_and_prefix()
    assert key_a == key_b

    # Prefix only applies when the selected route matches the derived key.
    route_match = StagingRoute(bucket='bucket', scheme='gs', formats=('parquet',))
    route_other = StagingRoute(bucket='other', scheme='gs', formats=('parquet',))
    import airsql.operators as ops_mod  # noqa: PLC0415

    assert ops_mod._prefix_for_staging(route_match, derived, prefix) == 'pre/sub'
    assert ops_mod._prefix_for_staging(route_other, derived, prefix) is None


def test_unrendered_jinja_staging_path_rejected() -> None:
    op = SQLToTableOperator(
        task_id='jinja_bad',
        sql='SELECT 1',
        source_conn='pg_a',
        output_table=Table(conn_id='bq_a', table_name='ds.t'),
        staging_path='file:///tmp/{{ ds }}/stage',
    )
    with pytest.raises(ValueError, match='unrendered Jinja template'):
        op._staging_routes_and_prefix()
    with pytest.raises(ValueError, match='unrendered Jinja template'):
        op.plan_execution(src_dialect='postgres', dst_dialect='bigquery')


def test_render_template_fields_renders_staging_path_operator_and_decorator(
    tmp_path: Path,
) -> None:
    op = SQLToTableOperator(
        task_id='render_op',
        sql='SELECT 1',
        source_conn='pg_a',
        output_table=Table(conn_id='bq_a', table_name='ds.t'),
        staging_path=f'file://{tmp_path}/{{{{ ds }}}}/stage',
    )
    op.staging_path = 'file:///base/{{ ds }}/{{ params.partition }}/stage'
    op.render_template_fields({'ds': '2026-01-15', 'params': {'partition': 'p1'}})
    assert op.staging_path == 'file:///base/2026-01-15/p1/stage'

    with DAG(
        dag_id='render_decorator_staging',
        schedule=None,
        start_date=datetime(2025, 1, 1),  # noqa: DTZ001
    ):

        @decorators.sql.replace(
            Table(conn_id='pg_a', table_name='public.dst'),
            source_conn='pg_dst',
            staging_path='file:///base/{{ ds }}/stage',
            batch_size=1234,
            estimated_rows=7,
            estimated_bytes=99,
        )
        def render_fn() -> str:
            return 'SELECT {{ ds }}'

        handle = render_fn()

    decorated = cast('Any', handle).operator
    decorated.render_template_fields({
        'ds': '2026-02-03',
        'params': {},
        'ti': SimpleNamespace(task=decorated),
    })
    assert decorated.staging_path == 'file:///base/2026-02-03/stage'
    assert decorated.batch_size == 1234
    assert decorated.estimated_rows == 7
    assert decorated.estimated_bytes == 99


# ---------------------------------------------------------------------------
# Guarantee non-downgrade
# ---------------------------------------------------------------------------


def test_reader_safe_rejected_on_bigquery_all_routes() -> None:
    pg_src, bq_dst = _pg('pg_a'), _bq('bq_a')
    routes = (
        (),
        (_pg_to_bq_staging(),),
        (_route(formats=('parquet',)),),
    )
    for staging in routes:
        decision = _plan(
            _request(
                pg_src,
                bq_dst,
                modes.Replace(reader_safe=True),
                staging_routes=staging,
            ),
            policy=PlannerPolicy(
                bounded_local=BoundedLocalPolicy(enabled=True, max_rows=1000),
                allow_movement_on_dry_run=True,
            ),
        )
        assert decision.selected_strategy is None
        assert all(
            not e.eligible
            for e in decision.evaluations
            if e.strategy
            in {
                ExecutionStrategyKind.PG_TO_BQ_GCS_STAGING,
                ExecutionStrategyKind.OBJECT_STORAGE_STAGED,
                ExecutionStrategyKind.BOUNDED_GENERIC,
            }
        )


def test_bq_to_pg_reader_safe_allowed_on_both_routes() -> None:
    source, dest = _bq('bq_a'), _pg('pg_a')
    direct = _plan(
        _request(
            source,
            dest,
            modes.Replace(reader_safe=True),
            staging_routes=(_bq_to_pg_staging(),),
        )
    )
    assert direct.selected_strategy is ExecutionStrategyKind.BQ_TO_PG_DIRECT_ARROW
    staged = _plan(
        _request(
            source,
            dest,
            modes.Replace(reader_safe=True),
            staging_routes=(_bq_to_pg_staging(),),
        ),
        module_checker=_arrow_missing,
    )
    assert staged.selected_strategy is ExecutionStrategyKind.BQ_TO_PG_GCS_STAGING


def test_bq_to_pg_pre_truncate_merge_and_update_columns_reject_staging() -> None:
    source, dest = _bq('bq_a'), _pg('pg_a')
    for mode in (
        modes.Merge(conflict_columns=('id',), pre_truncate=True),
        modes.Merge(conflict_columns=('id',), update_columns=('v',)),
    ):
        decision = _plan(
            _request(
                source,
                dest,
                mode,
                staging_routes=(_bq_to_pg_staging(),),
            )
        )
        assert (
            _eval(decision, ExecutionStrategyKind.BQ_TO_PG_DIRECT_ARROW).eligible
            is False
        )
        assert (
            _eval(decision, ExecutionStrategyKind.BQ_TO_PG_GCS_STAGING).eligible
            is False
        )
        assert (
            decision.selected_strategy
            is not ExecutionStrategyKind.BQ_TO_PG_DIRECT_ARROW
        )
        assert (
            decision.selected_strategy is not ExecutionStrategyKind.BQ_TO_PG_GCS_STAGING
        )


def test_fail_if_exists_and_full_replace_reject_native_bq_to_pg() -> None:
    source, dest = _bq('bq_a'), _pg('pg_a')
    for mode in (modes.FailIfExists(), modes.Replace(truncate=False)):
        decision = _plan(
            _request(
                source,
                dest,
                mode,
                staging_routes=(_bq_to_pg_staging(),),
            )
        )
        assert (
            _eval(decision, ExecutionStrategyKind.BQ_TO_PG_DIRECT_ARROW).eligible
            is False
        )
        assert (
            _eval(decision, ExecutionStrategyKind.BQ_TO_PG_GCS_STAGING).eligible
            is False
        )
        assert (
            decision.selected_strategy
            is not ExecutionStrategyKind.BQ_TO_PG_DIRECT_ARROW
        )
        assert (
            decision.selected_strategy is not ExecutionStrategyKind.BQ_TO_PG_GCS_STAGING
        )


def test_schema_contract_pg_to_bq_rejected_and_bq_to_pg_allowed() -> None:
    pg_src, bq_dst = _pg('pg_a'), _bq('bq_a')
    for routes in (
        (_pg_to_bq_staging(),),
        (_route(formats=('parquet',)),),
    ):
        decision = _plan(
            _request(
                pg_src,
                bq_dst,
                modes.Append(),
                staging_routes=routes,
                schema_contract=SchemaContract.strict(),
            )
        )
        assert decision.selected_strategy is None
        assert (
            _eval(decision, ExecutionStrategyKind.PG_TO_BQ_GCS_STAGING).eligible
            is False
        )
        assert (
            _eval(decision, ExecutionStrategyKind.OBJECT_STORAGE_STAGED).eligible
            is False
        )

    bq_src, pg_dst = _bq('bq_a'), _pg('pg_a')
    with_contract = _request(
        bq_src,
        pg_dst,
        modes.Append(),
        staging_routes=(_bq_to_pg_staging(),),
        schema_contract=SchemaContract.strict(),
    )
    assert (
        _plan(with_contract).selected_strategy
        is ExecutionStrategyKind.BQ_TO_PG_DIRECT_ARROW
    )
    assert (
        _plan(with_contract, module_checker=_arrow_missing).selected_strategy
        is ExecutionStrategyKind.BQ_TO_PG_GCS_STAGING
    )


def test_gcs_to_postgres_schema_contract_forwarding() -> None:
    from airsql.transfers.bigquery_postgres import BigQueryToPostgresOperator  # noqa: PLC0415

    contract = SchemaContract.strict()
    op = BigQueryToPostgresOperator(
        task_id='bq_to_pg_contract',
        transfer_mode='gcs_staging',
        sql='SELECT 1 AS id',
        postgres_conn_id='pg_dst',
        gcp_conn_id='bq_src',
        destination_table='public.dst',
        gcs_bucket='stage-bucket',
        schema_contract=contract,
        check_source_exists=False,
        emit_asset=False,
    )
    kwargs = op._load_kwargs([])  # ty: ignore[invalid-argument-type]
    assert kwargs['schema_contract'] is contract


def test_query_params_and_timestamp_column_route_guards() -> None:
    pg_src, bq_dst = _pg('pg_a'), _bq('bq_a')
    for feature in ({'has_query_params': True}, {'has_timestamp_column': True}):
        gcs_req = _request(
            pg_src,
            bq_dst,
            modes.Append(),
            staging_routes=(_pg_to_bq_staging(),),
            **feature,
        )
        assert (
            _eval(_plan(gcs_req), ExecutionStrategyKind.PG_TO_BQ_GCS_STAGING).eligible
            is False
        )
        req = _request(
            pg_src,
            bq_dst,
            modes.Append(),
            staging_routes=(_route(formats=('parquet',)),),
            **feature,
        )
        decision = _plan(req)
        assert (
            _eval(decision, ExecutionStrategyKind.PG_TO_BQ_GCS_STAGING).eligible
            is False
        )
        assert decision.selected_strategy is ExecutionStrategyKind.OBJECT_STORAGE_STAGED

        no_staging = _request(pg_src, bq_dst, modes.Append(), **feature)  # ty: ignore[invalid-argument-type]
        bounded = _plan(no_staging, policy=_BOUNDED_POLICY)
        assert bounded.selected_strategy is ExecutionStrategyKind.BOUNDED_GENERIC

    bq_src, pg_dst = _bq('bq_a'), _pg('pg_a')
    for feature in ({'has_query_params': True}, {'has_timestamp_column': True}):
        req = _request(
            bq_src,
            pg_dst,
            modes.Append(),
            staging_routes=(_route(formats=('parquet',)),),
            **feature,
        )
        decision = _plan(req, module_checker=_arrow_missing)
        assert (
            _eval(decision, ExecutionStrategyKind.BQ_TO_PG_DIRECT_ARROW).eligible
            is False
        )
        assert (
            _eval(decision, ExecutionStrategyKind.BQ_TO_PG_GCS_STAGING).eligible
            is False
        )
        assert decision.selected_strategy is ExecutionStrategyKind.OBJECT_STORAGE_STAGED


def test_session_temp_and_deferrable_route_guards() -> None:
    pg_src, bq_dst = _pg('pg_a'), _bq('bq_a')
    parquet = _route(formats=('parquet',))
    req_temp = _request(
        pg_src,
        bq_dst,
        modes.Append(),
        staging_routes=(_pg_to_bq_staging(), parquet),
        is_session_temp_target=True,
    )
    temp_decision = _plan(req_temp)
    assert temp_decision.selected_strategy is ExecutionStrategyKind.PG_TO_BQ_GCS_STAGING
    assert (
        _eval(temp_decision, ExecutionStrategyKind.OBJECT_STORAGE_STAGED).eligible
        is False
    )
    req_defer = _request(
        pg_src,
        bq_dst,
        modes.Append(),
        staging_routes=(_pg_to_bq_staging(), parquet),
        deferrable=True,
    )
    defer_decision = _plan(req_defer)
    assert defer_decision.selected_strategy is None
    assert (
        _eval(defer_decision, ExecutionStrategyKind.PG_TO_BQ_GCS_STAGING).eligible
        is False
    )
    assert (
        _eval(defer_decision, ExecutionStrategyKind.OBJECT_STORAGE_STAGED).eligible
        is False
    )

    bq_src, pg_dst = _bq('bq_a'), _pg('pg_a')
    for feature in ({'is_session_temp_target': True}, {'deferrable': True}):
        req_bq = _request(
            bq_src,
            pg_dst,
            modes.Append(),
            staging_routes=(_bq_to_pg_staging(), parquet),
            **feature,
        )
        decision_bq = _plan(req_bq)
        assert (
            _eval(decision_bq, ExecutionStrategyKind.BQ_TO_PG_DIRECT_ARROW).eligible
            is False
        )
        assert (
            _eval(decision_bq, ExecutionStrategyKind.BQ_TO_PG_GCS_STAGING).eligible
            is False
        )
        assert (
            _eval(decision_bq, ExecutionStrategyKind.OBJECT_STORAGE_STAGED).eligible
            is False
        )


def test_capability_override_dialect_mismatch_raises_and_alloydb_allowed() -> None:
    alloy = _endpoint(EngineKind.ALLOYDB, 'pg_a')
    decision = _plan(_request(alloy, _pg('pg_b')))
    assert decision.selected_strategy is ExecutionStrategyKind.BOUNDED_GENERIC or (
        decision.selected_strategy is None
    )
    bad_conn = ConnectorCapabilities(conn_id='pg_a', engine=EngineKind.BIGQUERY)
    op = SQLToTableOperator(
        task_id='bad_override',
        sql='SELECT 1',
        source_conn='pg_a',
        output_table=Table(conn_id='bq_a', table_name='ds.t'),
        source_capabilities=bad_conn,
    )
    with pytest.raises(ValueError, match='disagrees with connection'):
        op.plan_execution(src_dialect='postgres', dst_dialect='bigquery')

    alloy_conn = ConnectorCapabilities(conn_id='pg_a', engine=EngineKind.ALLOYDB)
    op_alloy = SQLToTableOperator(
        task_id='alloy_override',
        sql='SELECT 1',
        source_conn='pg_a',
        output_table=Table(conn_id='pg_b', table_name='public.dst'),
        source_capabilities=alloy_conn,
        planner_policy=_BOUNDED_POLICY,
    )
    decision2 = op_alloy.plan_execution(src_dialect='postgres', dst_dialect='postgres')
    assert decision2.source_engine is EngineKind.ALLOYDB


def test_pg_to_bq_fail_if_exists_existing_empty_target_rejected(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from airsql import transfers  # noqa: PLC0415

    captured: list[int] = []

    class _FakeOp:
        def __init__(self, **kwargs: Any) -> None:
            self.kwargs = kwargs
            self.last_summary = SimpleNamespace(
                operation_type='pg_to_bq_gcs_staging',
                rows_extracted=1,
                rows_loaded=1,
                rows_skipped=0,
                duration_seconds=0.0,
                file_size_mb=None,
            )

        def execute(self, _context: Any) -> None:
            captured.append(1)

    monkeypatch.setattr(
        'airsql.transfers.postgres_bigquery.PostgresToBigQueryOperator', _FakeOp
    )
    assert transfers is not None

    class _DstBk:
        dialect = 'bigquery'

        def table_exists(self, _target: Table) -> bool:
            return True

    decision = _decision_for(
        ExecutionStrategyKind.PG_TO_BQ_GCS_STAGING,
        TransferRouteKind.STAGED_OBJECT_STORAGE,
        staging=_pg_to_bq_staging(),
        source_engine=EngineKind.POSTGRES,
        dest_engine=EngineKind.BIGQUERY,
    )
    op = SQLToTableOperator(
        task_id='fail_existing',
        sql='SELECT 1',
        source_conn='pg_a',
        output_table=Table(conn_id='bq_a', table_name='ds.dst'),
        mode=modes.FailIfExists(),
        staging_routes=(_pg_to_bq_staging(),),
    )
    monkeypatch.setattr(op, 'plan_execution', lambda **_kw: decision)
    with pytest.raises(ValueError, match='already exists'):
        op._run_cross_conn_write(
            SimpleNamespace(dialect='postgres'),  # ty: ignore[invalid-argument-type]
            cast('Any', _DstBk()),
            Table(conn_id='bq_a', table_name='ds.dst'),
            Table(conn_id='bq_a', table_name='ds.dst'),
            modes.FailIfExists(),
            {},
            dry=False,
            ts=None,
            eff_contract=None,
            is_temp=False,
            existed_before=True,
            on_created=None,
        )
    assert captured == []


def test_never_chooses_unconfigured_storage() -> None:
    for source, dest, mode in (
        (_bq('bq_a'), _pg('pg_a'), modes.Append()),
        (_pg('pg_a'), _bq('bq_a'), modes.Append()),
        (_pg('pg_a'), _pg('pg_b'), modes.Append()),
        (_bq('bq_a'), _bq('bq_b'), modes.Append()),
    ):
        decision = _plan(_request(source, dest, mode, staging_routes=()))
        staged_or_direct = {
            ExecutionStrategyKind.BQ_TO_PG_DIRECT_ARROW,
            ExecutionStrategyKind.BQ_TO_PG_GCS_STAGING,
            ExecutionStrategyKind.PG_TO_BQ_GCS_STAGING,
            ExecutionStrategyKind.OBJECT_STORAGE_STAGED,
        }
        assert (
            decision.selected_strategy is not ExecutionStrategyKind.BQ_TO_PG_GCS_STAGING
        )
        assert (
            decision.selected_strategy is not ExecutionStrategyKind.PG_TO_BQ_GCS_STAGING
        )
        assert (
            decision.selected_strategy
            is not ExecutionStrategyKind.OBJECT_STORAGE_STAGED
        )
        assert decision.selected_strategy is not ExecutionStrategyKind.BOUNDED_GENERIC
        for evaluation in decision.evaluations:
            if evaluation.strategy in (
                staged_or_direct - {ExecutionStrategyKind.BQ_TO_PG_DIRECT_ARROW}
            ):
                assert evaluation.eligible is False


# ---------------------------------------------------------------------------
# dry_run & fail closed
# ---------------------------------------------------------------------------


def test_dry_run_never_moves_data_and_fails_closed() -> None:
    pg_src, bq_dst = _pg('pg_a'), _bq('bq_a')
    req = _request(
        pg_src,
        bq_dst,
        modes.Append(),
        staging_routes=(_pg_to_bq_staging(),),
        dry_run=True,
    )
    decision = _plan(req)
    assert decision.dry_run is True
    assert decision.will_move_data is False
    assert decision.selected_strategy is ExecutionStrategyKind.PG_TO_BQ_GCS_STAGING
    assert decision.format_log_message().startswith('[DRY RUN]')

    strict = _plan(_request(pg_src, bq_dst, modes.Append(), dry_run=True))
    assert strict.selected_strategy is None
    assert strict.will_move_data is False
    with pytest.raises(TransferRoutingError):
        strict.require_selected()

    unsupported = _plan(
        _request(
            _bq('bq_a'),
            _pg('pg_a'),
            modes.Merge(conflict_columns=('id',), pre_truncate=True),
            staging_routes=(_bq_to_pg_staging(),),
            dry_run=True,
        )
    )
    assert unsupported.selected_strategy is None

    for movement in (MovementMode.DENY, MovementMode.FEDERATED_ONLY):
        denied = _plan(
            _request(
                pg_src,
                bq_dst,
                modes.Append(),
                staging_routes=(_pg_to_bq_staging(),),
            ),
            policy=PlannerPolicy(movement=movement),
        )
        assert denied.selected_strategy is None


# ---------------------------------------------------------------------------
# Secret redaction
# ---------------------------------------------------------------------------


def _secret_decision() -> TransferRoutingDecision:
    secret_text = (
        'postgres://user:supersecret@host/db password=topsecret '  # noqa: S105
        'Authorization: Bearer tok123'
    )
    evaluation = StrategyCandidateEvaluation(
        strategy=ExecutionStrategyKind.BQ_TO_PG_DIRECT_ARROW,
        route=TransferRouteKind.DIRECT_ARROW_STREAM,
        eligible=False,
        reasons=(f'failed {secret_text}',),
    )
    selected = StrategyCandidateEvaluation(
        strategy=ExecutionStrategyKind.SAME_CONNECTION_SQL,
        route=TransferRouteKind.SAME_ENGINE_SQL,
        eligible=True,
        reasons=(),
    )
    return TransferRoutingDecision(
        selected_strategy=ExecutionStrategyKind.SAME_CONNECTION_SQL,
        selected_route=TransferRouteKind.SAME_ENGINE_SQL,
        selected_staging_route=None,
        selection_reason=secret_text,
        will_move_data=False,
        dry_run=False,
        source_conn_id='pg_a',
        destination_conn_id='pg_b',
        source_engine=EngineKind.POSTGRES,
        destination_engine=EngineKind.POSTGRES,
        write_mode=WriteModeKind.APPEND,
        plan_decision=cast('Any', SimpleNamespace(to_dict=lambda: {'ok': True})),
        direct_arrow_readiness=None,
        evaluations=(evaluation, selected),
    )


def test_secret_redaction_in_decision_artifacts_and_planner_reason(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    secret_text = (
        'postgres://user:supersecret@host/db password=topsecret '  # noqa: S105
        'Authorization: Bearer tok123'
    )
    secret_fragments = (
        'supersecret',
        'topsecret',
        'tok123',
    )
    decision = _secret_decision()
    for text in (
        decision.explain(),
        decision.format_log_message(),
        repr(decision.to_dict()),
    ):
        assert '[REDACTED]' in text
        for secret in secret_fragments:
            assert secret not in text

    from airsql.planner import routing as routing_mod  # noqa: PLC0415

    inverse_routes = {
        strategy: route
        for route, strategies in routing_mod._ROUTE_STRATEGIES.items()
        for strategy in strategies
    }

    def _reject(strategy: ExecutionStrategyKind, route: TransferRouteKind) -> Any:
        def _eval(_ctx: Any) -> StrategyCandidateEvaluation:
            return StrategyCandidateEvaluation(
                strategy=strategy,
                route=route,
                eligible=False,
                reasons=(f'failed {secret_text}',),
            )

        return _eval

    mocked = {
        strategy: _reject(strategy, inverse_routes[strategy])
        for strategy in routing_mod._STRATEGY_EVALUATORS
    }
    monkeypatch.setattr(routing_mod, '_STRATEGY_EVALUATORS', mocked)
    request = _request(
        _pg('pg_a'),
        _bq('bq_a'),
        modes.Append(),
        staging_routes=(_pg_to_bq_staging('bq_a'),),
    )
    planned = plan_transfer_execution(request, PlannerPolicy())
    assert planned.selected_strategy is None
    assert planned.selection_reason
    for text in (
        planned.selection_reason,
        planned.explain(),
        planned.format_log_message(),
        repr(planned.to_dict()),
    ):
        assert '[REDACTED]' in text
        for secret in secret_fragments:
            assert secret not in text
    assert planned.evaluations
    for evaluation in planned.evaluations:
        assert evaluation.reasons
        for reason in evaluation.reasons:
            assert '[REDACTED]' in reason
            for secret in secret_fragments:
                assert secret not in reason


def test_real_operator_logs_redacted_routing_decision(
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    decision = _secret_decision()
    op = SQLToTableOperator(
        task_id='secret_decision_log',
        sql='SELECT 1',
        source_conn='pg_a',
        output_table=Table(conn_id='bq_a', table_name='ds.t'),
        dry_run_flag=True,
    )
    logger = logging.getLogger('airsql_test_operator_routing_decision')
    monkeypatch.setattr(SQLToTableOperator, 'log', property(lambda _self: logger))
    backends = {
        'pg_a': SimpleNamespace(dialect='postgres'),
        'bq_a': SimpleNamespace(dialect='bigquery'),
    }
    monkeypatch.setattr(op, '_resolve_conn_backend', backends.get)
    monkeypatch.setattr(op, 'plan_execution', lambda **_kw: decision)
    caplog.clear()
    with caplog.at_level(logging.INFO):
        assert op.execute({}) == 'ds.t'
    logged = [record for record in caplog.records if record.name == logger.name]
    assert logged
    joined = '\n'.join(record.getMessage() for record in logged)
    assert 'Execution strategy:' in joined
    assert '[REDACTED]' in joined
    for secret in ('supersecret', 'topsecret', 'tok123'):
        assert secret not in joined


def test_real_operator_logs_redacted_cleanup_warning(
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    from airsql.transfers import bigquery_postgres  # noqa: PLC0415

    secret_text = 'postgres://u:supersecret@h/db password=topsecret Bearer tok123'  # noqa: S105
    secret_fragments = ('supersecret', 'topsecret', 'tok123')

    class _FakeTransferOp:
        def __init__(self, **kwargs: Any) -> None:
            _ = kwargs
            self.last_summary = modes.OperationSummary(
                'bq_to_pg_direct_arrow', 0, 0, 0, 0.0, None, 'direct_arrow'
            )

        def execute(self, _context: Any) -> None:
            return None

    monkeypatch.setattr(
        bigquery_postgres, 'BigQueryToPostgresOperator', _FakeTransferOp
    )
    table_exists_calls: list[int] = []

    class _DstBk:
        dialect = 'postgres'

        def table_exists(self, _target: Table) -> bool:
            table_exists_calls.append(1)
            if len(table_exists_calls) == 1:
                return False
            raise RuntimeError(secret_text)

    src_bk = SimpleNamespace(dialect='bigquery')
    dst_bk = _DstBk()
    op = SQLToTableOperator(
        task_id='secret_cleanup_warning',
        sql='SELECT 1',
        source_conn='bq_src',
        output_table=Table(
            conn_id='pg_dst',
            table_name='public.dst',
            temporary=True,
            db_type='postgres',
        ),
        mode=modes.Append(),
    )
    monkeypatch.setattr(
        op,
        '_resolve_conn_backend',
        lambda cid: src_bk if cid == 'bq_src' else dst_bk,
    )
    monkeypatch.setattr(
        op,
        'plan_execution',
        lambda **_kw: _decision_for(
            ExecutionStrategyKind.BQ_TO_PG_DIRECT_ARROW,
            TransferRouteKind.DIRECT_ARROW_STREAM,
            source_engine=EngineKind.BIGQUERY,
            dest_engine=EngineKind.POSTGRES,
        ),
    )
    logger = logging.getLogger('airsql_test_operator_cleanup_warning')
    monkeypatch.setattr(SQLToTableOperator, 'log', property(lambda _self: logger))
    caplog.clear()
    with caplog.at_level(logging.WARNING):
        assert op.execute({}) == 'public.dst'
    logged = [record for record in caplog.records if record.name == logger.name]
    assert logged
    joined = '\n'.join(record.getMessage() for record in logged)
    assert 'Failed to check temp table existence' in joined
    assert '[REDACTED]' in joined
    for secret in secret_fragments:
        assert secret not in joined
    assert len(table_exists_calls) == 2


# ---------------------------------------------------------------------------
# Operator dispatch & cleanup
# ---------------------------------------------------------------------------


def _decision_for(
    strategy: ExecutionStrategyKind,
    route: TransferRouteKind,
    *,
    staging: StagingRoute | None = None,
    source_engine: EngineKind = EngineKind.POSTGRES,
    dest_engine: EngineKind = EngineKind.POSTGRES,
    dry_run: bool = False,
) -> TransferRoutingDecision:
    evaluation = StrategyCandidateEvaluation(
        strategy=strategy,
        route=route,
        eligible=True,
        staging_route=staging,
    )
    return TransferRoutingDecision(
        selected_strategy=strategy,
        selected_route=route,
        selected_staging_route=staging,
        selection_reason='test decision',
        will_move_data=not dry_run
        and strategy is not ExecutionStrategyKind.SAME_CONNECTION_SQL,
        dry_run=dry_run,
        source_conn_id='src',
        destination_conn_id='dst',
        source_engine=source_engine,
        destination_engine=dest_engine,
        write_mode=WriteModeKind.APPEND,
        plan_decision=cast('Any', None),
        direct_arrow_readiness=None,
        evaluations=(evaluation,),
    )


def _op_cross(
    *,
    source_conn: str = 'src',
    dest_conn: str = 'dst',
    mode: modes.WriteMode | None = None,
    staging_routes: tuple[StagingRoute, ...] = (),
    staging_path: str | None = None,
) -> SQLToTableOperator:
    return SQLToTableOperator(
        task_id='dispatch',
        sql='SELECT id, v FROM t',
        source_conn=source_conn,
        output_table=Table(conn_id=dest_conn, table_name='public.dst'),
        mode=modes.Append() if mode is None else mode,
        staging_routes=staging_routes,
        staging_path=staging_path,
    )


def test_dispatch_bq_to_pg_direct_and_gcs_staging(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from airsql.transfers import bigquery_postgres  # noqa: PLC0415

    calls: list[dict[str, Any]] = []

    class _FakeOp:
        def __init__(self, **kwargs: Any) -> None:
            calls.append(kwargs)
            self.last_summary = modes.OperationSummary(
                'bq_to_pg', 3, 3, 0, 0.0, None, kwargs['transfer_mode']
            )

        def execute(self, _context: Any) -> None:
            return None

    monkeypatch.setattr(
        bigquery_postgres, 'BigQueryToPostgresOperator', _FakeOp, raising=True
    )
    op = _op_cross(source_conn='bq_src', dest_conn='pg_dst')
    staging = _bq_to_pg_staging('bq_src')
    direct = _decision_for(
        ExecutionStrategyKind.BQ_TO_PG_DIRECT_ARROW,
        TransferRouteKind.DIRECT_ARROW_STREAM,
        source_engine=EngineKind.BIGQUERY,
        dest_engine=EngineKind.POSTGRES,
    )
    monkeypatch.setattr(op, 'plan_execution', lambda **_kw: direct)
    op._run_cross_conn_write(
        SimpleNamespace(dialect='bigquery'),  # ty: ignore[invalid-argument-type]
        SimpleNamespace(dialect='postgres'),  # ty: ignore[invalid-argument-type]
        Table(conn_id='pg_dst', table_name='public.dst'),
        Table(conn_id='pg_dst', table_name='public.dst'),
        modes.Append(),
        {},
        dry=False,
        ts=None,
        eff_contract=None,
        is_temp=False,
        existed_before=False,
        on_created=None,
    )
    assert calls
    assert calls[0]['transfer_mode'] == 'direct_arrow'

    gcs = _decision_for(
        ExecutionStrategyKind.BQ_TO_PG_GCS_STAGING,
        TransferRouteKind.STAGED_OBJECT_STORAGE,
        staging=staging,
        source_engine=EngineKind.BIGQUERY,
        dest_engine=EngineKind.POSTGRES,
    )
    op2 = _op_cross(
        source_conn='bq_src',
        dest_conn='pg_dst',
        staging_routes=(staging,),
        staging_path='gs://stage-bucket/pre',
    )
    monkeypatch.setattr(op2, 'plan_execution', lambda **_kw: gcs)
    op2._run_cross_conn_write(
        SimpleNamespace(dialect='bigquery'),  # ty: ignore[invalid-argument-type]
        SimpleNamespace(dialect='postgres'),  # ty: ignore[invalid-argument-type]
        Table(conn_id='pg_dst', table_name='public.dst'),
        Table(conn_id='pg_dst', table_name='public.dst'),
        modes.Append(),
        {},
        dry=False,
        ts=None,
        eff_contract=None,
        is_temp=False,
        existed_before=False,
        on_created=None,
    )
    assert calls[-1]['transfer_mode'] == 'gcs_staging'
    assert calls[-1]['gcs_bucket'] == 'stage-bucket'
    assert calls[-1]['gcs_temp_path'].startswith('pre/')


def test_dispatch_pg_to_bq_gcs_staging(monkeypatch: pytest.MonkeyPatch) -> None:
    from airsql.transfers import postgres_bigquery  # noqa: PLC0415

    calls: list[dict[str, Any]] = []
    executed: list[int] = []

    class _FakeOp:
        def __init__(self, **kwargs: Any) -> None:
            calls.append(kwargs)
            self.last_summary = None

        def execute(self, _context: Any) -> None:
            executed.append(1)

    monkeypatch.setattr(
        postgres_bigquery, 'PostgresToBigQueryOperator', _FakeOp, raising=True
    )
    staging = _pg_to_bq_staging('bq_dst')
    decision = _decision_for(
        ExecutionStrategyKind.PG_TO_BQ_GCS_STAGING,
        TransferRouteKind.STAGED_OBJECT_STORAGE,
        staging=staging,
        source_engine=EngineKind.POSTGRES,
        dest_engine=EngineKind.BIGQUERY,
    )
    op = _op_cross(
        source_conn='pg_src',
        dest_conn='bq_dst',
        staging_routes=(staging,),
        staging_path='gs://stage-bucket/pre',
    )
    monkeypatch.setattr(op, 'plan_execution', lambda **_kw: decision)

    class _Dst:
        dialect = 'bigquery'

        def table_exists(self, _target: Table) -> bool:
            return False

    op._run_cross_conn_write(
        SimpleNamespace(dialect='postgres'),  # ty: ignore[invalid-argument-type]
        cast('Any', _Dst()),
        Table(conn_id='bq_dst', table_name='ds.dst'),
        Table(conn_id='bq_dst', table_name='ds.dst'),
        modes.Append(),
        {},
        dry=False,
        ts=None,
        eff_contract=None,
        is_temp=False,
        existed_before=False,
        on_created=None,
    )
    assert executed == [1]
    assert calls[0]['gcs_bucket'] == 'stage-bucket'
    assert calls[0]['gcs_temp_path'].startswith('pre/')
    assert calls[0]['use_temp_file'] is False


def test_dispatch_bounded_generic(monkeypatch: pytest.MonkeyPatch) -> None:
    captured: list[dict[str, Any]] = []

    def fake_execute(*args: Any, **kwargs: Any) -> modes.OperationSummary:
        captured.append({'args': args, 'kwargs': kwargs})
        return modes.OperationSummary('append', 2, 2, 0, 0.0, None, 'bounded_generic')

    monkeypatch.setattr(
        _cross_conn, 'execute_cross_connection_write', fake_execute, raising=True
    )
    decision = _decision_for(
        ExecutionStrategyKind.BOUNDED_GENERIC,
        TransferRouteKind.BOUNDED_LOCAL_FALLBACK,
    )
    op = _op_cross()
    monkeypatch.setattr(op, 'plan_execution', lambda **_kw: decision)
    op._run_cross_conn_write(
        SimpleNamespace(dialect='postgres'),  # ty: ignore[invalid-argument-type]
        SimpleNamespace(dialect='postgres'),  # ty: ignore[invalid-argument-type]
        Table(conn_id='dst', table_name='public.dst'),
        Table(conn_id='dst', table_name='public.dst'),
        modes.Append(),
        {},
        dry=False,
        ts=None,
        eff_contract=None,
        is_temp=False,
        existed_before=False,
        on_created=None,
    )
    assert len(captured) == 1
    assert captured[0]['kwargs']['options'].batch_size == 50_000


class _RTConn:
    def __init__(self) -> None:
        self.executed: list[tuple[str, Any]] = []
        self.commits = 0
        self.rollbacks = 0
        self.copy_payloads: list[bytes] = []
        self.cursors: list[_RTCursor] = []

    def __enter__(self) -> _RTConn:
        return self

    def __exit__(self, *args: Any) -> None:
        return None

    def cursor(self, name: str | None = None) -> _RTCursor:
        cur = _RTCursor(self, name)
        self.cursors.append(cur)
        return cur

    def commit(self) -> None:
        self.commits += 1

    def rollback(self) -> None:
        self.rollbacks += 1


class _RTCursor:
    def __init__(self, conn: _RTConn, name: str | None) -> None:
        self.conn = conn
        self.name = name
        self.description = None
        self._rows: list[Any] = []
        self._idx = 0
        self.rowcount = 0

    def __enter__(self) -> _RTCursor:
        return self

    def __exit__(self, *args: Any) -> None:
        return None

    def execute(self, stmt: Any, params: Any = None) -> None:
        sql = str(stmt.as_string(None) if hasattr(stmt, 'as_string') else stmt)
        self.conn.executed.append((sql, params))
        text = sql.upper()
        if 'WHERE 1 = 0' in text:
            self.description = None
            self._rows = []
        elif text.startswith('SELECT ID'):
            self.description = [
                ('id', 20, None, None, None, None, None),
                ('v', 25, None, None, None, None, None),
            ]
            self._rows = [(1, 'one'), (2, 'two'), (3, 'three')]
            self._idx = 0
        else:
            self.description = None
            self._rows = []
        self.rowcount = len(self._rows)

    def fetchmany(self, size: int) -> list[Any]:
        chunk = self._rows[self._idx : self._idx + size]
        self._idx += len(chunk)
        return chunk

    def fetchall(self) -> list[Any]:
        return self._rows

    def copy(self, _stmt: Any) -> Any:
        conn = self.conn
        cursor = self
        self.rowcount = 0

        class _Copy:
            def __enter__(self) -> Any:
                return self

            def __exit__(self, *args: Any) -> None:
                return None

            def write(self, data: bytes) -> None:
                conn.copy_payloads.append(data)
                cursor.rowcount += data.count(b'\n')

        return _Copy()


class _RTBackend:
    dialect = 'postgres'

    def __init__(self, conn: _RTConn, *, exists: bool = False) -> None:
        self.conn = conn
        self.exists = exists

    def _get_hook(self) -> Any:
        conn = self.conn

        class _Hook:
            def get_conn(self) -> _RTConn:
                return conn

        return _Hook()

    @contextmanager
    def _cur(self, *, commit: bool = False) -> Any:
        with self.conn.cursor() as cur:
            try:
                yield cur
                if commit:
                    self.conn.commit()
            except BaseException:
                self.conn.rollback()
                raise

    def _apply_timeouts(self, _cur: Any) -> None:
        return None

    def _exists(self, _cur: Any, _target: Table) -> bool:
        return self.exists

    def _schema(self, _cur: Any, _target: Table) -> dict[str, str]:
        return {}


def test_dispatch_object_storage_real_parquet_roundtrip_and_cleanup(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    src_conn, dst_conn = _RTConn(), _RTConn()
    src, dst = _RTBackend(src_conn), _RTBackend(dst_conn, exists=False)

    op = _op_cross(
        source_conn='pg_src',
        dest_conn='pg_dst',
        staging_path=f'file://{tmp_path}/stage',
    )
    routes, _, _ = op._staging_routes_and_prefix()
    staging = routes[0]
    decision = _decision_for(
        ExecutionStrategyKind.OBJECT_STORAGE_STAGED,
        TransferRouteKind.STAGED_OBJECT_STORAGE,
        staging=staging,
    )
    monkeypatch.setattr(op, 'plan_execution', lambda **_kw: decision)
    monkeypatch.setattr(
        op,
        '_resolve_conn_backend',
        lambda cid: cast('Any', src) if cid == 'pg_src' else cast('Any', dst),
    )
    seen_during_load: list[list[Path]] = []
    orig_load = _file_io.load_parquet_to_table

    def spy_load(*args: Any, **kwargs: Any) -> Any:
        before = list((tmp_path / 'stage').rglob('*.parquet'))
        assert before
        seen_during_load.append(before)
        result = orig_load(*args, **kwargs)
        after = list((tmp_path / 'stage').rglob('*.parquet'))
        assert after
        return result

    monkeypatch.setattr(_file_io, 'load_parquet_to_table', spy_load)
    result = op.execute({})
    assert result == 'public.dst'
    assert seen_during_load
    assert all(files for files in seen_during_load)
    assert op.last_summary is not None
    assert op.last_summary.rows_extracted == 3
    assert op.last_summary.rows_loaded == 3
    assert dst_conn.copy_payloads
    combined = b''.join(dst_conn.copy_payloads).decode()
    assert 'one' in combined
    assert 'three' in combined
    leftovers = list(tmp_path.rglob('*.parquet'))
    assert leftovers == []


def test_dispatch_object_storage_load_failure_cleans_temp_file(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    src_conn, dst_conn = _RTConn(), _RTConn()
    src, dst = _RTBackend(src_conn), _RTBackend(dst_conn)
    op = _op_cross(
        source_conn='pg_src',
        dest_conn='pg_dst',
        staging_path=f'file://{tmp_path}/stage',
    )
    routes, _, _ = op._staging_routes_and_prefix()
    staging = routes[0]
    decision = _decision_for(
        ExecutionStrategyKind.OBJECT_STORAGE_STAGED,
        TransferRouteKind.STAGED_OBJECT_STORAGE,
        staging=staging,
    )
    monkeypatch.setattr(op, 'plan_execution', lambda **_kw: decision)
    monkeypatch.setattr(
        op,
        '_resolve_conn_backend',
        lambda cid: cast('Any', src) if cid == 'pg_src' else cast('Any', dst),
    )

    calls: list[int] = []
    seen_during_load: list[list[Path]] = []

    def boom_load(*_args: Any, **_kwargs: Any) -> Any:
        files = list((tmp_path / 'stage').rglob('*.parquet'))
        assert files
        seen_during_load.append(files)
        calls.append(1)
        raise RuntimeError('load failed')

    monkeypatch.setattr(_file_io, 'load_parquet_to_table', boom_load)
    with pytest.raises(RuntimeError, match='load failed'):
        op.execute({})
    assert calls == [1]
    assert seen_during_load
    assert all(seen_during_load)
    assert list(tmp_path.rglob('*.parquet')) == []


def test_dry_run_operator_never_moves_data(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from airsql.transfers import bigquery_postgres, postgres_bigquery  # noqa: PLC0415

    def explode(*_args: Any, **_kwargs: Any) -> Any:
        raise AssertionError('dispatch must not occur on dry run')

    monkeypatch.setattr(
        bigquery_postgres, 'BigQueryToPostgresOperator', explode, raising=True
    )
    monkeypatch.setattr(
        postgres_bigquery, 'PostgresToBigQueryOperator', explode, raising=True
    )
    decision = _decision_for(
        ExecutionStrategyKind.PG_TO_BQ_GCS_STAGING,
        TransferRouteKind.STAGED_OBJECT_STORAGE,
        staging=_pg_to_bq_staging('bq_dst'),
        source_engine=EngineKind.POSTGRES,
        dest_engine=EngineKind.BIGQUERY,
        dry_run=True,
    )
    op = _op_cross(source_conn='pg_src', dest_conn='bq_dst')
    monkeypatch.setattr(op, 'plan_execution', lambda **_kw: decision)
    summary = op._run_cross_conn_write(
        SimpleNamespace(dialect='postgres'),  # ty: ignore[invalid-argument-type]
        SimpleNamespace(dialect='bigquery', table_exists=lambda _t: False),  # ty: ignore[invalid-argument-type]
        Table(conn_id='bq_dst', table_name='ds.dst'),
        Table(conn_id='bq_dst', table_name='ds.dst'),
        modes.Append(),
        {},
        dry=True,
        ts=None,
        eff_contract=None,
        is_temp=False,
        existed_before=False,
        on_created=None,
    )
    assert summary.dry_run is True
    assert summary.rows_extracted == 0
    assert summary.rows_loaded == 0


def test_same_connection_planner_exception_is_debug_logged() -> None:
    executed: list[int] = []

    class _SameBackend:
        dialect = 'postgres'

        def execute_sql_to_table(self, *args: Any, **kwargs: Any) -> Any:
            _ = args, kwargs
            executed.append(1)
            return modes.OperationSummary('append', 1, 1, 0, 0.0, None, 'sql')

    dst = Table(conn_id='pg_same', table_name='public.dst')
    op = SQLToTableOperator(
        task_id='same_resilient',
        sql='SELECT 1',
        source_conn='pg_same',
        output_table=dst,
        mode=modes.Append(),
    )

    def broken_plan(**_kwargs: Any) -> Any:
        raise RuntimeError('planner exploded')

    op.plan_execution = broken_plan  # type: ignore[method-assign]
    backend = _SameBackend()

    class _Log:
        def __init__(self) -> None:
            self.debug_messages: list[str] = []
            self.info_messages: list[str] = []

        def debug(self, msg: Any, *args: Any, **_kwargs: Any) -> None:
            self.debug_messages.append(str(msg) % args if args else str(msg))

        def info(self, msg: Any, *args: Any, **_kwargs: Any) -> None:
            self.info_messages.append(str(msg) % args if args else str(msg))

        def warning(self, msg: Any, *args: Any, **_kwargs: Any) -> None:
            _ = msg, args

    log = _Log()
    monkeypatch = pytest.MonkeyPatch()
    monkeypatch.setattr(type(op), 'log', property(lambda _self: log))
    try:
        result = op._run_sync_write(
            cast('Any', backend),
            cast('Any', backend),
            dst,
            modes.Append(),
            {},
            dry=False,
        )
    finally:
        monkeypatch.undo()
    assert result == str(dst)
    assert executed == [1]
    assert any(
        'Same-connection routing decision unavailable' in msg
        for msg in log.debug_messages
    )


def test_decorator_reader_safe_and_guard() -> None:
    out = Table(conn_id='pg', table_name='public.dst')

    with pytest.raises(ValueError, match='only valid when method='):
        decorators.sql.replace(
            out,
            source_conn='pg',
            method='replace',
            writer_lock='serialize',
            allow_empty_snapshot=False,
        )
    with pytest.raises(ValueError, match='only valid when method='):
        decorators.sql.replace(
            out,
            source_conn='pg',
            method='truncate',
            writer_lock='fail_fast',
        )
    with DAG(
        dag_id='deco_reader_safe',
        schedule=None,
        start_date=datetime(2025, 1, 1),  # noqa: DTZ001
    ):

        @decorators.sql.replace(
            out,
            source_conn='pg',
            method='reader_safe',
            writer_lock='fail_fast',
            allow_empty_snapshot=False,
            batch_size=777,
            estimated_rows=12,
            estimated_bytes=345,
        )
        def fn() -> str:
            return 'SELECT 1'

        op = cast('Any', fn()).operator

    assert isinstance(op.mode, modes.Replace)
    assert op.mode.reader_safe is True
    assert op.mode.writer_lock == 'fail_fast'
    assert op.mode.allow_empty_snapshot is False
    assert getattr(op, 'batch_size', None) == 777
    assert getattr(op, 'estimated_rows', None) == 12
    assert getattr(op, 'estimated_bytes', None) == 345


# ---------------------------------------------------------------------------
# 0.19.1 regression parity (1edd245)
# ---------------------------------------------------------------------------


def test_pg_to_bq_type_map_keeps_int8_timestamp_and_accepted_types() -> None:
    from airsql.transfers._common import PG_TO_BQ_TYPE_MAP  # noqa: PLC0415

    accepted = {
        'INTEGER',
        'TIMESTAMP',
        'FLOAT64',
        'NUMERIC',
        'BOOLEAN',
        'DATE',
        'TIME',
        'JSON',
        'BYTES',
        'STRING',
    }
    assert PG_TO_BQ_TYPE_MAP['int8'] == 'INTEGER'
    assert PG_TO_BQ_TYPE_MAP['bigint'] == 'INTEGER'
    assert PG_TO_BQ_TYPE_MAP['timestamp'] == 'TIMESTAMP'
    for pg_type, bq_type in PG_TO_BQ_TYPE_MAP.items():
        assert bq_type in accepted, (pg_type, bq_type)


def test_direct_blobwriter_pg_to_bq_uses_no_local_temp_files(  # noqa: C901
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from airsql.transfers import _pg_copy, postgres_bigquery  # noqa: PLC0415

    op = postgres_bigquery.PostgresToBigQueryOperator(
        task_id='direct_blob',
        postgres_conn_id='pg_src',
        gcp_conn_id='bq_dst',
        sql='SELECT 1 AS id',
        destination_project_dataset_table='proj.ds.dst',
        gcs_bucket='stage-bucket',
        use_temp_file=False,
        check_source_exists=False,
        emit_asset=False,
    )
    assert op.use_temp_file is False
    extract = op._extract_kwargs('obj.csv', 'schema.json')
    assert extract['use_temp_file'] is False

    def forbid_replace(*_a: Any, **_k: Any) -> Any:
        raise AssertionError('local temp file write not allowed')

    monkeypatch.setattr(_pg_copy.tempfile, 'NamedTemporaryFile', forbid_replace)
    monkeypatch.setattr(_pg_copy.tempfile, 'mkstemp', forbid_replace)
    monkeypatch.setattr(_pg_copy.tempfile, 'TemporaryDirectory', forbid_replace)

    import io  # noqa: PLC0415

    class _Stream(io.BytesIO):
        def __init__(self) -> None:
            super().__init__()
            self.saved = b''

        def close(self) -> None:
            self.saved = self.getvalue()
            super().close()

    stream = _Stream()

    class _Blob:
        generation = 7

        def open(self, mode: str, **_kwargs: Any) -> Any:
            assert 'w' in mode
            return stream

        def upload_from_filename(self, *_a: Any, **_k: Any) -> None:
            raise AssertionError('streaming path must not upload a local filename')

    class _Bucket:
        def blob(self, _name: str) -> _Blob:
            return _Blob()

    class _Client:
        def bucket(self, _name: str) -> _Bucket:
            return _Bucket()

    class _Hook:
        def get_conn(self) -> _Client:
            return _Client()

        def upload(self, **_kwargs: Any) -> None:
            return None

        def download_as_bytes(self, **_kwargs: Any) -> bytes:
            return b''

        def delete(self, **_kwargs: Any) -> None:
            return None

    receipt: dict[str, object] = {}
    with _pg_copy._open_gcs(
        cast('Any', _Hook()), 'stage-bucket', 'obj.csv', 'wb', receipt=receipt
    ) as fh:
        fh.write(b'id\n1\n')
    assert stream.saved == b'id\n1\n'
    assert receipt.get('obj.csv') == 7


def test_named_column_pg_append_preserves_bigserial_defaults(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    dst, conn = _target_pg({'id': 'bigint', 'v': 'text'})
    conn.publish_rowcount = 2
    src, _src_conn = _pg_source([('a',), ('b',)], [('v', _PG_TEXT)])
    assert isinstance(conn, _TrackingPGConn)

    op = SQLToTableOperator(
        task_id='named_append',
        sql='SELECT v FROM t',
        source_conn='pg_src',
        output_table=Table(conn_id='pg_dst', table_name='public.dst'),
        mode=modes.Append(),
    )
    decision = _decision_for(
        ExecutionStrategyKind.BOUNDED_GENERIC,
        TransferRouteKind.BOUNDED_LOCAL_FALLBACK,
    )
    monkeypatch.setattr(op, 'plan_execution', lambda **_kw: decision)
    summary = op._run_cross_conn_write(
        cast('Any', src),
        cast('Any', dst),
        Table(conn_id='pg_dst', table_name='public.dst'),
        Table(conn_id='pg_dst', table_name='public.dst'),
        modes.Append(),
        {},
        dry=False,
        ts=None,
        eff_contract=None,
        is_temp=False,
        existed_before=True,
        on_created=None,
    )
    assert summary.rows_loaded == 2
    statements = [s for s, _ in conn.executed]
    assert any('INSERT INTO "public"."dst" ("v")' in s for s in statements)
    assert not any('DROP TABLE' in s for s in statements)
    assert not any('TRUNCATE' in s for s in statements)
    assert not any('DROP COLUMN' in s for s in statements)
    assert not any('ALTER TABLE "public"."dst" DROP' in s for s in statements)
    payload = b''.join(conn.copy_in_data).decode()
    assert 'a' in payload
    assert 'b' in payload


class _GenGCSWriteStream(io.BytesIO):
    def __init__(self, hook: _GenGCSHook, bkt: str, obj: str) -> None:
        super().__init__()
        self._hook, self._bkt, self._obj = hook, bkt, obj

    def close(self) -> None:
        if not self.closed:
            self._hook._put(self._bkt, self._obj, self.getvalue())
        super().close()


class _GenGCSBlob:
    def __init__(self, hook: _GenGCSHook, bkt: str, obj: str) -> None:
        self._hook, self._bkt, self._obj = hook, bkt, obj
        self._generation: int | None = None

    @property
    def generation(self) -> int | None:
        return self._generation

    def reload(self) -> None:
        key = (self._bkt, self._obj)
        if key not in self._hook.store:
            raise FileNotFoundError(f'gs://{self._bkt}/{self._obj}')
        self._generation = self._hook.generations.get(key)

    def open(
        self, mode: str = 'rb', if_generation_match: int | None = None
    ) -> io.IOBase:
        key = (self._bkt, self._obj)
        if 'r' in mode:
            if key not in self._hook.store:
                raise FileNotFoundError(f'gs://{self._bkt}/{self._obj}')
            self._generation = self._hook.generations.get(key)
            return io.BytesIO(self._hook.store[key])
        if if_generation_match == 0 and key in self._hook.store:
            raise FileExistsError(f'gs://{self._bkt}/{self._obj}')
        return _GenGCSWriteStream(self._hook, self._bkt, self._obj)

    def upload_from_file(
        self,
        file_obj: Any,
        content_type: str | None = None,
        if_generation_match: int | None = None,
    ) -> int:
        _ = content_type
        key = (self._bkt, self._obj)
        if if_generation_match == 0 and key in self._hook.store:
            raise FileExistsError(f'gs://{self._bkt}/{self._obj}')
        raw = file_obj.read()
        self._generation = self._hook._put(self._bkt, self._obj, raw)
        return self._generation

    def delete(self, if_generation_match: int | None = None) -> None:
        key = (self._bkt, self._obj)
        if key not in self._hook.store:
            raise FileNotFoundError(f'gs://{self._bkt}/{self._obj}')
        current = self._hook.generations.get(key)
        if if_generation_match is not None and if_generation_match != current:
            raise RuntimeError(
                f'generation mismatch: {if_generation_match} != {current}'
            )
        self._hook.deleted.append((self._bkt, self._obj, if_generation_match))
        self._hook.store.pop(key)
        self._hook.generations.pop(key, None)


class _GenGCSBucket:
    def __init__(self, hook: _GenGCSHook, name: str) -> None:
        self._hook, self.name = hook, name

    def blob(self, obj: str) -> _GenGCSBlob:
        return _GenGCSBlob(self._hook, self.name, obj)

    def get_blob(self, obj: str) -> _GenGCSBlob | None:
        key = (self.name, obj)
        if key not in self._hook.store:
            return None
        blob = _GenGCSBlob(self._hook, self.name, obj)
        blob._generation = self._hook.generations.get(key)
        return blob


class _GenGCSConn:
    def __init__(self, hook: _GenGCSHook) -> None:
        self._hook = hook

    def bucket(self, name: str) -> _GenGCSBucket:
        return _GenGCSBucket(self._hook, name)


class _GenGCSHook:
    def __init__(self, gcp_conn_id: str = 'google_cloud_default') -> None:
        self.gcp_conn_id = gcp_conn_id
        self.store: dict[tuple[str, str], bytes] = {}
        self.generations: dict[tuple[str, str], int] = {}
        self.deleted: list[tuple[str, str, int | None]] = []
        self._next_gen = 1

    def _put(self, bkt: str, obj: str, raw: bytes) -> int:
        key = (bkt, obj)
        gen = self._next_gen
        self._next_gen += 1
        self.store[key] = raw
        self.generations[key] = gen
        return gen

    def get_conn(self) -> _GenGCSConn:
        return _GenGCSConn(self)

    def list(self, bucket_name: str, prefix: str = '') -> builtins.list[str]:
        return sorted(
            obj
            for (bkt, obj) in self.store
            if bkt == bucket_name and obj.startswith(prefix)
        )

    def exists(self, bucket_name: str, object_name: str) -> bool:
        return (bucket_name, object_name) in self.store

    def get_size(self, bucket_name: str, object_name: str) -> int:
        return len(self.store.get((bucket_name, object_name), b''))

    def upload(
        self,
        bucket_name: str,
        object_name: str,
        data: bytes | None = None,
        mime_type: str | None = None,
        **_kwargs: Any,
    ) -> None:
        _ = mime_type
        self._put(bucket_name, object_name, bytes(data or b''))


def _pg_export_handler(sql: str, _params: Any) -> dict[str, Any]:
    if 'LIMIT 0' in sql:
        return {'description': _pg_desc(('id', 23), ('v', 25)), 'rows': []}
    if 'FROM pg_type' in sql:
        return {
            'rows': [
                (23, 'int4', None, 'b'),
                (25, 'text', None, 'b'),
            ]
        }
    return {'rows': []}


def _run_pg_to_bq_flow(
    monkeypatch: pytest.MonkeyPatch,
    *,
    routed: bool,
    attempts: int = 1,
    forbid_tempfile: bool = False,
    append_operator: bool = False,
) -> dict[str, Any]:
    from airsql.transfers import postgres_bigquery as pb  # noqa: PLC0415

    pg_conn = FakePGConn(_pg_export_handler)
    gcs_hook = _GenGCSHook()
    bq_client = FakeBQClient()
    bq_hook = FakeBigQueryHook(client=bq_client)
    loads: list[Any] = []

    class _StubGCSToBigQuery:
        def __init__(self, **kwargs: Any) -> None:
            self.kwargs = kwargs

        def execute(self, context: Any) -> None:
            _ = context
            bkt = self.kwargs['bucket']
            obj = self.kwargs['source_objects'][0]
            sch = self.kwargs.get('schema_object')
            self.data = gcs_hook.store[(bkt, obj)]
            self.schema = json.loads(gcs_hook.store[(bkt, sch)]) if sch else None
            self.generations = dict(gcs_hook.generations)
            loads.append(self)

    monkeypatch.setattr(
        pb,
        'gcs_to_bigquery',
        SimpleNamespace(GCSToBigQueryOperator=_StubGCSToBigQuery),
        raising=False,
    )
    monkeypatch.setattr(
        _pg_copy,
        'PostgresHook',
        lambda **kw: FakePostgresHook(kw.get('postgres_conn_id', 'pg_src'), pg_conn),
    )
    monkeypatch.setattr(_pg_copy, 'GCSHook', lambda **_kw: gcs_hook)
    monkeypatch.setattr(cmn, 'GCSHook', lambda **_kw: gcs_hook)
    monkeypatch.setattr(cmn, 'BigQueryHook', lambda **_kw: bq_hook)

    if routed:
        if append_operator:
            op: Any = SQLAppendOperator(
                task_id='append_stream',
                sql='SELECT id, v FROM t',
                source_conn='pg_src',
                output_table=Table(conn_id='bq_dst', table_name='test-project.ds.dst'),
                staging_routes=(_pg_to_bq_staging('bq_dst'),),
            )
        else:
            op = SQLToTableOperator(
                task_id='pg_to_bq_routed',
                sql='SELECT id, v FROM t',
                source_conn='pg_src',
                output_table=Table(conn_id='bq_dst', table_name='test-project.ds.dst'),
                mode=modes.Append(),
                staging_routes=(_pg_to_bq_staging('bq_dst'),),
            )
        src_bk = SimpleNamespace(dialect='postgres')
        dst_bk = SimpleNamespace(dialect='bigquery')
        monkeypatch.setattr(
            op,
            '_resolve_conn_backend',
            lambda cid: src_bk if cid == 'pg_src' else dst_bk,
        )
        decision = _decision_for(
            ExecutionStrategyKind.PG_TO_BQ_GCS_STAGING,
            TransferRouteKind.STAGED_OBJECT_STORAGE,
            staging=_pg_to_bq_staging('bq_dst'),
            source_engine=EngineKind.POSTGRES,
            dest_engine=EngineKind.BIGQUERY,
        )
        monkeypatch.setattr(op, 'plan_execution', lambda **_kw: decision)
    else:
        op = pb.PostgresToBigQueryOperator(
            task_id='pg_to_bq_explicit',
            postgres_conn_id='pg_src',
            gcp_conn_id='bq_dst',
            sql='SELECT id, v FROM t',
            destination_project_dataset_table='test-project.ds.dst',
            gcs_bucket='stage-bucket',
            write_disposition='WRITE_APPEND',
            use_temp_file=False,
            cleanup_temp_files=True,
            check_source_exists=False,
            create_if_empty=True,
            emit_asset=False,
        )

    temp_calls: list[str] = []
    if forbid_tempfile:

        def _forbid(name: str) -> Any:
            def _fn(*_args: Any, **_kwargs: Any) -> Any:
                temp_calls.append(name)
                raise AssertionError(f'local temp file created via {name}')

            return _fn

        for name in (
            'NamedTemporaryFile',
            'TemporaryFile',
            'SpooledTemporaryFile',
        ):
            monkeypatch.setattr(tempfile, name, _forbid(name))

    snapshots: list[dict[str, Any]] = []
    for _attempt in range(attempts):
        pg_conn.copy_out_chunks = [b'id,v\n', b'1,one\n2,two\n']
        pg_conn.copy_out_rowcount = 2
        pg_conn.copy_statements.clear()
        before_loads = len(loads)
        before_deleted = len(gcs_hook.deleted)
        result = op.execute({})
        assert len(loads) == before_loads + 1
        stub = loads[-1]
        deleted_now = gcs_hook.deleted[before_deleted:]
        matched = all(
            gen == stub.generations.get((bkt, obj)) for bkt, obj, gen in deleted_now
        )
        snapshots.append({
            'result': result,
            'payload': stub.data,
            'schema': stub.schema,
            'write_disposition': stub.kwargs.get('write_disposition'),
            'source_format': stub.kwargs.get('source_format'),
            'skip_leading_rows': stub.kwargs.get('skip_leading_rows'),
            'schema_object': stub.kwargs.get('schema_object') is not None,
            'store_after': dict(gcs_hook.store),
            'deleted': sorted(
                (bkt, obj.rsplit('/', 1)[-1], gen) for bkt, obj, gen in deleted_now
            ),
            'deleted_generations_match': matched,
            'deleted_count': len(deleted_now),
            'captured_generation_count': len(stub.generations),
        })
    return {'snapshots': snapshots, 'temp_calls': temp_calls}


def _run_bq_to_pg_failure(
    monkeypatch: pytest.MonkeyPatch, *, routed: bool
) -> dict[str, Any]:
    from airsql.transfers import bigquery_postgres as bp  # noqa: PLC0415

    gcs_hook = _GenGCSHook()
    pg_conn = FakePGConn()
    bq_client = FakeBQClient()
    bq_client.default_schema = [bq.SchemaField('id', 'INT64')]
    bq_hook = FakeBigQueryHook(client=bq_client)
    exported: list[tuple[str, str, int]] = []

    class _FakeInsertJob:
        def __init__(self, **kwargs: Any) -> None:
            self.configuration = kwargs['configuration']
            self.gcp_conn_id = kwargs.get('gcp_conn_id')

        def execute(self, _context: Any) -> None:
            q = self.configuration['query']['query']
            uri = q.split("uri='", 1)[1].split("'", 1)[0]
            bkt, path = uri.removeprefix('gs://').split('/', 1)
            obj = path.replace('*', '000000000000')
            gen = gcs_hook._put(bkt, obj, b'not a valid parquet file')
            exported.append((uri, obj, gen))

    monkeypatch.setattr(bp, 'BigQueryInsertJobOperator', _FakeInsertJob)
    monkeypatch.setattr(
        _pg_copy,
        'PostgresHook',
        lambda **kw: FakePostgresHook(kw.get('postgres_conn_id', 'pg_dst'), pg_conn),
    )
    monkeypatch.setattr(_pg_copy, 'GCSHook', lambda **_kw: gcs_hook)
    monkeypatch.setattr(cmn, 'GCSHook', lambda **_kw: gcs_hook)
    monkeypatch.setattr(cmn, 'BigQueryHook', lambda **_kw: bq_hook)

    if routed:
        op: Any = SQLToTableOperator(
            task_id='routed_bq_pg_fail',
            sql='SELECT id FROM proj.ds.src',
            source_conn='bq_src',
            output_table=Table(conn_id='pg_dst', table_name='public.dst'),
            mode=modes.Append(),
            staging_routes=(_bq_to_pg_staging('bq_src'),),
        )
        src_bk = SimpleNamespace(dialect='bigquery')
        dst_bk = SimpleNamespace(dialect='postgres')
        monkeypatch.setattr(
            op,
            '_resolve_conn_backend',
            lambda cid: src_bk if cid == 'bq_src' else dst_bk,
        )
        decision = _decision_for(
            ExecutionStrategyKind.BQ_TO_PG_GCS_STAGING,
            TransferRouteKind.STAGED_OBJECT_STORAGE,
            staging=_bq_to_pg_staging('bq_src'),
            source_engine=EngineKind.BIGQUERY,
            dest_engine=EngineKind.POSTGRES,
        )
        monkeypatch.setattr(op, 'plan_execution', lambda **_kw: decision)
    else:
        op = bp.BigQueryToPostgresOperator(
            task_id='routed_bq_pg_fail__transfer',
            transfer_mode='gcs_staging',
            sql='SELECT id FROM proj.ds.src',
            postgres_conn_id='pg_dst',
            gcp_conn_id='bq_src',
            destination_table='public.dst',
            gcs_bucket='stage-bucket',
            check_source_exists=False,
            emit_asset=False,
            replace=False,
            create_if_missing=True,
            create_if_empty=True,
            cleanup_temp_files=True,
        )
    with pytest.raises(Exception) as excinfo:
        op.execute({})
    assert exported
    uri, obj, gen = exported[-1]
    return {
        'exc_type': type(excinfo.value).__name__,
        'exported_uri_prefix': uri.split('stage-bucket/', 1)[0] + 'stage-bucket',
        'exported_basename': obj.rsplit('/', 1)[-1],
        'store_after': dict(gcs_hook.store),
        'deleted': [(bkt, o.rsplit('/', 1)[-1], g) for bkt, o, g in gcs_hook.deleted],
        'deleted_gen_matches_export': bool(gcs_hook.deleted)
        and all(g == gen for _b, _o, g in gcs_hook.deleted),
    }


def test_pg_to_bq_operator_end_to_end_parity(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    routed = _run_pg_to_bq_flow(monkeypatch, routed=True, attempts=2)
    explicit = _run_pg_to_bq_flow(monkeypatch, routed=False, attempts=2)
    assert routed['temp_calls'] == []
    assert explicit['temp_calls'] == []
    assert len(routed['snapshots']) == len(explicit['snapshots']) == 2
    assert routed['snapshots'] == explicit['snapshots']
    for snapshot in routed['snapshots']:
        assert snapshot['result'] == 'test-project.ds.dst'
        assert snapshot['write_disposition'] == 'WRITE_APPEND'
        assert snapshot['source_format'] == 'CSV'
        assert snapshot['skip_leading_rows'] == 1
        assert snapshot['schema_object'] is True
        assert snapshot['schema'] == [
            {'name': 'id', 'type': 'INTEGER', 'mode': 'NULLABLE'},
            {'name': 'v', 'type': 'STRING', 'mode': 'NULLABLE'},
        ]
        assert b'id,v' in snapshot['payload']
        assert b'1,one' in snapshot['payload']
        assert b'2,two' in snapshot['payload']
        assert snapshot['store_after'] == {}
        assert snapshot['deleted_count'] == 2
        assert snapshot['captured_generation_count'] == 2
        assert snapshot['deleted_generations_match'] is True
        assert all(gen is not None for _b, _o, gen in snapshot['deleted'])


def test_sql_append_operator_pg_to_bq_direct_stream_no_temp_file(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    result = _run_pg_to_bq_flow(
        monkeypatch,
        routed=True,
        append_operator=True,
        forbid_tempfile=True,
    )
    assert result['temp_calls'] == []
    assert len(result['snapshots']) == 1
    snapshot = result['snapshots'][0]
    assert snapshot['result'] == 'test-project.ds.dst'
    assert snapshot['payload'] == b'id,v\n1,one\n2,two\n'
    assert snapshot['schema'] == [
        {'name': 'id', 'type': 'INTEGER', 'mode': 'NULLABLE'},
        {'name': 'v', 'type': 'STRING', 'mode': 'NULLABLE'},
    ]
    assert snapshot['store_after'] == {}
    assert snapshot['deleted_count'] == 2
    assert snapshot['deleted_generations_match'] is True
    assert all(gen is not None for _b, _o, gen in snapshot['deleted'])


def test_bq_to_pg_gcs_staging_failure_cleanup_parity(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    routed = _run_bq_to_pg_failure(monkeypatch, routed=True)
    explicit = _run_bq_to_pg_failure(monkeypatch, routed=False)
    assert routed == explicit
    assert routed['exported_basename'].endswith('.parquet')
    assert routed['exported_uri_prefix'] == 'gs://stage-bucket'
    assert routed['store_after'] == {}
    assert len(routed['deleted']) == 1
    assert routed['deleted'][0][2] is not None
    assert routed['deleted_gen_matches_export'] is True


# ---------------------------------------------------------------------------
# Stage 3 Slice 3B: alloydb_sync routing (#93) & BigLake export guards (#92)
# ---------------------------------------------------------------------------


def test_alloydb_sync_route_profiles_opt_in_only() -> None:
    assert len(TRANSFER_ROUTE_PROFILES) == 4
    default_profiles = get_transfer_route_profiles('bigquery', 'alloydb')
    assert len(default_profiles) == 2
    assert {p.route for p in default_profiles} == {
        TransferRouteKind.DIRECT_ARROW_STREAM,
        TransferRouteKind.STAGED_OBJECT_STORAGE,
    }
    assert ALLOYDB_SYNC_ROUTE_PROFILE.route is TransferRouteKind.ALLOYDB_SYNC

    explicit_route = get_transfer_route_profiles(
        'bigquery', 'alloydb', route='alloydb_sync'
    )
    assert explicit_route == (ALLOYDB_SYNC_ROUTE_PROFILE,)

    with_opt_in = get_transfer_route_profiles(
        'bigquery', 'alloydb', include_opt_in=True
    )
    assert len(with_opt_in) == 3
    assert ALLOYDB_SYNC_ROUTE_PROFILE in with_opt_in


def test_alloydb_sync_routing_opt_in_and_reader_safe_guard() -> None:
    bq_src = _bq('bq_src')
    alloy_dst = _endpoint(EngineKind.ALLOYDB, 'alloy_dst')

    default_decision = _plan(_request(bq_src, alloy_dst, modes.Append()))
    assert all(
        ev.strategy is not ExecutionStrategyKind.ALLOYDB_SYNC
        for ev in default_decision.evaluations
    )

    opt_in_policy = PlannerPolicy(
        allow_alloydb_sync=True,
        preferred_routes=(TransferRouteKind.ALLOYDB_SYNC,),
    )
    append_decision = _plan(
        _request(bq_src, alloy_dst, modes.Append()),
        opt_in_policy,
    )
    assert append_decision.selected_strategy is ExecutionStrategyKind.ALLOYDB_SYNC

    replace_unsafe = _plan(
        _request(bq_src, alloy_dst, modes.Replace(reader_safe=False)),
        opt_in_policy,
    )
    assert replace_unsafe.selected_strategy is ExecutionStrategyKind.ALLOYDB_SYNC

    safe_modes: tuple[Any, ...] = (
        modes.Replace(reader_safe=True),
        modes.LoadReaderSafeReplace(),
    )
    for safe_mode in safe_modes:
        safe_decision = _plan(
            TransferRoutingRequest(
                source=bq_src,
                destination=alloy_dst,
                write_mode=safe_mode,
            ),
            opt_in_policy,
        )
        assert safe_decision.selected_strategy is None
        sync_eval = _eval(safe_decision, ExecutionStrategyKind.ALLOYDB_SYNC)
        assert sync_eval.eligible is False
        assert any(
            'drops and recreates' in reason and '#77' in reason
            for reason in sync_eval.reasons
        )


def test_alloydb_sync_rejected_falls_back_to_safe_arrow_or_staging() -> None:
    bq_src = _bq('bq_src')
    alloy_dst = _endpoint(EngineKind.ALLOYDB, 'alloy_dst')
    policy = PlannerPolicy(
        allow_alloydb_sync=True,
        preferred_routes=(
            TransferRouteKind.ALLOYDB_SYNC,
            TransferRouteKind.DIRECT_ARROW_STREAM,
            TransferRouteKind.STAGED_OBJECT_STORAGE,
        ),
    )
    req = _request(
        bq_src,
        alloy_dst,
        modes.Replace(reader_safe=True),
        staging_routes=(_bq_to_pg_staging('bq_src'),),
    )
    arrow_decision = _plan(req, policy)
    assert _eval(arrow_decision, ExecutionStrategyKind.ALLOYDB_SYNC).eligible is False
    assert (
        arrow_decision.selected_strategy is ExecutionStrategyKind.BQ_TO_PG_DIRECT_ARROW
    )

    staging_decision = _plan(req, policy, module_checker=_arrow_missing)
    assert _eval(staging_decision, ExecutionStrategyKind.ALLOYDB_SYNC).eligible is False
    assert (
        staging_decision.selected_strategy is ExecutionStrategyKind.BQ_TO_PG_GCS_STAGING
    )


def test_alloydb_sync_rejects_unsupported_features_and_bq_to_postgres() -> None:
    bq_src = _bq('bq_src')
    alloy_dst = _endpoint(EngineKind.ALLOYDB, 'alloy_dst')
    pg_dst = _pg('pg_dst')
    policy = PlannerPolicy(
        allow_alloydb_sync=True,
        preferred_routes=(TransferRouteKind.ALLOYDB_SYNC,),
    )

    feature_cases: tuple[dict[str, Any], ...] = (
        {'has_query_params': True},
        {'has_timestamp_column': True},
        {'is_session_temp_target': True},
        {'deferrable': True},
        {'schema_contract': SchemaContract()},
    )
    for feature in feature_cases:
        decision = _plan(
            _request(bq_src, alloy_dst, modes.Append(), **feature),
            policy,
        )
        assert _eval(decision, ExecutionStrategyKind.ALLOYDB_SYNC).eligible is False

    pg_decision = _plan(_request(bq_src, pg_dst, modes.Append()), policy)
    assert _eval(pg_decision, ExecutionStrategyKind.ALLOYDB_SYNC).eligible is False


@pytest.mark.parametrize(
    ('relation_kind', 'expected_staging_eligible'),
    [
        (RelationKind.EXTERNAL_TABLE, False),
        (RelationKind.TEMP_EXTERNAL_TABLE, False),
        (RelationKind.BIGLAKE_EXTERNAL_TABLE, False),
        (RelationKind.BIGLAKE_ICEBERG_EXTERNAL, False),
        (RelationKind.BIGLAKE_MANAGED_ICEBERG, True),
    ],
)
def test_bq_readonly_external_and_biglake_sources_reject_gcs_staging_export(
    relation_kind: RelationKind,
    expected_staging_eligible: bool,
) -> None:
    bq_src = _bq('bq_src', relation_kind=relation_kind)
    pg_dst = _pg('pg_dst')
    decision = _plan(
        _request(
            bq_src,
            pg_dst,
            modes.Append(),
            staging_routes=(_bq_to_pg_staging('bq_src'),),
        ),
        module_checker=_arrow_missing,
    )
    staging_eval = _eval(decision, ExecutionStrategyKind.BQ_TO_PG_GCS_STAGING)
    assert staging_eval.eligible is expected_staging_eligible
    if not expected_staging_eligible:
        assert any('export jobs are unsupported' in r for r in staging_eval.reasons)


def test_plan_transfer_execution_rejects_duckdb_destination_and_remote_download() -> (
    None
):
    pg_src = _pg('pg_src')
    duck_src = _endpoint(EngineKind.DUCKDB, 'duck_src')
    duck_dst = _endpoint(EngineKind.DUCKDB, 'duck_dst')
    policy = PlannerPolicy(
        movement=MovementMode.ALLOW,
        allow_cross_region=True,
        bounded_local=BoundedLocalPolicy(
            enabled=True, max_rows=10_000, max_bytes=1024 * 1024
        ),
    )

    remote_decision = _plan(
        _request(pg_src, duck_dst, modes.Append()),
        policy,
        module_checker=_ALL_MODULES,
    )
    assert remote_decision.selected_strategy is None
    bounded_eval = _eval(remote_decision, ExecutionStrategyKind.BOUNDED_GENERIC)
    assert bounded_eval.eligible is False
    assert any(
        'implicit_local_download_forbidden' in reason.lower()
        or 'implicit remote download into duckdb is forbidden' in reason.lower()
        for reason in bounded_eval.reasons
    )
    assert any(
        'unsupported_write_mode' in reason.lower() or 'read-only' in reason.lower()
        for reason in bounded_eval.reasons
    )

    same_engine_duck = _plan(
        _request(duck_src, duck_dst, modes.Append()),
        policy,
        module_checker=_ALL_MODULES,
    )
    assert same_engine_duck.selected_strategy is None
    assert all(not ev.eligible for ev in same_engine_duck.evaluations)
    same_eval = _eval(same_engine_duck, ExecutionStrategyKind.SAME_CONNECTION_SQL)
    assert any('unsupported_write_mode' in r.lower() for r in same_eval.reasons)

    with pytest.raises(TransferRoutingError):
        select_transfer_strategy(
            _request(pg_src, duck_dst, modes.Append()),
            policy,
            module_checker=_ALL_MODULES,
        )
