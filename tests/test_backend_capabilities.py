"""Unit tests for backend capability modeling and execution policy planning (#82).

Every test here is deterministic and offline: no Airflow metadata database, no
provider network calls and no filesystem staging writes.
"""

from __future__ import annotations

import hashlib
import json
import time
from typing import TYPE_CHECKING, Any, Literal, cast

import pytest
from airflow.sdk.bases.hook import BaseHook

from airsql.modes import (
    Append,
    DeleteInsert,
    ExecuteDDL,
    FailIfExists,
    LoadAppend,
    LoadDeleteInsert,
    LoadPartitionSwap,
    LoadReaderSafeReplace,
    LoadReplace,
    LoadUpsert,
    Merge,
    Replace,
)
from airsql.planner import (
    AirflowConnectionFactResolver,
    BoundedLocalPolicy,
    CandidateEvaluation,
    CapabilityState,
    ConnectorCapabilities,
    EngineKind,
    ExecutionPlanDecision,
    ExecutionPolicyError,
    ExecutionRequest,
    FederationMapping,
    FederationMechanism,
    MovementMode,
    PlannerPolicy,
    RejectionCode,
    RejectionReason,
    RelationKind,
    StagingRoute,
    TransferRouteKind,
    WriteModeKind,
    describe_connection,
    describe_table_capabilities,
    evaluate_execution_plan,
    get_relation_capabilities,
    normalize_region,
    redact_secrets,
    resolve_remote_facts,
    select_execution_route,
    write_mode_kind,
)
from airsql.table import Table

if TYPE_CHECKING:
    from airsql.planner import EffectiveCapabilities

SUPPORTED = CapabilityState.SUPPORTED
UNSUPPORTED = CapabilityState.UNSUPPORTED
UNKNOWN = CapabilityState.UNKNOWN

SAME_ENGINE = TransferRouteKind.SAME_ENGINE_SQL
FEDERATED = TransferRouteKind.FEDERATED_QUERY
DIRECT_ARROW = TransferRouteKind.DIRECT_ARROW_STREAM
STAGED = TransferRouteKind.STAGED_OBJECT_STORAGE
BOUNDED = TransferRouteKind.BOUNDED_LOCAL_FALLBACK
PHYSICAL_ROUTES = (DIRECT_ARROW, STAGED, BOUNDED)

_SENTINEL = 'S3NT1NEL-VALUE'


def _endpoint(
    engine: EngineKind,
    conn_id: str = 'pg_a',
    **overrides: Any,
) -> EffectiveCapabilities:
    overrides.setdefault('provider_available', SUPPORTED)
    connector = ConnectorCapabilities(conn_id=conn_id, engine=engine, **overrides)
    return describe_connection(connector, check_provider=False)


def _pg(conn_id: str = 'pg_a', **overrides: Any) -> EffectiveCapabilities:
    return _endpoint(EngineKind.POSTGRES, conn_id, **overrides)


def _bq(conn_id: str = 'bq_a', **overrides: Any) -> EffectiveCapabilities:
    return _endpoint(EngineKind.BIGQUERY, conn_id, **overrides)


def _mapping(
    source: str,
    target: str,
    mechanism: FederationMechanism = FederationMechanism.POSTGRES_FDW,
    **overrides: Any,
) -> FederationMapping:
    overrides.setdefault('federation_conn_id', 'federation_conn')
    return FederationMapping(
        source_conn_id=source,
        target_conn_id=target,
        mechanism=mechanism,
        **overrides,
    )


def _plan(
    *,
    policy: PlannerPolicy | None = None,
    **request_kwargs: Any,
) -> ExecutionPlanDecision:
    return evaluate_execution_plan(ExecutionRequest(**request_kwargs), policy)


def _candidate(decision: ExecutionPlanDecision, route: TransferRouteKind) -> Any:
    return next(item for item in decision.evaluations if item.route is route)


def _codes(decision: ExecutionPlanDecision, route: TransferRouteKind) -> set[Any]:
    return {reason.code for reason in _candidate(decision, route).reasons}


def _reasons(
    decision: ExecutionPlanDecision,
    route: TransferRouteKind,
    code: RejectionCode,
) -> tuple[RejectionReason, ...]:
    return tuple(
        reason for reason in _candidate(decision, route).reasons if reason.code is code
    )


def _federation_target(
    conn_id: str = 'pg_b', **overrides: Any
) -> EffectiveCapabilities:
    settings: dict[str, Any] = {
        'feature_overrides': {'federation': SUPPORTED},
        'route_overrides': {FEDERATED: SUPPORTED},
    }
    settings.update(overrides)
    return _pg(conn_id, **settings)


def _federated_pair() -> tuple[Any, Any, FederationMapping]:
    return _pg('pg_a'), _federation_target(), _mapping('pg_a', 'pg_b')


# ---------------------------------------------------------------------------
# Engine capabilities versus connector overrides
# ---------------------------------------------------------------------------


def test_bigquery_engine_hard_unsupported_cannot_be_overridden() -> None:
    connector = ConnectorCapabilities(
        conn_id='bq',
        engine=EngineKind.BIGQUERY,
        provider_available=SUPPORTED,
        write_mode_overrides={
            WriteModeKind.READER_SAFE_REPLACE: SUPPORTED,
            WriteModeKind.PARTITION_SWAP: SUPPORTED,
        },
        feature_overrides={'session_temp_tables': SUPPORTED},
    )
    endpoint = describe_connection(connector, check_provider=False)

    for mode in (WriteModeKind.READER_SAFE_REPLACE, WriteModeKind.PARTITION_SWAP):
        resolution = endpoint.resolve_write_mode(mode)
        assert resolution.state is UNSUPPORTED
        assert resolution.source == 'engine'

    session = endpoint.resolve_feature('session_temp_tables')
    assert session.state is UNSUPPORTED
    assert session.source == 'engine'
    assert 'does not support' in session.reason


def test_postgres_deferrable_cannot_be_overridden() -> None:
    endpoint = _pg('pg', feature_overrides={'deferrable': SUPPORTED})
    resolution = endpoint.resolve_feature('deferrable')
    assert resolution.state is UNSUPPORTED
    assert resolution.source == 'engine'


def test_connector_override_narrows_supported_write_mode() -> None:
    baseline = _pg('pg')
    assert baseline.resolve_write_mode(WriteModeKind.APPEND).state is SUPPORTED

    narrowed = _pg('pg', write_mode_overrides={WriteModeKind.APPEND: UNSUPPORTED})
    resolution = narrowed.resolve_write_mode(WriteModeKind.APPEND)
    assert resolution.state is UNSUPPORTED
    assert resolution.source == 'connector'

    unknown = _pg('pg', write_mode_overrides={WriteModeKind.APPEND: UNKNOWN})
    assert unknown.resolve_write_mode(WriteModeKind.APPEND).state is UNKNOWN


def test_connector_override_upgrades_engine_unknown_route_and_feature() -> None:
    baseline = _pg('pg')
    assert baseline.resolve_route(FEDERATED).state is UNKNOWN
    assert baseline.resolve_feature('federation').state is UNKNOWN

    upgraded = _federation_target()
    route = upgraded.resolve_route(FEDERATED)
    feature = upgraded.resolve_feature('federation')
    assert route.state is SUPPORTED
    assert route.source == 'connector'
    assert feature.state is SUPPORTED
    assert feature.source == 'connector'


def test_read_only_connector_rejects_writes_with_read_only_target() -> None:
    target = _bq('bq_ro', read_only=True)
    assert target.is_read_only
    resolution = target.resolve_write_mode(WriteModeKind.APPEND)
    assert resolution.state is UNSUPPORTED
    assert resolution.source == 'connector'

    decision = _plan(
        sources=(_pg('pg_src'),),
        destination=target,
        write_mode=WriteModeKind.APPEND,
    )
    assert not decision.is_allowed
    assert decision.selected_route is None
    assert RejectionCode.READ_ONLY_TARGET in _codes(decision, SAME_ENGINE)


@pytest.mark.parametrize(
    'relation_kind', [RelationKind.EXTERNAL_TABLE, RelationKind.FOREIGN_TABLE]
)
def test_relation_kind_read_only_rejects_writes(relation_kind: RelationKind) -> None:
    target = _bq('bq_ext', relation_kind=relation_kind)
    assert target.is_read_only
    assert target.resolve_write_mode(WriteModeKind.APPEND).source == 'relation_kind'

    decision = _plan(
        sources=(_bq('bq_src'),),
        destination=target,
        write_mode=WriteModeKind.APPEND,
    )
    reasons = _reasons(decision, SAME_ENGINE, RejectionCode.READ_ONLY_TARGET)
    assert [reason.capability_source for reason in reasons] == ['relation_kind']


def test_biglake_table_is_writable_unless_read_only() -> None:
    writable = _bq('bq_lake', relation_kind=RelationKind.BIGLAKE_TABLE)
    assert not writable.is_read_only
    assert writable.resolve_write_mode(WriteModeKind.MERGE).state is SUPPORTED

    decision = _plan(
        sources=(writable,),
        destination=writable,
        write_mode=WriteModeKind.APPEND,
    )
    assert decision.selected_route is SAME_ENGINE
    assert RejectionCode.READ_ONLY_TARGET not in decision.rejection_codes

    locked = _bq('bq_lake', relation_kind=RelationKind.BIGLAKE_TABLE, read_only=True)
    assert locked.is_read_only
    assert locked.resolve_write_mode(WriteModeKind.MERGE).source == 'connector'


def test_alloydb_federation_differs_from_postgres() -> None:
    alloy = _endpoint(EngineKind.ALLOYDB, 'alloy')
    postgres = _pg('pg')

    assert alloy.engine.required_extra == 'postgres'
    assert alloy.resolve_feature('federation').state is SUPPORTED
    assert postgres.resolve_feature('federation').state is UNKNOWN
    assert alloy.resolve_route(FEDERATED).state is SUPPORTED
    assert postgres.resolve_route(FEDERATED).state is UNKNOWN
    assert any('file_fdw' in note for note in alloy.engine.notes)
    assert postgres.engine.notes == ()

    mapping = _mapping('pg', 'alloy')
    decision = _plan(
        sources=(postgres,),
        destination=alloy,
        federation_mappings=(mapping,),
    )
    assert decision.selected_route is FEDERATED
    assert not _reasons(decision, FEDERATED, RejectionCode.UNKNOWN_FEATURE)


# ---------------------------------------------------------------------------
# UNKNOWN versus UNSUPPORTED rejection codes
# ---------------------------------------------------------------------------


def test_unknown_vs_unsupported_write_mode_codes() -> None:
    unknown_target = _pg('pg_dst', write_mode_overrides={WriteModeKind.APPEND: UNKNOWN})
    unknown = _plan(
        sources=(_pg('pg_src'),),
        destination=unknown_target,
        write_mode=WriteModeKind.APPEND,
    )
    codes = _codes(unknown, SAME_ENGINE)
    assert RejectionCode.UNKNOWN_WRITE_MODE in codes
    assert RejectionCode.UNSUPPORTED_WRITE_MODE not in codes

    blocked_target = _pg(
        'pg_dst', write_mode_overrides={WriteModeKind.APPEND: UNSUPPORTED}
    )
    blocked = _plan(
        sources=(_pg('pg_src'),),
        destination=blocked_target,
        write_mode=WriteModeKind.APPEND,
    )
    blocked_codes = _codes(blocked, SAME_ENGINE)
    assert RejectionCode.UNSUPPORTED_WRITE_MODE in blocked_codes
    assert RejectionCode.UNKNOWN_WRITE_MODE not in blocked_codes

    engine_blocked = _plan(
        sources=(_bq('bq_src'),),
        destination=_bq('bq_dst'),
        write_mode=WriteModeKind.READER_SAFE_REPLACE,
    )
    assert RejectionCode.UNSUPPORTED_WRITE_MODE in _codes(engine_blocked, SAME_ENGINE)


def test_unknown_vs_unsupported_route_codes() -> None:
    unknown = _plan(
        sources=(_pg('pg_src'),),
        destination=_pg('pg_dst', feature_overrides={'federation': SUPPORTED}),
    )
    assert RejectionCode.UNKNOWN_ROUTE in _codes(unknown, FEDERATED)
    assert RejectionCode.UNSUPPORTED_ROUTE not in _codes(unknown, FEDERATED)

    blocked = _plan(
        sources=(_pg('pg_src'),),
        destination=_pg(
            'pg_dst',
            feature_overrides={'federation': SUPPORTED},
            route_overrides={FEDERATED: UNSUPPORTED},
        ),
    )
    assert RejectionCode.UNSUPPORTED_ROUTE in _codes(blocked, FEDERATED)
    assert RejectionCode.UNKNOWN_ROUTE not in _codes(blocked, FEDERATED)


def test_unknown_vs_unsupported_feature_codes() -> None:
    unknown = _plan(
        sources=(_pg('pg_src'),),
        destination=_pg('pg_dst'),
    )
    unknown_codes = _codes(unknown, DIRECT_ARROW)
    assert RejectionCode.UNKNOWN_FEATURE in unknown_codes
    assert RejectionCode.UNSUPPORTED_FEATURE not in unknown_codes

    blocked = _plan(
        sources=(_pg('pg_src', feature_overrides={'direct_arrow_read': UNSUPPORTED}),),
        destination=_pg('pg_dst'),
    )
    blocked_codes = _codes(blocked, DIRECT_ARROW)
    assert RejectionCode.UNSUPPORTED_FEATURE in blocked_codes
    assert RejectionCode.UNKNOWN_FEATURE not in blocked_codes

    pg = _pg('pg')
    deferrable = _plan(sources=(pg,), destination=pg, deferrable=True)
    reasons = _reasons(deferrable, SAME_ENGINE, RejectionCode.UNSUPPORTED_FEATURE)
    assert any('deferrable' in reason.message for reason in reasons)


def test_unknown_vs_unavailable_provider_codes() -> None:
    unavailable = describe_connection(
        ConnectorCapabilities(conn_id='pg_bad', engine=EngineKind.POSTGRES),
        check_provider=True,
        module_checker=lambda _name: False,
    )
    assert unavailable.provider_available is UNSUPPORTED

    decision = _plan(sources=(_pg('pg_src'),), destination=unavailable)
    reasons = _reasons(decision, STAGED, RejectionCode.PROVIDER_UNAVAILABLE)
    assert any("'postgres'" in reason.message for reason in reasons)
    assert RejectionCode.UNKNOWN_PROVIDER not in _codes(decision, STAGED)

    unknown_provider = describe_connection(
        ConnectorCapabilities(conn_id='pg_dst', engine=EngineKind.POSTGRES),
        check_provider=False,
    )
    assert unknown_provider.provider_available is UNKNOWN
    unverified = _plan(sources=(_pg('pg_src'),), destination=unknown_provider)
    assert RejectionCode.UNKNOWN_PROVIDER not in _codes(unverified, STAGED)

    verified = _plan(
        sources=(_pg('pg_src'),),
        destination=unknown_provider,
        policy=PlannerPolicy(require_verified_provider=True),
    )
    verified_codes = _codes(verified, STAGED)
    assert RejectionCode.UNKNOWN_PROVIDER in verified_codes
    assert RejectionCode.PROVIDER_UNAVAILABLE not in verified_codes


def test_unknown_engine_is_reported_explicitly() -> None:
    mystery = describe_connection(
        ConnectorCapabilities(conn_id='mystery'), check_provider=False
    )
    assert mystery.engine_kind is EngineKind.UNKNOWN

    decision = _plan(sources=(_pg('pg_src'),), destination=mystery)
    reasons = _reasons(decision, STAGED, RejectionCode.UNKNOWN_ENGINE)
    assert reasons
    assert reasons[0].subject == 'mystery'
    assert not decision.is_allowed


def test_unknown_vs_mismatched_region_codes() -> None:
    west = _pg('pg_a', region='us-east1')
    east = _pg('pg_b', region='us-west1')

    mismatched = _plan(sources=(west,), destination=east)
    codes = _codes(mismatched, SAME_ENGINE)
    assert RejectionCode.REGION_MISMATCH in codes
    assert RejectionCode.UNKNOWN_REGION not in codes

    unknown = _plan(
        sources=(_pg('pg_a'),),
        destination=east,
        policy=PlannerPolicy(require_known_region=True),
    )
    unknown_codes = _codes(unknown, SAME_ENGINE)
    assert RejectionCode.UNKNOWN_REGION in unknown_codes
    assert RejectionCode.REGION_MISMATCH not in unknown_codes


# ---------------------------------------------------------------------------
# Planning is static: no remote lookups unless explicitly requested
# ---------------------------------------------------------------------------


class _FailingResolver:
    """Resolver that fails loudly if planner code asks it for remote facts."""

    def __init__(self) -> None:
        self.calls = 0

    def resolve(self, connector: ConnectorCapabilities) -> ConnectorCapabilities:
        self.calls += 1
        raise AssertionError('must not query remote')


def test_static_planning_never_queries_remote(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    def _forbidden(_conn_id: str) -> object:
        raise AssertionError('must not query remote')

    monkeypatch.setattr(BaseHook, 'get_connection', staticmethod(_forbidden))
    resolver = _FailingResolver()

    plain_table = Table(conn_id='pg_table', table_name='public.events')
    bq_table = Table(
        conn_id='bq_table', table_name='ds.events', db_type='bigquery', location='US'
    )
    plain = describe_table_capabilities(
        plain_table, module_checker=lambda _name: True, resolver=resolver
    )
    bq_profile = describe_table_capabilities(
        bq_table, module_checker=lambda _name: True, resolver=resolver
    )
    assert plain.engine_kind is EngineKind.UNKNOWN
    assert bq_profile.engine_kind is EngineKind.BIGQUERY

    static = describe_connection(
        ConnectorCapabilities(conn_id='pg_conn', engine=EngineKind.POSTGRES),
        check_provider=False,
        resolve_remote=False,
        resolver=resolver,
    )
    assert static.remote_facts_resolved is False
    assert static.connector.remote_fact_source == 'static'

    decision = evaluate_execution_plan(
        ExecutionRequest(sources=(static,), destination=static)
    )
    assert decision.selected_route is SAME_ENGINE
    assert resolver.calls == 0


def test_describe_table_capabilities_rejects_connector_mismatch() -> None:
    table = Table(conn_id='bq_table', table_name='ds.events', db_type='bigquery')
    connector = ConnectorCapabilities(conn_id='other', engine=EngineKind.BIGQUERY)
    with pytest.raises(ValueError, match='does not match table connection'):
        describe_table_capabilities(table, connector=connector, check_provider=False)


@pytest.mark.parametrize(
    ('db_type', 'expected_engine'),
    [
        (None, EngineKind.UNKNOWN),
        ('bigquery', EngineKind.BIGQUERY),
        ('postgres', EngineKind.POSTGRES),
    ],
)
def test_describe_table_capabilities_resolves_engine_from_db_type(
    db_type: Literal['postgres', 'bigquery'] | None, expected_engine: EngineKind
) -> None:
    table = Table(conn_id='table_conn', table_name='ds.events', db_type=db_type)
    profile = describe_table_capabilities(table, check_provider=False)
    assert profile.engine_kind is expected_engine


def test_describe_table_capabilities_merges_location_and_temp_relation() -> None:
    table = Table(
        conn_id='bq_table',
        table_name='ds.events',
        db_type='bigquery',
        location='US-East1',
        temporary=True,
    )
    profile = describe_table_capabilities(table, check_provider=False)
    assert profile.region == 'us-east1'
    assert profile.normalized_region == 'us-east1'
    assert profile.connector.relation_kind is RelationKind.TEMP_TABLE

    connector = ConnectorCapabilities(
        conn_id='bq_table', engine=EngineKind.BIGQUERY, region='EU'
    )
    merged = describe_table_capabilities(
        table, connector=connector, check_provider=False
    )
    assert merged.engine_kind is EngineKind.BIGQUERY
    assert merged.region == 'EU'
    assert merged.normalized_region == 'eu'

    external = ConnectorCapabilities(
        conn_id='bq_table',
        engine=EngineKind.BIGQUERY,
        relation_kind=RelationKind.EXTERNAL_TABLE,
    )
    preserved = describe_table_capabilities(
        table, connector=external, check_provider=False
    )
    assert preserved.connector.relation_kind is RelationKind.EXTERNAL_TABLE
    assert preserved.is_read_only


# ---------------------------------------------------------------------------
# Opt-in remote fact resolution
# ---------------------------------------------------------------------------


class _FakeConnection:
    """Minimal Airflow connection stand-in carrying secret fields."""

    def __init__(self, conn_type: str = 'postgres') -> None:
        self.conn_type = conn_type
        self.host = 'db.internal'
        self.port = 5432
        self.schema = 'app'
        self.login = 'planner'
        self.password = _SENTINEL
        self.extra_dejson = {
            'password': _SENTINEL,
            'login': 'planner',
            'api_key': _SENTINEL,
            'extra__google_cloud_platform__location': 'US-EAST1',
            'extra__google_cloud_platform__project': 'proj-1',
        }


def _patch_connection(monkeypatch: pytest.MonkeyPatch, connection: object) -> None:
    monkeypatch.setattr(
        BaseHook, 'get_connection', staticmethod(lambda _conn_id: connection)
    )


def _expected_instance_key(host: str = 'db.internal') -> str:
    payload = json.dumps(
        ['postgres', host, 5432, 'app', 'proj-1'], separators=(',', ':')
    )
    return hashlib.sha256(payload.encode('utf-8')).hexdigest()[:16]


def test_resolve_remote_populates_engine_region_and_opaque_key(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _patch_connection(monkeypatch, _FakeConnection())
    connector = ConnectorCapabilities(conn_id='pg_conn')

    profile = describe_connection(connector, check_provider=False, resolve_remote=True)

    assert profile.engine_kind is EngineKind.POSTGRES
    assert profile.connector.connector_type == 'postgres'
    assert profile.region == 'us-east1'
    assert profile.normalized_region == 'us-east1'
    assert profile.remote_facts_resolved is True
    assert profile.connector.remote_fact_source == 'airflow_connection'
    assert profile.instance_key == _expected_instance_key()
    assert len(profile.instance_key or '') == 16
    assert profile.instance_key != _expected_instance_key(host='db.internal2')


def test_resolve_remote_never_stores_or_serializes_secrets(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _patch_connection(monkeypatch, _FakeConnection())
    profile = describe_connection(
        ConnectorCapabilities(conn_id='pg_conn'),
        check_provider=False,
        resolve_remote=True,
    )

    payload = json.dumps(profile.to_dict(), sort_keys=True)
    assert _SENTINEL not in payload
    assert 'db.internal' not in payload
    assert _SENTINEL not in repr(profile)
    assert _SENTINEL not in repr(profile.connector)
    assert not hasattr(profile.connector, 'password')
    assert not hasattr(profile.connector, 'extra_dejson')


def test_resolve_remote_preserves_explicit_engine_and_region(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _patch_connection(monkeypatch, _FakeConnection())
    connector = ConnectorCapabilities(
        conn_id='alloy_conn', engine=EngineKind.ALLOYDB, region='europe-west1'
    )

    profile = describe_connection(connector, check_provider=False, resolve_remote=True)

    assert profile.engine_kind is EngineKind.ALLOYDB
    assert profile.region == 'europe-west1'
    assert profile.connector.connector_type == 'postgres'


def test_resolve_remote_strict_failure_raises_redacted_error(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    def _explode(_conn_id: str) -> object:
        raise RuntimeError(
            f'boom password={_SENTINEL} dsn postgres://user:{_SENTINEL}@db/app'
        )

    monkeypatch.setattr(BaseHook, 'get_connection', staticmethod(_explode))
    connector = ConnectorCapabilities(conn_id='pg_conn', engine=EngineKind.POSTGRES)

    with pytest.raises(RuntimeError) as excinfo:
        describe_connection(
            connector,
            check_provider=False,
            resolve_remote=True,
            resolver=AirflowConnectionFactResolver(strict=True),
        )

    error = excinfo.value
    assert _SENTINEL not in str(error)
    assert '[REDACTED]' in str(error)
    assert 'pg_conn' in str(error)
    assert error.__cause__ is None
    assert error.__suppress_context__ is True


def test_resolve_remote_failure_without_strict_marks_error_source(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    def _explode(_conn_id: str) -> object:
        raise RuntimeError(f'boom password={_SENTINEL}')

    monkeypatch.setattr(BaseHook, 'get_connection', staticmethod(_explode))
    profile = describe_connection(
        ConnectorCapabilities(conn_id='pg_conn', engine=EngineKind.POSTGRES),
        check_provider=False,
        resolve_remote=True,
    )

    assert profile.remote_facts_resolved is False
    assert profile.connector.remote_fact_source == 'airflow_connection_error'
    assert profile.engine_kind is EngineKind.POSTGRES


def test_resolve_remote_facts_wrapper_is_opt_in(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _patch_connection(monkeypatch, _FakeConnection())
    static = describe_connection(
        ConnectorCapabilities(conn_id='pg_conn', engine=EngineKind.POSTGRES),
        check_provider=False,
    )
    assert static.remote_facts_resolved is False

    resolved = resolve_remote_facts(static, check_provider=False)
    assert resolved.remote_facts_resolved is True
    assert resolved.region == 'us-east1'
    assert resolved.instance_key == _expected_instance_key()


# ---------------------------------------------------------------------------
# Deterministic route selection
# ---------------------------------------------------------------------------


def test_same_connection_selects_same_engine_sql() -> None:
    endpoint = _pg('pg', region='us-east1')
    decision = _plan(
        sources=(endpoint,),
        destination=endpoint,
        write_mode=WriteModeKind.APPEND,
    )

    assert decision.selected_route is SAME_ENGINE
    assert decision.execution_conn_id == 'pg'
    assert decision.destination_conn_id == 'pg'
    assert decision.write_mode is WriteModeKind.APPEND
    assert decision.evaluations[0].route is SAME_ENGINE
    for route in (FEDERATED, *PHYSICAL_ROUTES):
        assert RejectionCode.NO_MOVEMENT_REQUIRED in _codes(decision, route)

    assert (
        select_execution_route(
            ExecutionRequest(sources=(endpoint,), destination=endpoint)
        ).route
        is SAME_ENGINE
    )


def test_colocated_shared_instance_key_selects_same_engine_sql() -> None:
    left = _pg('pg_a', instance_key='shared-instance', region='us-east1')
    right = _pg('pg_b', instance_key='shared-instance', region='us-east1')

    decision = _plan(sources=(left,), destination=right)

    assert decision.selected_route is SAME_ENGINE
    assert not _reasons(decision, SAME_ENGINE, RejectionCode.ISOLATED_CONNECTIONS)
    for route in PHYSICAL_ROUTES:
        assert RejectionCode.NO_MOVEMENT_REQUIRED in _codes(decision, route)


def test_colocated_region_mismatch_blocks_every_route() -> None:
    left = _pg('pg_a', instance_key='shared', region='us-east1')
    right = _pg('pg_b', instance_key='shared', region='us-west1')

    decision = _plan(sources=(left,), execution_engine=right)

    assert decision.selected_route is None
    assert not decision.is_allowed
    assert RejectionCode.REGION_MISMATCH in _codes(decision, SAME_ENGINE)
    for route in PHYSICAL_ROUTES:
        codes = _codes(decision, route)
        assert RejectionCode.NO_MOVEMENT_REQUIRED in codes
        assert RejectionCode.REGION_MISMATCH in codes
    assert RejectionCode.NO_MOVEMENT_REQUIRED in _codes(decision, FEDERATED)


def test_colocated_unknown_region_only_rejected_when_required() -> None:
    left = _pg('pg_a', instance_key='shared')
    right = _pg('pg_b', instance_key='shared', region='us-east1')

    tolerant = _plan(sources=(left,), execution_engine=right)
    assert tolerant.selected_route is SAME_ENGINE
    assert RejectionCode.UNKNOWN_REGION not in _codes(tolerant, SAME_ENGINE)

    strict = _plan(
        sources=(left,),
        execution_engine=right,
        policy=PlannerPolicy(require_known_region=True),
    )
    strict_codes = _codes(strict, SAME_ENGINE)
    assert RejectionCode.UNKNOWN_REGION in strict_codes
    assert RejectionCode.REGION_MISMATCH not in strict_codes
    assert strict.selected_route is None


def test_isolated_connections_select_federated_query() -> None:
    source, target, mapping = _federated_pair()

    decision = _plan(
        sources=(source,),
        destination=target,
        federation_mappings=(mapping,),
    )

    assert decision.selected_route is FEDERATED
    same_engine_codes = _codes(decision, SAME_ENGINE)
    assert RejectionCode.ISOLATED_CONNECTIONS in same_engine_codes
    assert RejectionCode.ENGINE_MISMATCH not in same_engine_codes

    selected = decision.require_selected()
    assert selected.federation_mappings == (mapping,)
    assert selected.moved_source_conn_ids == ('pg_a',)


def test_isolated_connections_select_staged_object_storage() -> None:
    route = StagingRoute(bucket='stage-bucket')
    source = _pg('pg_a', staging_routes=(route,))
    target = _pg('pg_b', staging_routes=(route,))

    decision = _plan(sources=(source,), destination=target)

    assert decision.selected_route is STAGED
    assert decision.require_selected().staging_route == route
    assert RejectionCode.ISOLATED_CONNECTIONS in _codes(decision, SAME_ENGINE)


def test_cross_engine_bigquery_to_postgres_prefers_direct_arrow_stream() -> None:
    route = StagingRoute(bucket='stage-bucket')
    source = _bq('bq_src', staging_routes=(route,))
    target = _pg('pg_dst', staging_routes=(route,))

    decision = _plan(sources=(source,), destination=target)

    assert decision.selected_route is DIRECT_ARROW
    assert _candidate(decision, STAGED).eligible
    assert RejectionCode.ENGINE_MISMATCH in _codes(decision, SAME_ENGINE)
    assert set(decision.rejection_codes) == {
        RejectionCode.ENGINE_MISMATCH,
        RejectionCode.LOCAL_EXECUTION_DISABLED,
        RejectionCode.MISSING_FEDERATION_MAPPING,
        RejectionCode.UNKNOWN_FEATURE,
        RejectionCode.UNKNOWN_ROUTE,
    }


def test_cross_engine_postgres_to_bigquery_rejects_direct_arrow_stream() -> None:
    route = StagingRoute(bucket='stage-bucket')
    source = _pg('pg_src', staging_routes=(route,))
    target = _bq('bq_dst', staging_routes=(route,))

    decision = _plan(sources=(source,), destination=target)

    assert decision.selected_route is STAGED
    direct_codes = _codes(decision, DIRECT_ARROW)
    assert RejectionCode.UNKNOWN_FEATURE in direct_codes
    assert RejectionCode.UNSUPPORTED_FEATURE not in direct_codes


def test_cross_engine_postgres_to_bigquery_without_staging_is_rejected() -> None:
    decision = _plan(sources=(_pg('pg_src'),), destination=_bq('bq_dst'))

    assert decision.selected_route is None
    assert RejectionCode.MISSING_STAGING_ROUTE in _codes(decision, STAGED)


def _join_request(**overrides: Any) -> ExecutionRequest:
    bq_destination = _bq('bq_dest', staging_routes=(StagingRoute(bucket='shared'),))
    pg_source = _pg('pg_src', provider_available=UNSUPPORTED)
    settings: dict[str, Any] = {
        'sources': (pg_source, bq_destination),
        'destination': bq_destination,
    }
    settings.update(overrides)
    return ExecutionRequest(**settings)


def test_multi_source_join_selects_federated_query() -> None:
    mapping = _mapping(
        'pg_src',
        'bq_dest',
        mechanism=FederationMechanism.BIGQUERY_EXTERNAL_QUERY,
    )

    decision = evaluate_execution_plan(_join_request(federation_mappings=(mapping,)))

    assert decision.selected_route is FEDERATED
    selected = decision.require_selected()
    assert selected.federation_mappings == (mapping,)
    assert selected.moved_source_conn_ids == ('pg_src',)


def test_multi_source_join_falls_back_to_staging_for_moved_endpoints() -> None:
    pg_source = _pg('pg_src', staging_routes=(StagingRoute(bucket='shared'),))
    destination = _bq(
        'bq_dest',
        instance_key='bq-instance',
        staging_routes=(StagingRoute(bucket='shared'),),
    )
    colocated_source = _bq(
        'bq_other',
        instance_key='bq-instance',
        staging_routes=(StagingRoute(bucket='other'),),
    )

    decision = _plan(
        sources=(pg_source, colocated_source),
        destination=destination,
    )

    assert decision.selected_route is STAGED
    assert decision.require_selected().staging_route == StagingRoute(bucket='shared')
    assert decision.require_selected().moved_source_conn_ids == ('pg_src',)


def test_multi_source_join_rejects_unapproved_mapping() -> None:
    mapping = _mapping(
        'pg_src',
        'bq_dest',
        mechanism=FederationMechanism.BIGQUERY_EXTERNAL_QUERY,
        approved=False,
    )

    decision = evaluate_execution_plan(_join_request(federation_mappings=(mapping,)))

    assert decision.selected_route is None
    assert RejectionCode.UNAPPROVED_FEDERATION_MAPPING in _codes(decision, FEDERATED)


def test_multi_source_join_rejects_incompatible_mechanism() -> None:
    target = _federation_target('pg_dst')
    mapping = _mapping('bq_src', 'pg_dst', mechanism=FederationMechanism.POSTGRES_FDW)

    decision = _plan(
        sources=(_bq('bq_src'),),
        destination=target,
        federation_mappings=(mapping,),
    )

    reasons = _reasons(decision, FEDERATED, RejectionCode.UNSUPPORTED_FEATURE)
    assert any('postgres_fdw' in reason.message for reason in reasons)
    assert not _candidate(decision, FEDERATED).eligible
    assert decision.selected_route is not FEDERATED


def test_multi_source_join_rejects_mapping_region_mismatch() -> None:
    source = _pg('pg_src', region='us-central1')
    destination = _bq('bq_dest', region='us-central1')
    mapping = _mapping(
        'pg_src',
        'bq_dest',
        mechanism=FederationMechanism.BIGQUERY_EXTERNAL_QUERY,
        region='europe-west1',
    )

    strict = _plan(
        sources=(source,),
        destination=destination,
        federation_mappings=(mapping,),
    )
    assert strict.selected_route is None
    assert RejectionCode.REGION_MISMATCH in _codes(strict, FEDERATED)

    relaxed = _plan(
        sources=(source,),
        destination=destination,
        federation_mappings=(mapping,),
        policy=PlannerPolicy(allow_cross_region=True),
    )
    assert relaxed.selected_route is FEDERATED


def test_separate_execution_engine_receiver_checks_run_on_destination() -> None:
    source = _bq('bq_src')
    execution = _pg('pg_exec', feature_overrides={'direct_arrow_read': SUPPORTED})
    destination = _pg('pg_dest', feature_overrides={'direct_arrow_write': UNSUPPORTED})

    decision = _plan(
        sources=(source,), execution_engine=execution, destination=destination
    )

    assert decision.execution_conn_id == 'pg_exec'
    assert decision.destination_conn_id == 'pg_dest'
    assert decision.selected_route is None
    reasons = _reasons(decision, DIRECT_ARROW, RejectionCode.UNSUPPORTED_FEATURE)
    assert {reason.subject for reason in reasons} == {'pg_dest'}


def test_separate_execution_engine_exporter_checks_run_on_execution_target() -> None:
    source = _bq('bq_src')
    execution = _pg('pg_exec', feature_overrides={'direct_arrow_read': UNSUPPORTED})
    destination = _pg('pg_dest')

    decision = _plan(
        sources=(source,), execution_engine=execution, destination=destination
    )

    reasons = _reasons(decision, DIRECT_ARROW, RejectionCode.UNSUPPORTED_FEATURE)
    assert {reason.subject for reason in reasons} == {'pg_exec'}

    healthy = _plan(
        sources=(source,),
        execution_engine=_pg(
            'pg_exec', feature_overrides={'direct_arrow_read': SUPPORTED}
        ),
        destination=destination,
    )
    assert healthy.selected_route is DIRECT_ARROW


def test_movement_deny_rejects_physical_and_federated() -> None:
    source, target, mapping = _federated_pair()

    decision = _plan(
        sources=(source,),
        destination=target,
        federation_mappings=(mapping,),
        policy=PlannerPolicy(movement=MovementMode.DENY),
    )

    assert decision.selected_route is None
    assert RejectionCode.MOVEMENT_DENIED in _codes(decision, FEDERATED)
    for route in PHYSICAL_ROUTES:
        assert RejectionCode.MOVEMENT_DENIED in _codes(decision, route)


def test_movement_federated_only_permits_federation_rejects_physical() -> None:
    source, target, mapping = _federated_pair()

    decision = _plan(
        sources=(source,),
        destination=target,
        federation_mappings=(mapping,),
        policy=PlannerPolicy(movement=MovementMode.FEDERATED_ONLY),
    )

    assert decision.selected_route is FEDERATED
    for route in PHYSICAL_ROUTES:
        assert RejectionCode.MOVEMENT_DENIED in _codes(decision, route)


def test_dry_run_allows_same_engine_and_forbids_movement() -> None:
    endpoint = _pg('pg', region='us-east1')

    decision = _plan(sources=(endpoint,), destination=endpoint, dry_run=True)

    assert decision.selected_route is SAME_ENGINE
    for route in PHYSICAL_ROUTES:
        assert RejectionCode.DRY_RUN_MOVEMENT_FORBIDDEN in _codes(decision, route)


def test_deferrable_same_engine_bigquery_is_allowed() -> None:
    endpoint = _bq('bq')

    decision = _plan(sources=(endpoint,), destination=endpoint, deferrable=True)

    assert decision.selected_route is SAME_ENGINE
    assert not _reasons(decision, SAME_ENGINE, RejectionCode.UNSUPPORTED_FEATURE)


def test_deferrable_rejected_on_postgres_and_cross_engine_routes() -> None:
    pg = _pg('pg')

    same_engine = _plan(sources=(pg,), destination=pg, deferrable=True)
    assert same_engine.selected_route is None
    assert _reasons(same_engine, SAME_ENGINE, RejectionCode.UNSUPPORTED_FEATURE)

    cross_engine = _plan(sources=(pg,), destination=_pg('pg_b'), deferrable=True)
    reasons = _reasons(cross_engine, FEDERATED, RejectionCode.UNSUPPORTED_FEATURE)
    assert any('same-engine operations' in reason.message for reason in reasons)


# ---------------------------------------------------------------------------
# Staging route restrictions
# ---------------------------------------------------------------------------


def test_request_staging_routes_cannot_bypass_connector_allowlist() -> None:
    allowed = StagingRoute(bucket='allowed')
    restricted = _pg('pg_a', staging_routes=(allowed,))
    partner = _pg('pg_b', staging_routes=(allowed,))

    blocked = _plan(
        sources=(restricted,),
        destination=partner,
        staging_routes=(StagingRoute(bucket='other'),),
    )
    assert RejectionCode.MISSING_STAGING_ROUTE in _codes(blocked, STAGED)

    permitted = _plan(
        sources=(restricted,),
        destination=partner,
        staging_routes=(StagingRoute(bucket='allowed'),),
    )
    assert permitted.selected_route is STAGED
    assert permitted.require_selected().staging_route == allowed


def test_single_restricted_endpoint_still_blocks_unlisted_route() -> None:
    restricted = _pg('pg_a', staging_routes=(StagingRoute(bucket='allowed'),))
    open_endpoint = _pg('pg_b')

    blocked = _plan(
        sources=(restricted,),
        destination=open_endpoint,
        staging_routes=(StagingRoute(bucket='other'),),
    )
    assert RejectionCode.MISSING_STAGING_ROUTE in _codes(blocked, STAGED)

    permitted = _plan(
        sources=(restricted,),
        destination=open_endpoint,
        staging_routes=(StagingRoute(bucket='allowed'),),
    )
    assert permitted.selected_route is STAGED


@pytest.mark.parametrize('formats', [(), ('',), ('   ',)])
def test_staging_route_requires_at_least_one_format(
    formats: tuple[str, ...],
) -> None:
    with pytest.raises(ValueError, match='formats must contain at least one format'):
        StagingRoute(bucket='bucket', formats=formats)


def test_staging_region_mismatch_requires_cross_region_opt_in() -> None:
    route = StagingRoute(bucket='bucket', region='europe-west1')
    source = _pg('pg_a', region='us-east1', staging_routes=(route,))
    destination = _pg('pg_b', region='us-east1', staging_routes=(route,))

    strict = _plan(sources=(source,), destination=destination)
    assert strict.selected_route is None
    assert RejectionCode.REGION_MISMATCH in _codes(strict, STAGED)

    relaxed = _plan(
        sources=(source,),
        destination=destination,
        policy=PlannerPolicy(allow_cross_region=True),
    )
    assert relaxed.selected_route is STAGED


def test_staging_unknown_region_rejected_when_known_region_required() -> None:
    route = StagingRoute(bucket='bucket')
    source = _pg('pg_a', staging_routes=(route,))
    destination = _pg('pg_b', staging_routes=(route,))

    decision = _plan(
        sources=(source,),
        destination=destination,
        policy=PlannerPolicy(require_known_region=True),
    )

    assert decision.selected_route is None
    assert RejectionCode.UNKNOWN_REGION in _codes(decision, STAGED)


# ---------------------------------------------------------------------------
# Bounded local execution
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    ('policy', 'request_kwargs', 'expected_codes'),
    [
        (PlannerPolicy(), {}, {RejectionCode.LOCAL_EXECUTION_DISABLED}),
        (
            PlannerPolicy(bounded_local=BoundedLocalPolicy(enabled=True)),
            {},
            {RejectionCode.LOCAL_EXECUTION_UNBOUNDED},
        ),
        (
            PlannerPolicy(
                bounded_local=BoundedLocalPolicy(
                    enabled=True, max_rows=10, require_known_estimate=True
                )
            ),
            {},
            {RejectionCode.LOCAL_EXECUTION_UNBOUNDED},
        ),
        (
            PlannerPolicy(
                bounded_local=BoundedLocalPolicy(
                    enabled=True, max_rows=10, max_bytes=100
                )
            ),
            {'estimated_rows': 11, 'estimated_bytes': 50},
            {RejectionCode.LOCAL_EXECUTION_LIMIT_EXCEEDED},
        ),
        (
            PlannerPolicy(
                bounded_local=BoundedLocalPolicy(enabled=True, max_bytes=100)
            ),
            {'estimated_rows': 5, 'estimated_bytes': 1000},
            {RejectionCode.LOCAL_EXECUTION_LIMIT_EXCEEDED},
        ),
        (
            PlannerPolicy(
                bounded_local=BoundedLocalPolicy(
                    enabled=True, max_rows=10, max_bytes=100
                )
            ),
            {'estimated_rows': 10, 'estimated_bytes': 100},
            set(),
        ),
    ],
)
def test_bounded_local_fallback_policy(
    policy: PlannerPolicy,
    request_kwargs: dict[str, Any],
    expected_codes: set[RejectionCode],
) -> None:
    bounds = policy.bounded_local
    decision = _plan(
        sources=(_pg('pg_a'),),
        destination=_pg('pg_b'),
        policy=policy,
        **request_kwargs,
    )

    candidate = _candidate(decision, BOUNDED)
    assert {reason.code for reason in candidate.reasons} == expected_codes
    assert candidate.eligible is (not expected_codes)
    if bounds.is_bounded and not expected_codes:
        assert decision.selected_route is BOUNDED


@pytest.mark.parametrize(
    'kwargs',
    [
        {'max_rows': 0},
        {'max_rows': -5},
        {'max_rows': True},
        {'max_bytes': 0},
        {'max_bytes': False},
    ],
)
def test_bounded_local_policy_rejects_invalid_bounds(
    kwargs: dict[str, Any],
) -> None:
    with pytest.raises(ValueError, match='must be a positive integer'):
        BoundedLocalPolicy(enabled=True, **kwargs)


# ---------------------------------------------------------------------------
# Secret redaction, validators and result objects
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    ('raw', 'expected'),
    [
        ('password=hunter2', 'password=[REDACTED]'),
        (
            'postgres://user:p@ss@host/db',
            'postgres://[REDACTED]@host/db',
        ),
        ('user:pw@host', '[REDACTED]@host'),
        (
            'Authorization: Digest username="u", nonce="n"',
            'Authorization: [REDACTED]',
        ),
        (
            'Authorization: AWS4-HMAC-SHA256 Credential=AKIA/2020',
            'Authorization: [REDACTED]',
        ),
        ('Proxy-Authorization: Basic abc', 'Proxy-Authorization: [REDACTED]'),
        ('Authorization: Bearer abc123', 'Authorization: [REDACTED]'),
        (
            '{"authorization": "Bearer x", "keep": 1}',
            '{"authorization": [REDACTED], "keep": 1}',
        ),
        ('secretAccessKey=AKIA', 'secretAccessKey=[REDACTED]'),
        ('sessionToken=abc', 'sessionToken=[REDACTED]'),
        ('PGPASSWORD=zzz', 'PGPASSWORD=[REDACTED]'),
        ('Bearer abc123', 'Bearer [REDACTED]'),
        (
            'key1\n'
            '-----BEGIN RSA PRIVATE KEY-----\nAAA\n'
            '-----END RSA PRIVATE KEY-----\n'
            'middle\n'
            '-----BEGIN PRIVATE KEY-----\nBBB\n'
            '-----END PRIVATE KEY-----\n'
            'tail',
            'key1\n[REDACTED]\nmiddle\n[REDACTED]\ntail',
        ),
        ('-----BEGIN PRIVATE KEY-----\nunclosed', '[REDACTED]'),
        ('route: same engine; keep me', 'route: same engine; keep me'),
        (
            'schema.public_events and column "id"',
            'schema.public_events and column "id"',
        ),
    ],
)
def test_redact_secrets(raw: str, expected: str) -> None:
    assert redact_secrets(raw) == expected


def test_redact_secrets_handles_overlong_keys() -> None:
    raw = 'x' * 200 + 'password=zzz'
    redacted = redact_secrets(raw)

    assert 'zzz' not in redacted
    assert redacted.startswith('x' * 200)
    assert redacted.endswith('password=[REDACTED]')


@pytest.mark.parametrize(
    'payload',
    [
        'a:,' * 2000,
        'authorization="' * 2000,
        '-----BEGIN PRIVATE KEY-----' * 2000,
        'a_' * 2000,
    ],
)
def test_redaction_completes_in_linear_time(payload: str) -> None:
    started = time.perf_counter()
    redact_secrets(payload)
    assert time.perf_counter() - started < 0.5


def test_rejection_reason_redacts_message_and_subject() -> None:
    reason = RejectionReason(
        code=RejectionCode.MOVEMENT_DENIED,
        message='failed password=hunter2',
        subject='conn secretAccessKey=zzz',
    )

    assert 'hunter2' not in reason.message
    assert reason.subject is not None
    assert 'zzz' not in reason.subject
    assert reason.to_dict() == {
        'code': 'movement_denied',
        'message': 'failed password=[REDACTED]',
        'subject': 'conn secretAccessKey=[REDACTED]',
        'capability_source': 'policy',
    }


def test_explain_is_redacted_and_lists_rejected_routes() -> None:
    decision = _plan(sources=(_pg('pg_a'),), destination=_pg('pg_b'))

    text = decision.explain()

    assert text.startswith('Selected route: NO_ELIGIBLE_ROUTE')
    assert 'Rejected route: same_engine_sql' in text
    assert '  - isolated_connections:' in text
    assert redact_secrets(text) == text


@pytest.mark.parametrize(
    ('field', 'secret_value'),
    [
        ('conn_id', 'postgres://user:pw@host/db'),
        ('region', 'password=hunter2'),
        ('instance_key', 'api_key=abc'),
        ('connector_type', 'token=abc'),
        ('remote_fact_source', 'private_key=abc'),
    ],
)
def test_connector_capabilities_rejects_secret_material(
    field: str, secret_value: str
) -> None:
    kwargs: dict[str, Any] = {'conn_id': 'valid_conn', field: secret_value}
    with pytest.raises(ValueError, match='must not contain secret material'):
        ConnectorCapabilities(**kwargs)


@pytest.mark.parametrize(
    'kwargs',
    [
        {'bucket': 'password=zzz'},
        {'bucket': 'bucket', 'scheme': 'user:pw@host'},
        {'bucket': 'bucket', 'conn_id': 'token=abc'},
        {'bucket': 'bucket', 'region': 'private_key=abc'},
    ],
)
def test_staging_route_rejects_secret_material(kwargs: dict[str, Any]) -> None:
    with pytest.raises(ValueError, match='must not contain secret material'):
        StagingRoute(**kwargs)


@pytest.mark.parametrize(
    'kwargs',
    [
        {'source_conn_id': 'token=abc'},
        {'target_conn_id': 'password=abc'},
        {'federation_conn_id': 'user:pw@host'},
    ],
)
def test_federation_mapping_rejects_secret_material(
    kwargs: dict[str, Any],
) -> None:
    base: dict[str, Any] = {
        'source_conn_id': 'src',
        'target_conn_id': 'dst',
        'federation_conn_id': 'fed',
        'mechanism': FederationMechanism.POSTGRES_FDW,
    }
    base.update(kwargs)
    with pytest.raises(ValueError, match='must not contain secret material'):
        FederationMapping(**base)


def test_staging_route_normalizes_region_and_formats() -> None:
    route = StagingRoute(
        bucket=' bucket ',
        region=' US-East1 ',
        formats=('CSV', 'csv', ' parquet '),
    )

    assert route.bucket == 'bucket'
    assert route.region == 'us-east1'
    assert route.formats == ('csv', 'parquet')
    assert route.to_dict()['formats'] == ['csv', 'parquet']
    assert normalize_region(' EU ') == 'eu'
    assert normalize_region('   ') is None
    assert normalize_region(None) is None


def test_unknown_feature_overrides_are_rejected() -> None:
    with pytest.raises(ValueError, match='Unknown capability feature'):
        ConnectorCapabilities(conn_id='pg', feature_overrides={'nope': SUPPORTED})
    with pytest.raises(ValueError, match='Unknown capability feature'):
        _pg('pg').engine.feature_state('nope')


# ---------------------------------------------------------------------------
# Determinism and mode mapping
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    ('mode', 'expected'),
    [
        (Append(), WriteModeKind.APPEND),
        (LoadAppend(), WriteModeKind.APPEND),
        (Replace(), WriteModeKind.REPLACE),
        (LoadReplace(), WriteModeKind.REPLACE),
        (Replace(truncate=True), WriteModeKind.REPLACE_TRUNCATE),
        (LoadReaderSafeReplace(), WriteModeKind.READER_SAFE_REPLACE),
        (FailIfExists(), WriteModeKind.FAIL_IF_EXISTS),
        (Merge(conflict_columns=('id',)), WriteModeKind.MERGE),
        (LoadUpsert(conflict_columns=('id',)), WriteModeKind.MERGE),
        (DeleteInsert(where='id > 0'), WriteModeKind.DELETE_INSERT),
        (LoadDeleteInsert(where='id > 0'), WriteModeKind.DELETE_INSERT),
        (LoadPartitionSwap(column='ts'), WriteModeKind.PARTITION_SWAP),
        (ExecuteDDL(), WriteModeKind.EXECUTE_DDL),
        ('append', WriteModeKind.APPEND),
        ('reader_safe_replace', WriteModeKind.READER_SAFE_REPLACE),
        (WriteModeKind.MERGE, WriteModeKind.MERGE),
    ],
)
def test_write_mode_kind_maps_all_modes(mode: Any, expected: WriteModeKind) -> None:
    assert write_mode_kind(mode) is expected


def test_write_mode_kind_rejects_unknown_values() -> None:
    with pytest.raises(ValueError, match='Unknown write mode'):
        write_mode_kind(cast('Any', object()))
    with pytest.raises(ValueError, match='Unknown write mode'):
        write_mode_kind('not-a-mode')


def test_evaluation_is_deterministic() -> None:
    request = ExecutionRequest(
        sources=(_pg('pg_a'), _bq('bq_src')),
        destination=_bq('bq_dst'),
    )

    first = evaluate_execution_plan(request)
    second = evaluate_execution_plan(request)

    assert first.to_dict() == second.to_dict()
    assert first.explain() == second.explain()
    assert json.dumps(first.to_dict(), sort_keys=True) == json.dumps(
        second.to_dict(), sort_keys=True
    )


def test_select_execution_route_returns_candidate_or_raises() -> None:
    endpoint = _pg('pg')

    selected = select_execution_route(
        ExecutionRequest(sources=(endpoint,), destination=endpoint)
    )
    assert isinstance(selected, CandidateEvaluation)
    assert selected.route is SAME_ENGINE
    assert selected.eligible is True

    with pytest.raises(ExecutionPolicyError) as excinfo:
        select_execution_route(
            ExecutionRequest(sources=(_pg('pg_a'),), destination=_pg('pg_b'))
        )
    error = excinfo.value
    assert isinstance(error, ValueError)
    assert error.decision.is_allowed is False
    assert 'NO_ELIGIBLE_ROUTE' in str(error)
    with pytest.raises(ExecutionPolicyError):
        error.decision.require_selected()


def test_decision_tracks_remote_fact_usage() -> None:
    static = _pg('pg')
    decision = _plan(sources=(static,), destination=static)
    assert decision.remote_facts_used is False

    resolved = describe_connection(
        ConnectorCapabilities(
            conn_id='pg',
            engine=EngineKind.POSTGRES,
            provider_available=SUPPORTED,
            remote_facts_resolved=True,
            remote_fact_source='airflow_connection',
        ),
        check_provider=False,
    )
    assert _plan(sources=(resolved,), destination=resolved).remote_facts_used is True


# ---------------------------------------------------------------------------
# Trino & local DuckDB capability profiles (#64)
# ---------------------------------------------------------------------------


def test_trino_write_mode_and_route_matrix() -> None:
    trino = _endpoint(EngineKind.TRINO, 'trino_a')

    for supported_mode in (
        WriteModeKind.APPEND,
        WriteModeKind.REPLACE,
        WriteModeKind.REPLACE_TRUNCATE,
        WriteModeKind.FAIL_IF_EXISTS,
        WriteModeKind.DELETE_INSERT,
        WriteModeKind.EXECUTE_DDL,
    ):
        assert trino.resolve_write_mode(supported_mode).state is SUPPORTED
    for unsupported_mode in (
        WriteModeKind.READER_SAFE_REPLACE,
        WriteModeKind.MERGE,
        WriteModeKind.PARTITION_SWAP,
    ):
        assert trino.resolve_write_mode(unsupported_mode).state is UNSUPPORTED

    assert trino.resolve_route(SAME_ENGINE).state is SUPPORTED
    assert trino.resolve_route(FEDERATED).state is SUPPORTED
    for unsupported_route in (
        DIRECT_ARROW,
        STAGED,
        BOUNDED,
        TransferRouteKind.ALLOYDB_SYNC,
    ):
        assert trino.resolve_route(unsupported_route).state is UNSUPPORTED


def test_duckdb_all_write_modes_unsupported() -> None:
    duck = _endpoint(EngineKind.DUCKDB, 'duck_a')

    for mode_kind in WriteModeKind:
        assert duck.resolve_write_mode(mode_kind).state is UNSUPPORTED

    assert duck.resolve_route(SAME_ENGINE).state is SUPPORTED
    assert duck.resolve_route(BOUNDED).state is SUPPORTED
    for unsupported_route in (
        FEDERATED,
        DIRECT_ARROW,
        STAGED,
        TransferRouteKind.ALLOYDB_SYNC,
    ):
        assert duck.resolve_route(unsupported_route).state is UNSUPPORTED


def test_local_file_relation_kind_read_only_and_all_ops_unsupported() -> None:
    profile = get_relation_capabilities(RelationKind.LOCAL_FILE)

    assert profile.read_only is True
    assert profile.supports_dml is UNSUPPORTED
    assert profile.supports_export_job is UNSUPPORTED
    assert profile.supports_copy_job is UNSUPPORTED
    assert profile.supports_clustering is UNSUPPORTED
    assert profile.supports_rls_cls is UNSUPPORTED
    assert profile.delegates_storage_access is False
    assert profile.requires_connection_id is False


def test_trino_catalog_federation_accepted_for_trino_target() -> None:
    pg_src = _pg('pg_src')
    trino_dst = _endpoint(EngineKind.TRINO, 'trino_dst')
    mapping = _mapping(
        'pg_src', 'trino_dst', mechanism=FederationMechanism.TRINO_CATALOG
    )

    decision = _plan(
        sources=(pg_src,),
        destination=trino_dst,
        federation_mappings=(mapping,),
    )
    assert decision.is_allowed is True
    assert decision.selected_route is FEDERATED


def test_duckdb_target_forbids_implicit_local_download_from_remote_source() -> None:
    pg_src = _pg('pg_src')
    duck_dst = _endpoint(EngineKind.DUCKDB, 'duck_dst')
    policy = PlannerPolicy(
        movement=MovementMode.ALLOW,
        allow_cross_region=True,
        bounded_local=BoundedLocalPolicy(enabled=True, max_rows=100, max_bytes=1024),
    )

    decision = _plan(sources=(pg_src,), destination=duck_dst, policy=policy)

    assert decision.is_allowed is False
    assert decision.selected_route is None
    for route in PHYSICAL_ROUTES:
        assert RejectionCode.IMPLICIT_LOCAL_DOWNLOAD_FORBIDDEN in _codes(
            decision, route
        )
