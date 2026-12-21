"""Offline unit tests for versioned execution plan fingerprinting (#86)."""

from __future__ import annotations

import json
import math
import subprocess
import sys
from dataclasses import replace
from datetime import UTC, date, datetime, time, timedelta, timezone
from decimal import Decimal
from enum import StrEnum
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest

from airsql.definition import SQLTransformationDefinition, StaticSQL
from airsql.modes import SCD2, Append, ExecuteDDL, FailIfExists, Merge
from airsql.planner.capabilities import EngineKind
from airsql.planner.fingerprint import (
    PLAN_FINGERPRINT_ALGORITHM,
    PLAN_FINGERPRINT_SCHEMA,
    PLAN_FINGERPRINT_VERSION,
    ApprovalStatus,
    ApprovalToken,
    DefinitionIdentity,
    ExecutionIdentityEnvelope,
    ExecutionPlanFingerprint,
    ExecutionPlanSpec,
    PlanComponent,
    RunFreshnessIdentity,
    SensitiveParameterPolicy,
    StaleApprovalError,
    _canonicalize_write_mode_component,
    _compute_approval_token_id,
    _compute_plan_digest,
    canonical_json,
    canonicalize_plan_value,
    compare_plan_fingerprints,
    compute_definition_identity,
    create_approval_token,
    fingerprint_execution_plan,
    fingerprint_from_definition,
    normalize_semantic_sql,
    verify_approval_token,
)
from airsql.table import Table


class _SampleEnum(StrEnum):
    ALPHA = 'alpha'
    BETA = 'beta'


def _base_spec(**overrides: Any) -> ExecutionPlanSpec:
    defaults: dict[str, Any] = {
        'sql': 'SELECT id, amount FROM orders WHERE ds = :ds',
        'bindings': {'source_conn': 'pg_prod', 'target': 'analytics.orders'},
        'schema': [
            {'name': 'id', 'type': 'INT64'},
            {'name': 'amount', 'type': 'FLOAT64'},
        ],
        'schema_contract': {'evolution': 'strict'},
        'policy': {'routing_mode': 'direct', 'max_rows': 1000},
        'engine': EngineKind.POSTGRES,
        'write_mode': Append(),
        'artifacts': {'staging_prefix': 'gs://bucket/prefix'},
        'parameters': {'ds': '2026-01-01'},
        'definition_digest': 'a' * 64,
    }
    defaults.update(overrides)
    return ExecutionPlanSpec(**defaults)


def _base_plan(**overrides: Any) -> ExecutionPlanFingerprint:
    return fingerprint_execution_plan(_base_spec(**overrides))


def _base_run(**overrides: Any) -> RunFreshnessIdentity:
    defaults: dict[str, Any] = {
        'dag_id': 'orders_dag',
        'run_id': 'scheduled__2026-01-01T00:00:00+00:00',
        'task_id': 'load_orders',
        'map_index': -1,
        'logical_date': '2026-01-01T00:00:00+00:00',
        'data_interval_start': '2026-01-01T00:00:00+00:00',
        'data_interval_end': '2026-01-02T00:00:00+00:00',
        'source_freshness': {'orders': '2026-01-01T00:05:00+00:00'},
    }
    defaults.update(overrides)
    return RunFreshnessIdentity(**defaults)


def _all_component_digests(fill: str = '0') -> dict[str, str]:
    return {comp.value: fill * 64 for comp in PlanComponent}


def _assert_no_canary(payload: Any, canaries: list[str]) -> None:
    serialized = (
        payload if isinstance(payload, str) else json.dumps(payload, sort_keys=True)
    )
    for canary in canaries:
        assert canary not in serialized, f'Leaked secret canary {canary!r}'


def _build_pem_canary(body: str) -> str:
    begin = '-----BEGIN PRIVATE KEY-----'
    end = '-----END PRIVATE KEY-----'
    return f'{begin}\n{body}\n{end}'


# ---------------------------------------------------------------------------
# 1. Versioning & round-trip validation
# ---------------------------------------------------------------------------


def test_version_constants() -> None:
    assert PLAN_FINGERPRINT_VERSION == 1
    assert PLAN_FINGERPRINT_SCHEMA == 'airsql.execution_plan_fingerprint.v1'
    assert PLAN_FINGERPRINT_ALGORITHM == 'sha256'


def test_execution_plan_fingerprint_round_trip() -> None:
    plan = _base_plan()
    data = plan.to_dict()
    assert data['schema'] == PLAN_FINGERPRINT_SCHEMA
    assert data['fingerprint_version'] == PLAN_FINGERPRINT_VERSION
    assert data['algorithm'] == PLAN_FINGERPRINT_ALGORITHM
    restored = ExecutionPlanFingerprint.from_dict(data)
    assert restored == plan
    assert restored is not None
    assert restored.short_digest == plan.digest[:32]
    assert restored.versioned_digest == f'v1:{plan.digest}'
    assert restored.component_digest('sql') == plan.component_digest(PlanComponent.SQL)
    assert restored.short_component_digests['sql'] == plan.component_digest('sql')[:16]


def test_definition_and_run_identity_round_trips() -> None:
    defn = compute_definition_identity({
        'operation': 'append',
        'provider': {'kind': 'static', 'sql': 'SELECT 1'},
    })
    assert DefinitionIdentity.from_dict(defn.to_dict()) == defn
    assert (
        DefinitionIdentity.from_dict({'digest': 'abc', 'fingerprint_version': 99})
        is None
    )
    assert DefinitionIdentity.from_dict('not-a-mapping') is None

    run = _base_run()
    assert RunFreshnessIdentity.from_dict(run.to_dict()) == run
    assert RunFreshnessIdentity.from_dict({'dag_id': 'd', 'run_id': 'r'}) is None
    assert (
        RunFreshnessIdentity.from_dict({
            'dag_id': 'd',
            'run_id': 'r',
            'task_id': 't',
            'map_index': True,
        })
        is None
    )


def test_approval_token_round_trip() -> None:
    plan = _base_plan()
    run = _base_run()
    issued = datetime(2026, 1, 1, 12, 0, tzinfo=UTC)
    expires = issued + timedelta(hours=2)
    token = create_approval_token(
        plan,
        approved_by='reviewer@example.com',
        reason='verified schema change',
        run_identity=run,
        issued_at=issued,
        expires_at=expires,
        metadata={'ticket': 'DATA-42', 'retries': 0, 'dry_run': False},
    )
    restored = ApprovalToken.from_dict(token.to_dict())
    assert restored == token


def test_execution_plan_fingerprint_rejects_malformed_dicts() -> None:
    valid = _base_plan().to_dict()

    bad_schema = {**valid, 'schema': 'airsql.execution_plan_fingerprint.v0'}
    assert ExecutionPlanFingerprint.from_dict(bad_schema) is None

    bad_version = {**valid, 'fingerprint_version': 2}
    assert ExecutionPlanFingerprint.from_dict(bad_version) is None

    bool_version = {**valid, 'fingerprint_version': True}
    assert ExecutionPlanFingerprint.from_dict(bool_version) is None

    bad_algo = {**valid, 'algorithm': 'md5'}
    assert ExecutionPlanFingerprint.from_dict(bad_algo) is None

    short_digest = {**valid, 'digest': 'a' * 32}
    assert ExecutionPlanFingerprint.from_dict(short_digest) is None

    upper_digest = {**valid, 'digest': valid['digest'].upper()}
    assert ExecutionPlanFingerprint.from_dict(upper_digest) is None

    mismatched_digest = {**valid, 'digest': '0' * 64}
    assert ExecutionPlanFingerprint.from_dict(mismatched_digest) is None

    missing_comp = dict(valid)
    missing_comp['component_digests'] = {
        k: v for k, v in valid['component_digests'].items() if k != 'artifacts'
    }
    assert ExecutionPlanFingerprint.from_dict(missing_comp) is None

    upper_comp = dict(valid)
    upper_comp['component_digests'] = {
        **valid['component_digests'],
        'sql': valid['component_digests']['sql'].upper(),
    }
    assert ExecutionPlanFingerprint.from_dict(upper_comp) is None

    short_comp = dict(valid)
    short_comp['component_digests'] = {
        **valid['component_digests'],
        'sql': 'b' * 32,
    }
    assert ExecutionPlanFingerprint.from_dict(short_comp) is None


def test_approval_token_from_dict_allows_other_versions_but_validates_hex() -> None:
    plan = _base_plan()
    token = create_approval_token(
        plan,
        issued_at=datetime(2026, 1, 1, 0, 0, tzinfo=UTC),
    )
    raw = token.to_dict()

    # Different fingerprint_version is accepted so verify_approval_token can report VERSION_MISMATCH.
    other_ver_raw = {**raw, 'fingerprint_version': 99, 'plan_digest': 'c' * 64}
    parsed = ApprovalToken.from_dict(other_ver_raw)
    assert parsed is not None
    assert parsed.fingerprint_version == 99

    # Still rejects invalid hex digests, uppercase hex, mismatched v1 digest, or missing components.
    assert ApprovalToken.from_dict({**other_ver_raw, 'plan_digest': 'c' * 32}) is None
    assert ApprovalToken.from_dict({**other_ver_raw, 'plan_digest': 'C' * 64}) is None
    assert (
        ApprovalToken.from_dict({
            **other_ver_raw,
            'component_digests': {
                **raw['component_digests'],
                'sql': 'D' * 64,
            },
        })
        is None
    )
    assert ApprovalToken.from_dict({**raw, 'plan_digest': '0' * 64}) is None
    missing_comp = {k: v for k, v in raw['component_digests'].items() if k != 'policy'}
    assert ApprovalToken.from_dict({**raw, 'component_digests': missing_comp}) is None


def test_compute_plan_digest_mismatch_raises_on_direct_init() -> None:
    components = {comp: '1' * 64 for comp in PlanComponent}
    expected = _compute_plan_digest(components)
    assert len(expected) == 64
    with pytest.raises(ValueError, match='does not match canonical digest'):
        ExecutionPlanFingerprint(digest='2' * 64, component_digests=components)


# ---------------------------------------------------------------------------
# 2. Canonical serialization stability
# ---------------------------------------------------------------------------


def test_canonical_serialization_equivalence() -> None:
    p_a = _base_plan(
        policy={'a': 1, 'nested': {'x': 10, 'y': 20}},
        parameters={
            'tags': {'z', 'a', 'm'},
            'num': -0.0,
            'dec': Decimal('1.00'),
            'ts': datetime(2026, 5, 1, 10, 0, tzinfo=UTC),
            'kind': _SampleEnum.ALPHA,
        },
    )
    p_b = _base_plan(
        policy={'nested': {'y': 20, 'x': 10}, 'a': 1},
        parameters={
            'kind': 'alpha',
            'ts': datetime(2026, 5, 1, 12, 0, tzinfo=timezone(timedelta(hours=2))),
            'dec': Decimal(1),
            'num': 0.0,
            'tags': frozenset({'m', 'z', 'a'}),
        },
    )
    assert p_a.digest == p_b.digest
    assert p_a.component_digests == p_b.component_digests


def test_distinct_empty_mode_dataclasses_and_order_sensitive_sequences() -> None:
    d_append = _base_plan(write_mode=Append())
    d_fail = _base_plan(write_mode=FailIfExists())
    d_ddl = _base_plan(write_mode=ExecuteDDL())
    assert len({d_append.digest, d_fail.digest, d_ddl.digest}) == 3

    p_list_ab = _base_plan(parameters={'cols': ['a', 'b']})
    p_list_ba = _base_plan(parameters={'cols': ['b', 'a']})
    p_tuple_ab = _base_plan(parameters={'cols': ('a', 'b')})
    p_tuple_ba = _base_plan(parameters={'cols': ('b', 'a')})
    assert p_list_ab.digest != p_list_ba.digest
    assert p_tuple_ab.digest != p_tuple_ba.digest
    assert p_list_ab.digest == p_tuple_ab.digest


def test_scd2_write_mode_canonicalization_and_fingerprinting() -> None:
    scd2_z = SCD2(
        business_keys=('id',),
        tracked_columns=('tier',),
        effective_at='2026-01-01T00:00:00Z',
    )
    scd2_offset = SCD2(
        business_keys=('id',),
        tracked_columns=('tier',),
        effective_at=datetime(2026, 1, 1, 2, 0, tzinfo=timezone(timedelta(hours=2))),
    )

    canonical_payload = _canonicalize_write_mode_component(
        scd2_z,
        engine=EngineKind.POSTGRES,
        sensitive_policy=SensitiveParameterPolicy.HASH,
    )
    assert canonical_payload['kind'] == 'scd2'

    p_scd2_z = _base_plan(write_mode=scd2_z)
    p_scd2_offset = _base_plan(write_mode=scd2_offset)
    p_append = _base_plan(write_mode=Append())
    p_merge = _base_plan(write_mode=Merge(conflict_columns=('id',)))

    assert p_scd2_z.digest == p_scd2_offset.digest
    assert p_scd2_z.component_digest(
        PlanComponent.WRITE_MODE
    ) == p_scd2_offset.component_digest(PlanComponent.WRITE_MODE)
    assert len({p_scd2_z.digest, p_append.digest, p_merge.digest}) == 3
    assert (
        len({
            p_scd2_z.component_digest(PlanComponent.WRITE_MODE),
            p_append.component_digest(PlanComponent.WRITE_MODE),
            p_merge.component_digest(PlanComponent.WRITE_MODE),
        })
        == 3
    )

    base_col_mode = SCD2(
        business_keys=('id',),
        tracked_columns=('tier',),
        open_valid_to='2099-12-31T00:00:00Z',
        is_current_column='is_current',
        effective_at_column='updated_at',
        duplicate_key_policy='error',
        late_arrival_policy='error',
        deduplicate_order_by=None,
    )
    base_col_plan = _base_plan(write_mode=base_col_mode)
    variants = [
        replace(base_col_mode, tracked_columns=('tier', 'region')),
        replace(base_col_mode, open_valid_to='9999-12-31T00:00:00Z'),
        replace(base_col_mode, is_current_column='current_flag'),
        replace(base_col_mode, duplicate_key_policy='deduplicate_latest'),
        replace(base_col_mode, late_arrival_policy='ignore'),
        replace(base_col_mode, business_keys=('id', 'tenant_id')),
        replace(base_col_mode, deduplicate_order_by=('seq',)),
    ]
    for variant in variants:
        variant_plan = _base_plan(write_mode=variant)
        assert variant_plan.component_digest(
            PlanComponent.WRITE_MODE
        ) != base_col_plan.component_digest(PlanComponent.WRITE_MODE)
        assert variant_plan.digest != base_col_plan.digest

    other_eff_plan = _base_plan(
        write_mode=SCD2(
            business_keys=('id',),
            tracked_columns=('tier',),
            effective_at='2026-01-02T00:00:00Z',
        )
    )
    assert other_eff_plan.component_digest(
        PlanComponent.WRITE_MODE
    ) != p_scd2_z.component_digest(PlanComponent.WRITE_MODE)
    assert other_eff_plan.digest != p_scd2_z.digest

    definition = SQLTransformationDefinition(
        operation='write',
        provider=StaticSQL(sql="SELECT 1 AS id, 'gold' AS tier"),
        source_conn='pg_prod',
        output=Table(conn_id='pg_prod', table_name='analytics.dst', db_type='postgres'),
        write_mode=scd2_z,
    )
    write_mode_dict = definition.to_dict()['write_mode']
    assert isinstance(write_mode_dict, dict)
    assert write_mode_dict['type'] == 'SCD2'
    dict_payload = _canonicalize_write_mode_component(
        write_mode_dict,
        engine=EngineKind.POSTGRES,
        sensitive_policy=SensitiveParameterPolicy.HASH,
    )
    assert dict_payload['kind'] == 'scd2'
    fp_from_def = fingerprint_from_definition(definition)
    fp_from_dict_mode = _base_plan(write_mode=write_mode_dict)
    assert fp_from_def.component_digest(
        PlanComponent.WRITE_MODE
    ) == fp_from_dict_mode.component_digest(PlanComponent.WRITE_MODE)
    assert fp_from_dict_mode.component_digest(
        PlanComponent.WRITE_MODE
    ) != p_append.component_digest(PlanComponent.WRITE_MODE)


def test_unknown_plain_object_has_no_memory_address() -> None:
    c1 = canonicalize_plan_value(object())
    c2 = canonicalize_plan_value(object())
    assert c1 == {'__type__': 'builtins.object'}
    assert c2 == {'__type__': 'builtins.object'}
    assert '0x' not in canonical_json(c1)


def test_special_values_serialize_deterministically() -> None:
    samples = [
        math.nan,
        math.inf,
        -math.inf,
        Decimal('NaN'),
        Decimal('Infinity'),
        Decimal('-Infinity'),
        b'hello',
        bytearray(b'hello'),
        memoryview(b'hello'),
        timedelta(days=1, seconds=2, microseconds=3),
        date(2026, 2, 3),
        time(14, 15, 16),
        Path('sql/orders.sql'),
    ]
    encoded_a = [canonical_json(canonicalize_plan_value(item)) for item in samples]
    encoded_b = [canonical_json(canonicalize_plan_value(item)) for item in samples]
    assert encoded_a == encoded_b
    assert canonicalize_plan_value(b'hello') == canonicalize_plan_value(
        bytearray(b'hello')
    )
    assert canonicalize_plan_value(b'hello') == canonicalize_plan_value(
        memoryview(b'hello')
    )
    assert canonicalize_plan_value(math.nan) == {'$float': 'nan'}
    assert canonicalize_plan_value(math.inf) == {'$float': 'inf'}
    assert canonicalize_plan_value(-math.inf) == {'$float': '-inf'}
    assert canonicalize_plan_value(Decimal('NaN')) == {'$decimal': 'nan'}
    assert canonicalize_plan_value(Decimal('Infinity')) == {'$decimal': 'inf'}
    assert canonicalize_plan_value(Decimal('-Infinity')) == {'$decimal': '-inf'}


# ---------------------------------------------------------------------------
# 3. Semantic SQL normalization
# ---------------------------------------------------------------------------


def test_normalize_sql_whitespace_and_semicolons() -> None:
    assert normalize_semantic_sql(None) is None
    assert normalize_semantic_sql('   \n\t ;;;  -- trailing\n') == ''
    assert (
        normalize_semantic_sql('  SELECT   1 \n\t FROM   t ;;;  ') == 'SELECT 1 FROM t'
    )
    assert normalize_semantic_sql('SELECT 1; -- c') == 'SELECT 1'
    assert normalize_semantic_sql('SELECT 1;  SELECT  2;;;') == 'SELECT 1; SELECT 2'


def test_normalize_sql_comments_per_dialect() -> None:
    # -- line comment at EOF without newline
    assert normalize_semantic_sql('SELECT 1 -- eof') == 'SELECT 1'

    # Nested block comments: PG strips nested; BQ stops at first */
    nested = 'SELECT /* outer /* inner */ still outer */ 1'
    assert normalize_semantic_sql(nested, engine=EngineKind.POSTGRES) == 'SELECT 1'
    bq_nested = normalize_semantic_sql(nested, engine=EngineKind.BIGQUERY)
    assert bq_nested is not None
    assert 'still outer' in bq_nested

    # '#' is a line comment in BQ, preserved as operator in PG
    hash_sql = 'SELECT a # b\nFROM t'
    assert (
        normalize_semantic_sql(hash_sql, engine=EngineKind.BIGQUERY)
        == 'SELECT a FROM t'
    )
    assert (
        normalize_semantic_sql(hash_sql, engine=EngineKind.POSTGRES)
        == 'SELECT a # b FROM t'
    )


def test_normalize_sql_preserves_literals_and_identifiers() -> None:
    pg_cases = [
        "SELECT 'SELECT  -- not a comment'",
        "SELECT '/* keep */'",
        "SELECT 'hello   world'",
        "SELECT 'it''s   fine'",
        "SELECT E'it\\'s  -- kept'",
        'SELECT $$  -- kept  $$',
        'SELECT $tag$/* kept */$tag$',
    ]
    for sql in pg_cases:
        assert normalize_semantic_sql(sql, engine=EngineKind.POSTGRES) == sql

    # a$b$ is not a dollar-quote boundary, so trailing comment is still stripped.
    assert (
        normalize_semantic_sql('SELECT a$b$ /* strip */', engine=EngineKind.POSTGRES)
        == 'SELECT a$b$'
    )

    # BigQuery prefixed & triple-quoted strings + backtick identifiers
    bq_cases = [
        "SELECT r'raw  -- kept'",
        "SELECT b'bin  /* kept */'",
        "SELECT rb'rb  -- kept'",
        "SELECT '''multi   line\n-- kept'''",
        'SELECT """multi   line\n/* kept */"""',
        'SELECT "My  Col"',
        'SELECT `my.col`',
    ]
    for sql in bq_cases:
        assert normalize_semantic_sql(sql, engine=EngineKind.BIGQUERY) == sql


def test_normalize_sql_comment_separation_never_merges_tokens() -> None:
    with_comment = normalize_semantic_sql('SELECT/*c*/1', engine=EngineKind.POSTGRES)
    plain = normalize_semantic_sql('SELECT 1', engine=EngineKind.POSTGRES)
    merged = normalize_semantic_sql('SELECT1', engine=EngineKind.POSTGRES)
    assert with_comment == plain
    assert with_comment != merged


@pytest.mark.parametrize(
    ('sql_a', 'sql_b'),
    [
        ("SELECT 'a\\' -- x', 1", "SELECT 'a\\' -- y', 99"),
        ('SELECT "a\\" -- x", 1', 'SELECT "a\\" -- y", 99'),
        ('SELECT `a\\` -- x`, 1', 'SELECT `a\\` -- y`, 99'),
        ('SELECT 1 # c\n, 2', 'SELECT 1 # c , 2'),
        ('SELECT 2 /* /* */ * 3 /* */', 'SELECT 2'),
    ],
)
def test_normalize_sql_unknown_engine_conservative_fallback(
    sql_a: str,
    sql_b: str,
) -> None:
    norm_a = normalize_semantic_sql(sql_a, engine=EngineKind.UNKNOWN)
    norm_b = normalize_semantic_sql(sql_b, engine=EngineKind.UNKNOWN)
    assert norm_a != norm_b


# ---------------------------------------------------------------------------
# 4. Per-component invalidation diagnostics & fail-closed comparisons
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    ('component', 'override'),
    [
        (PlanComponent.SQL, {'sql': 'SELECT id FROM orders WHERE ds = :ds'}),
        (
            PlanComponent.BINDINGS,
            {'bindings': {'source_conn': 'pg_stage', 'target': 'analytics.orders'}},
        ),
        (PlanComponent.SCHEMA, {'schema': [{'name': 'id', 'type': 'STRING'}]}),
        (PlanComponent.POLICY, {'policy': {'routing_mode': 'staged', 'max_rows': 500}}),
        (PlanComponent.ENGINE, {'engine': EngineKind.BIGQUERY}),
        (PlanComponent.WRITE_MODE, {'write_mode': FailIfExists()}),
        (
            PlanComponent.ARTIFACTS,
            {'artifacts': {'staging_prefix': 'gs://other/prefix'}},
        ),
    ],
)
def test_each_component_change_invalidates_only_itself(
    component: PlanComponent,
    override: dict[str, Any],
) -> None:
    baseline = _base_plan()
    drifted = _base_plan(**override)
    assert drifted.digest != baseline.digest
    for comp in PlanComponent:
        if comp is component:
            assert drifted.component_digest(comp) != baseline.component_digest(comp)
        else:
            assert drifted.component_digest(comp) == baseline.component_digest(comp)

    cmp = compare_plan_fingerprints(baseline, drifted)
    assert cmp.matched is False
    assert cmp.changed_components == (component,)
    assert len(cmp.component_diffs) == 1
    assert cmp.component_diffs[0].component is component
    assert component.value in cmp.explain()


def test_multi_component_drift_reports_sorted_components() -> None:
    baseline = _base_plan()
    drifted = _base_plan(
        write_mode=FailIfExists(),
        artifacts={'staging_prefix': 'gs://new'},
        sql='SELECT 99',
    )
    cmp = compare_plan_fingerprints(baseline, drifted)
    assert cmp.matched is False
    assert cmp.changed_components == (
        PlanComponent.ARTIFACTS,
        PlanComponent.SQL,
        PlanComponent.WRITE_MODE,
    )


@pytest.mark.parametrize(('left', 'right'), [({}, {}), ('', ''), ('ab', 'ab')])
def test_fail_closed_empty_and_invalid_comparisons(
    left: Any,
    right: Any,
) -> None:
    cmp = compare_plan_fingerprints(left, right)
    assert cmp.matched is False
    assert cmp.reason == 'empty_or_invalid_digest'


def test_digest_prefix_and_legacy_matching_rules() -> None:
    plan = _base_plan()

    # Overall digest rejects prefix shorter than 32 chars.
    assert compare_plan_fingerprints(plan.digest[:16], plan).matched is False
    assert plan.matches(plan.digest[:16]) is False

    # Legacy exact 32-char and 64-char hex matches succeed.
    assert compare_plan_fingerprints(plan.digest[:32], plan.digest[:32]).matched is True
    assert compare_plan_fingerprints(plan.digest, plan.digest).matched is True
    assert compare_plan_fingerprints(plan.digest[:32], plan.digest).matched is False

    # Component prefix matching accepts {16, 32, 64} and rejects other lengths.
    sql_digest = plan.component_digest(PlanComponent.SQL)
    for length in (16, 32, 64):
        cmp = compare_plan_fingerprints(
            plan.digest,
            plan,
            expected_component_digests={'sql': sql_digest[:length]},
        )
        assert cmp.matched is True, f'Expected component length {length} to match'

    for bad_length in (8, 15, 17, 31, 63, 65):
        bad_prefix = (sql_digest * 2)[:bad_length]
        cmp = compare_plan_fingerprints(
            plan.digest,
            plan,
            expected_component_digests={'sql': bad_prefix},
        )
        assert cmp.matched is False
        assert cmp.changed_components == (PlanComponent.SQL,)


# ---------------------------------------------------------------------------
# 5. Secret protection & redaction
# ---------------------------------------------------------------------------


def test_secret_canaries_never_leak_across_outputs() -> None:
    pem_body = 'MIIEvQIBADANBgkqhkiG9w0BAQEF_CANARY_PEM'
    canaries = [
        'canary_password_1',
        'canary_api_key_2',
        'canary_token_3',
        'canary_private_key_4',
        'canary_privateKey_5',
        'canary_apiKey_6',
        'canary_accessKey_7',
        'canary_serviceAccount_8',
        'canary_authHeader_9',
        'canary_connUri_10',
        pem_body,
        'canary_bearer_value_11',
        'supersecret_uri_pw_12',
        'canary_basic_b64_13',
    ]
    params = {
        'password': 'canary_password_1',
        'api_key': 'canary_api_key_2',
        'token': 'canary_token_3',
        'private_key': 'canary_private_key_4',
        'privateKey': 'canary_privateKey_5',
        'apiKey': 'canary_apiKey_6',
        'accessKey': 'canary_accessKey_7',
        'serviceAccount': 'canary_serviceAccount_8',
        'authHeader': 'canary_authHeader_9',
        'connUri': 'canary_connUri_10',
        'pem': _build_pem_canary(pem_body),
        'note': 'Bearer canary_bearer_value_11',
        'dsn': 'postgres://user:supersecret_uri_pw_12@host/db',
        'header': 'Authorization: Basic canary_basic_b64_13',
    }
    plan = _base_plan(
        sql="SELECT 'postgres://user:supersecret_uri_pw_12@host/db'",
        bindings={'conn_uri': 'postgres://user:supersecret_uri_pw_12@host/db'},
        parameters=params,
        sensitive_parameter_policy=SensitiveParameterPolicy.HASH,
    )
    drifted = _base_plan(
        sql='SELECT 1',
        parameters={**params, 'password': 'other_password_canary'},
        sensitive_parameter_policy=SensitiveParameterPolicy.HASH,
    )
    _assert_no_canary(plan.to_dict(), canaries)
    _assert_no_canary(compare_plan_fingerprints(plan, drifted).explain(), canaries)

    token = create_approval_token(
        plan,
        approved_by='Authorization: Basic canary_basic_b64_13',
        reason='Bearer canary_bearer_value_11',
        metadata=params,
        issued_at=datetime(2026, 1, 1, 0, 0, tzinfo=UTC),
    )
    _assert_no_canary(token.to_dict(), canaries)

    verification = verify_approval_token(
        token,
        drifted,
        now=datetime(2026, 1, 1, 0, 1, tzinfo=UTC),
    )
    _assert_no_canary(verification.explain(), canaries)
    with pytest.raises(StaleApprovalError) as exc_info:
        verification.require_valid()
    _assert_no_canary(str(exc_info.value), canaries)


def test_sensitive_parameter_policies_hash_exclude_redact() -> None:
    secret_a = 'secret_value_alpha_111'  # noqa: S105
    secret_b = 'secret_value_beta_222'  # noqa: S105

    # HASH detects rotation in parameters, bindings, write_mode, engine, and sql.
    for field_name, val_a, val_b in [
        ('parameters', {'api_key': secret_a}, {'api_key': secret_b}),
        ('bindings', {'token': secret_a}, {'token': secret_b}),
        (
            'write_mode',
            {'where': f"k = 'Bearer {secret_a}'"},
            {'where': f"k = 'Bearer {secret_b}'"},
        ),
        (
            'engine',
            {'auth_header': f'Basic {secret_a}'},
            {'auth_header': f'Basic {secret_b}'},
        ),
        ('sql', f"SELECT 'Bearer {secret_a}'", f"SELECT 'Bearer {secret_b}'"),
    ]:
        pa = _base_plan(
            **{field_name: val_a},
            sensitive_parameter_policy=SensitiveParameterPolicy.HASH,
        )
        pb = _base_plan(
            **{field_name: val_b},
            sensitive_parameter_policy=SensitiveParameterPolicy.HASH,
        )
        assert pa.digest != pb.digest, f'HASH should detect rotation in {field_name}'
        _assert_no_canary(pa.to_dict(), [secret_a, secret_b])

    # EXCLUDE omits sensitive keys from mappings and ignores rotation.
    excluded_a = canonicalize_plan_value(
        {'keep': 1, 'api_key': secret_a},
        sensitive_policy=SensitiveParameterPolicy.EXCLUDE,
    )
    excluded_b = canonicalize_plan_value(
        {'keep': 1, 'api_key': secret_b},
        sensitive_policy=SensitiveParameterPolicy.EXCLUDE,
    )
    assert excluded_a == {'keep': 1}
    assert excluded_b == {'keep': 1}

    # REDACT keeps sensitive keys with '[REDACTED]' and stays stable across rotation.
    redacted_a = canonicalize_plan_value(
        {'keep': 1, 'api_key': secret_a},
        sensitive_policy=SensitiveParameterPolicy.REDACT,
    )
    redacted_b = canonicalize_plan_value(
        {'keep': 1, 'api_key': secret_b},
        sensitive_policy=SensitiveParameterPolicy.REDACT,
    )
    assert redacted_a == {'keep': 1, 'api_key': '[REDACTED]'}
    assert redacted_a == redacted_b

    plan_exc_a = _base_plan(
        parameters={'keep': 1, 'api_key': secret_a},
        sensitive_parameter_policy=SensitiveParameterPolicy.EXCLUDE,
    )
    plan_exc_b = _base_plan(
        parameters={'keep': 1, 'api_key': secret_b},
        sensitive_parameter_policy=SensitiveParameterPolicy.EXCLUDE,
    )
    assert plan_exc_a.digest == plan_exc_b.digest

    plan_red_a = _base_plan(
        parameters={'keep': 1, 'api_key': secret_a},
        sensitive_parameter_policy=SensitiveParameterPolicy.REDACT,
    )
    plan_red_b = _base_plan(
        parameters={'keep': 1, 'api_key': secret_b},
        sensitive_parameter_policy=SensitiveParameterPolicy.REDACT,
    )
    assert plan_red_a.digest == plan_red_b.digest

    # URI password rotation in bindings is safely redacted.
    uri_a = canonicalize_plan_value(
        {'endpoint': f'postgres://svc:{secret_a}@db.internal/app'},
        sensitive_policy=SensitiveParameterPolicy.REDACT,
    )
    uri_b = canonicalize_plan_value(
        {'endpoint': f'postgres://svc:{secret_b}@db.internal/app'},
        sensitive_policy=SensitiveParameterPolicy.REDACT,
    )
    assert uri_a == uri_b
    _assert_no_canary(uri_a, [secret_a, secret_b])


# ---------------------------------------------------------------------------
# 6. 3-way identity separation & NEVER skipping a new DAG run
# ---------------------------------------------------------------------------


def test_three_way_identity_domain_separation() -> None:
    defn = compute_definition_identity({
        'operation': 'append',
        'provider': {'kind': 'static', 'sql': 'SELECT 1'},
    })
    plan = _base_plan(sql='SELECT 1', definition_digest=defn.digest)
    run = _base_run()
    assert len({defn.digest, plan.digest, run.digest}) == 3


def test_definition_identity_excludes_runtime_keys() -> None:
    base = {'operation': 'append', 'provider': {'kind': 'static', 'sql': 'SELECT 1'}}
    with_runtime = {
        **base,
        'dag_id': 'dag_a',
        'run_id': 'run_1',
        'task_id': 'task_1',
        'map_index': 2,
        'try_number': 3,
        'logical_date': '2026-01-01T00:00:00+00:00',
        'data_interval_start': '2026-01-01T00:00:00+00:00',
        'data_interval_end': '2026-01-02T00:00:00+00:00',
        'source_freshness': {'src': 'v1'},
        'parameters': {'ds': '2026-01-01'},
        'runtime_parameters': {'limit': 10},
    }
    assert compute_definition_identity(base).digest == (
        compute_definition_identity(with_runtime).digest
    )


def test_run_freshness_identity_excludes_try_number() -> None:
    ti1 = SimpleNamespace(
        dag_id='d', run_id='r', task_id='t', map_index=0, try_number=1
    )
    ti2 = SimpleNamespace(
        dag_id='d', run_id='r', task_id='t', map_index=0, try_number=4
    )
    r1 = RunFreshnessIdentity.from_task_identity(ti1)
    r2 = RunFreshnessIdentity.from_task_identity(ti2)
    assert r1.digest == r2.digest
    assert r1.same_run_instance(r2) is True


def test_fingerprint_from_definition_infers_engine_dialect() -> None:
    out_bq = {
        'operation': 'append',
        'provider': {'kind': 'static', 'sql': 'SELECT 1 # bq comment\nFROM t'},
        'output': {'db_type': 'bigquery'},
    }
    fp_bq = fingerprint_from_definition(out_bq)
    assert fp_bq.definition_digest == compute_definition_identity(out_bq).digest

    # Same SQL without '# bq comment' matches when output db_type infers BIGQUERY.
    out_bq_clean = {**out_bq, 'provider': {'kind': 'static', 'sql': 'SELECT 1 FROM t'}}
    assert fp_bq.component_digest(PlanComponent.SQL) == (
        fingerprint_from_definition(out_bq_clean).component_digest(PlanComponent.SQL)
    )

    # Fallback inference from inputs[0].table.db_type
    in_pg = {
        'operation': 'append',
        'provider': {'kind': 'static', 'sql': 'SELECT a # b\nFROM t'},
        'inputs': [{'table': {'db_type': 'postgres'}}],
        'output': None,
    }
    in_pg_no_hash = {**in_pg, 'provider': {'kind': 'static', 'sql': 'SELECT a FROM t'}}
    assert fingerprint_from_definition(in_pg).component_digest(PlanComponent.SQL) != (
        fingerprint_from_definition(in_pg_no_hash).component_digest(PlanComponent.SQL)
    )


def test_execution_identity_envelope_reuse_rules() -> None:
    defn = compute_definition_identity('SELECT 1')
    plan = _base_plan(sql='SELECT 1', definition_digest=defn.digest)
    run = _base_run()
    env = ExecutionIdentityEnvelope(plan=plan, definition=defn, run=run)

    # Exact same run + plan -> reuse allowed.
    same = env.can_reuse_prior_execution(
        ExecutionIdentityEnvelope(plan=plan, definition=defn, run=run)
    )
    assert same.can_reuse is True
    assert same.reason == 'matching_run_and_plan'

    # NEW DAG run with identical SQL, definition, and plan -> NEVER reused.
    next_run = ExecutionIdentityEnvelope(
        plan=plan,
        definition=defn,
        run=_base_run(run_id='scheduled__2026-01-02T00:00:00+00:00'),
    )
    new_run_decision = next_run.can_reuse_prior_execution(env)
    assert new_run_decision.can_reuse is False
    assert new_run_decision.reason == 'new_dag_run'

    # Different map_index -> rejected.
    mapped = ExecutionIdentityEnvelope(
        plan=plan,
        definition=defn,
        run=_base_run(map_index=1),
    )
    mapped_base = ExecutionIdentityEnvelope(
        plan=plan,
        definition=defn,
        run=_base_run(map_index=0),
    )
    map_decision = mapped.can_reuse_prior_execution(mapped_base)
    assert map_decision.can_reuse is False
    assert map_decision.reason == 'different_map_index'

    # Changed freshness / logical_date / interval -> rejected.
    for freshness_override in [
        {'source_freshness': {'orders': '2026-01-01T01:00:00+00:00'}},
        {'logical_date': '2026-01-01T01:00:00+00:00'},
        {'data_interval_end': '2026-01-03T00:00:00+00:00'},
    ]:
        fresh_env = ExecutionIdentityEnvelope(
            plan=plan,
            definition=defn,
            run=_base_run(**freshness_override),
        )
        fresh_decision = fresh_env.can_reuse_prior_execution(env)
        assert fresh_decision.can_reuse is False
        assert fresh_decision.reason == 'dataset_freshness_changed'

    # Same run + drifted plan -> rejected with exact changed_components.
    drifted_plan = _base_plan(sql='SELECT 2', write_mode=FailIfExists())
    drifted_env = ExecutionIdentityEnvelope(plan=drifted_plan, definition=defn, run=run)
    drift_decision = drifted_env.can_reuse_prior_execution(env)
    assert drift_decision.can_reuse is False
    assert drift_decision.reason == 'plan_fingerprint_mismatch'
    assert drift_decision.plan_comparison is not None
    assert drift_decision.plan_comparison.changed_components == (
        PlanComponent.SQL,
        PlanComponent.WRITE_MODE,
    )


# ---------------------------------------------------------------------------
# 7. ApprovalToken lifecycle (#73)
# ---------------------------------------------------------------------------


def test_approval_token_checksum_and_hmac_verification() -> None:
    plan = _base_plan()
    run = _base_run()
    issued = datetime(2026, 1, 1, 0, 0, tzinfo=UTC)
    now = issued + timedelta(minutes=5)
    key = b'test-hmac-signing-key'

    checksum_token = create_approval_token(plan, run_identity=run, issued_at=issued)
    res = verify_approval_token(checksum_token, plan, current_run=run, now=now)
    assert res.status is ApprovalStatus.VALID
    assert res.valid is True
    assert res.require_valid() is res

    hmac_token = create_approval_token(
        plan, run_identity=run, issued_at=issued, secret_key=key
    )
    hmac_res = verify_approval_token(
        hmac_token, plan, current_run=run, now=now, secret_key=key
    )
    assert hmac_res.status is ApprovalStatus.VALID
    assert hmac_res.require_valid() is hmac_res

    # Wrong secret_key rejected.
    wrong_key = verify_approval_token(
        hmac_token, plan, current_run=run, now=now, secret_key=b'wrong-key'
    )
    assert wrong_key.status is ApprovalStatus.INVALID_TOKEN

    # Forged unkeyed token verified with secret_key rejected.
    unkeyed_vs_key = verify_approval_token(
        checksum_token, plan, current_run=run, now=now, secret_key=key
    )
    assert unkeyed_vs_key.status is ApprovalStatus.INVALID_TOKEN

    # Tampered token_id rejected.
    tampered = replace(checksum_token, token_id='f' * 64)
    assert (
        verify_approval_token(tampered, plan, current_run=run, now=now).status
        is ApprovalStatus.INVALID_TOKEN
    )


def test_approval_token_rejects_empty_secret_key() -> None:
    plan = _base_plan()
    token = create_approval_token(plan, issued_at=datetime(2026, 1, 1, tzinfo=UTC))
    with pytest.raises(ValueError, match='non-empty bytes'):
        create_approval_token(plan, secret_key=b'')
    with pytest.raises(ValueError, match='non-empty bytes'):
        verify_approval_token(token, plan, secret_key=b'')


@pytest.mark.parametrize(
    ('component', 'override'),
    [
        (PlanComponent.SQL, {'sql': 'SELECT 42'}),
        (PlanComponent.BINDINGS, {'bindings': {'source_conn': 'pg_other'}}),
        (PlanComponent.SCHEMA, {'schema': [{'name': 'x', 'type': 'BOOL'}]}),
        (PlanComponent.POLICY, {'policy': {'routing_mode': 'local'}}),
        (PlanComponent.ENGINE, {'engine': EngineKind.BIGQUERY}),
        (PlanComponent.WRITE_MODE, {'write_mode': ExecuteDDL()}),
        (PlanComponent.ARTIFACTS, {'artifacts': {'staging_prefix': 'gs://other'}}),
    ],
)
def test_approval_token_invalidated_by_each_component_drift(
    component: PlanComponent,
    override: dict[str, Any],
) -> None:
    issued = datetime(2026, 1, 1, 0, 0, tzinfo=UTC)
    now = issued + timedelta(minutes=1)
    baseline = _base_plan()
    token = create_approval_token(baseline, issued_at=issued)
    drifted = _base_plan(**override)

    res = verify_approval_token(token, drifted, now=now)
    assert res.status is ApprovalStatus.STALE_PLAN
    assert res.valid is False
    assert res.changed_components == (component,)
    with pytest.raises(StaleApprovalError) as exc_info:
        res.require_valid()
    assert exc_info.value.changed_components == (component,)
    assert exc_info.value.status is ApprovalStatus.STALE_PLAN


def test_approval_token_status_matrix() -> None:
    plan = _base_plan()
    run = _base_run(map_index=0)
    issued = datetime(2026, 1, 1, 12, 0, tzinfo=UTC)
    expires = issued + timedelta(hours=1)
    token = create_approval_token(
        plan,
        run_identity=run,
        issued_at=issued,
        expires_at=expires,
    )

    # VERSION_MISMATCH (resign checksum with version=2 so integrity passes)
    other_ver_payload = {
        **token.to_dict(),
        'fingerprint_version': 2,
        'plan_digest': 'e' * 64,
        'component_digests': _all_component_digests('e'),
    }
    other_ver_payload.pop('token_id')
    other_ver_payload['token_id'] = _compute_approval_token_id(other_ver_payload)
    ver_res = verify_approval_token(
        other_ver_payload,
        plan,
        current_run=run,
        now=issued + timedelta(minutes=1),
    )
    assert ver_res.status is ApprovalStatus.VERSION_MISMATCH

    # EXPIRED when now >= expires_at
    assert (
        verify_approval_token(token, plan, current_run=run, now=expires).status
        is ApprovalStatus.EXPIRED
    )

    # Future issued_at -> INVALID_TOKEN
    assert (
        verify_approval_token(
            token, plan, current_run=run, now=issued - timedelta(seconds=1)
        ).status
        is ApprovalStatus.INVALID_TOKEN
    )

    # Forged expires_at < issued_at -> INVALID_TOKEN
    forged_payload = {
        **token.to_dict(),
        'expires_at_iso': (issued - timedelta(minutes=5)).isoformat(),
    }
    forged_payload.pop('token_id')
    forged_payload['token_id'] = _compute_approval_token_id(forged_payload)
    assert (
        verify_approval_token(forged_payload, plan, current_run=run, now=issued).status
        is ApprovalStatus.INVALID_TOKEN
    )

    # RUN_MISMATCH
    assert (
        verify_approval_token(
            token,
            plan,
            current_run=_base_run(run_id='other_run', map_index=0),
            now=issued + timedelta(minutes=1),
        ).status
        is ApprovalStatus.RUN_MISMATCH
    )

    # MAP_INDEX_MISMATCH
    assert (
        verify_approval_token(
            token,
            plan,
            current_run=_base_run(map_index=1),
            now=issued + timedelta(minutes=1),
        ).status
        is ApprovalStatus.MAP_INDEX_MISMATCH
    )

    # FRESHNESS_MISMATCH
    assert (
        verify_approval_token(
            token,
            plan,
            current_run=_base_run(
                map_index=0,
                source_freshness={'orders': '2026-01-01T99:99:99+00:00'},
            ),
            now=issued + timedelta(minutes=1),
        ).status
        is ApprovalStatus.FRESHNESS_MISMATCH
    )


def test_approval_token_and_verification_redact_secrets() -> None:
    plan = _base_plan()
    secret = 'approval_secret_canary_777'  # noqa: S105
    token = create_approval_token(
        plan,
        approved_by=f'Bearer {secret}',
        reason=f'postgres://admin:{secret}@db/prod',
        metadata={'api_key': secret, 'note': f'Authorization: Basic {secret}'},
        issued_at=datetime(2026, 1, 1, tzinfo=UTC),
    )
    _assert_no_canary(token.to_dict(), [secret])
    res = verify_approval_token(
        token,
        _base_plan(sql='SELECT 999'),
        now=datetime(2026, 1, 1, 0, 5, tzinfo=UTC),
    )
    _assert_no_canary(res.explain(), [secret])


def test_verify_approval_token_require_run_binding() -> None:
    plan = _base_plan()
    run = _base_run(map_index=0)
    issued = datetime(2026, 1, 1, 12, 0, tzinfo=UTC)
    now = issued + timedelta(minutes=1)

    unbound = create_approval_token(plan, run_identity=None, issued_at=issued)
    bound = create_approval_token(plan, run_identity=run, issued_at=issued)

    # require_run_binding=True rejects unbound token even when current_run is supplied.
    unbound_res = verify_approval_token(
        unbound, plan, current_run=run, now=now, require_run_binding=True
    )
    assert unbound_res.status is ApprovalStatus.RUN_MISMATCH
    assert unbound_res.valid is False
    assert unbound_res.reason == 'missing_token_run_identity'

    # require_run_binding=True rejects missing current_run for both bound and unbound tokens.
    no_current_bound = verify_approval_token(
        bound, plan, current_run=None, now=now, require_run_binding=True
    )
    assert no_current_bound.status is ApprovalStatus.RUN_MISMATCH
    assert no_current_bound.valid is False
    assert no_current_bound.reason == 'missing_current_run_identity'

    no_current_unbound = verify_approval_token(
        unbound, plan, current_run=None, now=now, require_run_binding=True
    )
    assert no_current_unbound.status is ApprovalStatus.RUN_MISMATCH
    assert no_current_unbound.valid is False
    assert no_current_unbound.reason == 'missing_token_run_identity'

    # Default require_run_binding=False stays backwards-compatible.
    assert (
        verify_approval_token(unbound, plan, current_run=run, now=now).status
        is ApprovalStatus.VALID
    )
    assert (
        verify_approval_token(unbound, plan, current_run=None, now=now).status
        is ApprovalStatus.VALID
    )


def test_verify_approval_token_require_expiry() -> None:
    plan = _base_plan()
    issued = datetime(2026, 1, 1, 12, 0, tzinfo=UTC)
    now = issued + timedelta(minutes=1)

    no_expiry = create_approval_token(plan, issued_at=issued, expires_at=None)
    rejected = verify_approval_token(no_expiry, plan, now=now, require_expiry=True)
    assert rejected.status is ApprovalStatus.INVALID_TOKEN
    assert rejected.valid is False
    assert rejected.reason == 'missing_approval_expiry'

    # Default require_expiry=False stays backwards-compatible.
    assert (
        verify_approval_token(no_expiry, plan, now=now).status is ApprovalStatus.VALID
    )

    with_expiry = create_approval_token(
        plan, issued_at=issued, expires_at=issued + timedelta(hours=1)
    )
    assert (
        verify_approval_token(with_expiry, plan, now=now, require_expiry=True).status
        is ApprovalStatus.VALID
    )


# ---------------------------------------------------------------------------
# 8. Lazy-import guard
# ---------------------------------------------------------------------------


def test_planner_lazy_import_guard() -> None:
    src_dir = Path(__file__).resolve().parents[1] / 'src'
    script = """
import sys
import types

src = sys.argv[1]
sys.path.insert(0, src)
pkg = types.ModuleType('airsql')
pkg.__path__ = [src + '/airsql']
sys.modules['airsql'] = pkg

import airsql.planner

forbidden = ('google', 'airflow', 'pydantic', 'pandas', 'pyarrow', 'psycopg', 'sqlglot')
leaked = sorted(
    name for name in sys.modules
    if any(name == prefix or name.startswith(prefix + '.') for prefix in forbidden)
)
if leaked:
    raise SystemExit(f'leaked optional modules: {leaked}')
print('OK')
"""
    result = subprocess.run(  # noqa: S603
        [sys.executable, '-S', '-c', script, str(src_dir)],
        capture_output=True,
        text=True,
        check=False,
    )
    assert result.returncode == 0, result.stderr
    assert result.stdout.strip() == 'OK'
