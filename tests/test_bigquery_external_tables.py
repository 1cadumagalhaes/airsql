"""Offline unit tests for BigQuery external tables, BigLake, and #82 capabilities."""

from __future__ import annotations

import json
import logging
import socket
import subprocess
import sys
from types import SimpleNamespace
from typing import Any

import pytest
from airflow.sdk.bases.hook import BaseHook
from google.api_core.exceptions import NotFound

from airsql import modes, planner
from airsql.analysis.types import TableIdentifier
from airsql.backends.bigquery import BigQueryBackend
from airsql.planner.capabilities import (
    DEFAULT_RELATION_CAPABILITIES,
    CapabilityState,
    ConnectorCapabilities,
    EffectiveCapabilities,
    EngineKind,
    RelationKind,
    get_engine_capabilities,
    get_relation_capabilities,
)
from airsql.planner.external_tables import (
    BIGLAKE_REQUIRED_IAM_ROLES,
    DIRECT_GCS_REQUIRED_IAM_ROLES,
    MAX_HIVE_PARTITION_KEYS,
    AccessDelegationMode,
    BigLakeGovernanceMetadata,
    ExternalTableFormat,
    ExternalTableKind,
    ExternalTablePlan,
    ExternalTablePlanError,
    ExternalTableRejection,
    ExternalTableRejectionCode,
    ExternalTableSpec,
    HivePartitioningConfig,
    HivePartitionMode,
    TempExternalTableRegistry,
    build_attempt_temp_external_table_name,
    build_bigquery_external_config,
    build_create_external_table_sql,
    build_drop_temp_external_table_sql,
    connector_capabilities_from_external_spec,
    normalize_external_table_format,
    plan_bigquery_external_source,
    validate_bigquery_external_target,
    validate_hive_partitioning,
)
from airsql.planner.policies import (
    ExecutionRequest,
    MovementMode,
    PlannerPolicy,
    RejectionCode,
    evaluate_execution_plan,
)
from airsql.planner.pushdown import SourceOptimizationPlan
from airsql.table import Table
from tests.conftest import FakeBigQueryHook

BQ_CONN_RESOURCE = 'projects/proj-a/locations/us-central1/connections/lake-conn'
BQ_CONN_DOTTED = 'proj-a.us-central1.lake-conn'
BQ_CONN_OTHER_LOC = 'projects/proj-a/locations/eu/connections/lake-conn-eu'
SAMPLE_URI = 'gs://lake-bucket/events/*.parquet'
SECRET_TOKEN = 'super-secret-token-xyz123'  # noqa: S105
SECRET_DSN = 'postgresql://alice:hunter2@db.internal/app'  # noqa: S105


@pytest.fixture(autouse=True)
def _strict_offline(monkeypatch: pytest.MonkeyPatch) -> None:
    """Forbid network sockets and Airflow connection lookups in all unit tests."""

    def _boom(*args: object, **kwargs: object) -> None:
        raise AssertionError(
            f'offline external table test attempted I/O: args={args!r}, kwargs={kwargs!r}'
        )

    monkeypatch.setattr(BaseHook, 'get_connection', classmethod(_boom))
    monkeypatch.setattr(socket, 'create_connection', _boom)


def _rejection_codes(plan: ExternalTablePlan) -> set[ExternalTableRejectionCode]:
    return {rej.code for rej in plan.rejections}


def _make_target_caps(
    *,
    conn_id: str = 'bq_lake',
    region: str | None = 'us-central1',
    relation_kind: RelationKind = RelationKind.MANAGED_TABLE,
    read_only: bool = False,
    connection_id: str | None = None,
) -> EffectiveCapabilities:
    return EffectiveCapabilities(
        engine=get_engine_capabilities(EngineKind.BIGQUERY),
        connector=ConnectorCapabilities(
            conn_id=conn_id,
            engine=EngineKind.BIGQUERY,
            relation_kind=relation_kind,
            region=region,
            read_only=read_only,
            connection_id=connection_id,
        ),
    )


def _make_opt_plan(
    *,
    binding_name: str = 'events',
    table_name: str = 'ds.events',
    projected_columns: tuple[str, ...] = ('event_id', 'dt'),
    required_columns: tuple[str, ...] | None = None,
    predicate_columns: tuple[str, ...] = (),
    pushed_predicates: tuple[str, ...] = (),
    available_columns: tuple[str, ...] = ('event_id', 'payload', 'dt', 'region'),
) -> SourceOptimizationPlan:
    return SourceOptimizationPlan(
        source=TableIdentifier.parse(table_name, dialect='bigquery'),
        alias='e',
        binding_name=binding_name,
        dialect='bigquery',
        available_columns=available_columns,
        projected_columns=projected_columns,
        required_columns=(
            required_columns if required_columns is not None else projected_columns
        ),
        predicate_columns=predicate_columns,
        projection_pruned=True,
        projection_reason='pruned unused columns',
        pushed_predicates=pushed_predicates,
    )


def _make_bq_backend(
    monkeypatch: pytest.MonkeyPatch,
    *,
    location: str = 'us-central1',
) -> tuple[BigQueryBackend, FakeBigQueryHook]:
    hook = FakeBigQueryHook(project_id='proj-a', location=location)
    bk = BigQueryBackend('bigquery_conn', location=location)
    monkeypatch.setattr(bk, '_get_hook', lambda: hook)
    return bk, hook


class _RecordingLogger:
    def __init__(self) -> None:
        self.warnings: list[str] = []

    def warning(self, msg: str, *args: object) -> None:
        self.warnings.append(msg % args if args else msg)


class TestFormatAndUriValidation:
    @pytest.mark.parametrize(
        'kind',
        [ExternalTableKind.STANDARD_EXTERNAL, ExternalTableKind.TEMP_EXTERNAL],
    )
    @pytest.mark.parametrize(
        ('raw_format', 'expected_format'),
        [
            (ExternalTableFormat.CSV, ExternalTableFormat.CSV),
            ('NEWLINE_DELIMITED_JSON', ExternalTableFormat.JSONL),
            ('jsonl', ExternalTableFormat.JSONL),
            ('ndjson', ExternalTableFormat.JSONL),
            ('json', ExternalTableFormat.JSONL),
            (ExternalTableFormat.AVRO, ExternalTableFormat.AVRO),
            (ExternalTableFormat.ORC, ExternalTableFormat.ORC),
            (ExternalTableFormat.PARQUET, ExternalTableFormat.PARQUET),
        ],
    )
    def test_valid_gcs_formats_allowed_for_standard_and_temp(
        self,
        kind: ExternalTableKind,
        raw_format: ExternalTableFormat | str,
        expected_format: ExternalTableFormat,
    ) -> None:
        spec = ExternalTableSpec(
            name='ds.ext_events',
            kind=kind,
            uris=(SAMPLE_URI,),
            source_format=raw_format,
            location='us-central1',
        )
        plan = plan_bigquery_external_source(
            binding_name='events',
            spec=spec,
            target_caps=_make_target_caps(),
            attempt_key='att-1',
        )
        assert plan.is_allowed is True
        assert plan.spec.source_format is expected_format
        assert plan.avoids_load_job is True
        assert plan.is_temporary is (kind is ExternalTableKind.TEMP_EXTERNAL)
        if kind is ExternalTableKind.TEMP_EXTERNAL:
            assert plan.temp_table_name is not None
            assert plan.create_sql is not None
            assert plan.create_sql.startswith('CREATE TEMP EXTERNAL TABLE ')
            assert plan.drop_sql == f'DROP TABLE IF EXISTS `{plan.temp_table_name}`'
        else:
            assert plan.temp_table_name is None
            assert plan.create_sql is None
            assert plan.drop_sql is None

    @pytest.mark.parametrize('bad_format', ['xml', 'delta', '', 123])
    def test_normalize_external_table_format_rejects_invalid(
        self, bad_format: Any
    ) -> None:
        with pytest.raises(ValueError, match='Unsupported external table format'):
            normalize_external_table_format(bad_format)

    @pytest.mark.parametrize(
        ('kind', 'bad_format'),
        [
            (ExternalTableKind.STANDARD_EXTERNAL, ExternalTableFormat.ICEBERG),
            (ExternalTableKind.TEMP_EXTERNAL, ExternalTableFormat.ICEBERG),
            (ExternalTableKind.BIGLAKE_EXTERNAL, ExternalTableFormat.ICEBERG),
            (ExternalTableKind.BIGLAKE_ICEBERG_EXTERNAL, ExternalTableFormat.PARQUET),
            (ExternalTableKind.BIGLAKE_MANAGED_ICEBERG, ExternalTableFormat.CSV),
        ],
    )
    def test_format_kind_mismatch_rejected(
        self, kind: ExternalTableKind, bad_format: ExternalTableFormat
    ) -> None:
        conn_id = (
            BQ_CONN_RESOURCE
            if kind
            in {
                ExternalTableKind.BIGLAKE_EXTERNAL,
                ExternalTableKind.BIGLAKE_ICEBERG_EXTERNAL,
                ExternalTableKind.BIGLAKE_MANAGED_ICEBERG,
            }
            else None
        )
        spec = ExternalTableSpec(
            name='ds.bad_fmt',
            kind=kind,
            uris=(SAMPLE_URI,),
            source_format=bad_format,
            connection_id=conn_id,
            location='us-central1',
        )
        plan = plan_bigquery_external_source(binding_name='bad_fmt', spec=spec)
        assert plan.is_allowed is False
        assert ExternalTableRejectionCode.UNSUPPORTED_FORMAT in _rejection_codes(plan)

    @pytest.mark.parametrize(
        'uris',
        [
            (),
            ('s3://bucket/path/*.parquet',),
            ('',),
            ('gs:///missing-bucket/file.parquet',),
            ('gs://./file.parquet',),
            ('gs://bucket/with\x00nul.parquet',),
        ],
    )
    def test_invalid_gcs_uris_rejected(self, uris: tuple[str, ...]) -> None:
        spec = ExternalTableSpec(
            name='ds.bad_uri',
            kind=ExternalTableKind.STANDARD_EXTERNAL,
            uris=uris,
            source_format=ExternalTableFormat.PARQUET,
            location='us-central1',
        )
        plan = plan_bigquery_external_source(binding_name='bad_uri', spec=spec)
        assert plan.is_allowed is False
        assert ExternalTableRejectionCode.INVALID_GCS_URI in _rejection_codes(plan)

    def test_secret_gcs_uri_rejected_without_leak(self) -> None:
        with pytest.raises(ValueError, match='must not contain secret material') as exc:
            ExternalTableSpec(
                name='ds.secret_uri',
                kind=ExternalTableKind.STANDARD_EXTERNAL,
                uris=(f'gs://alice:{SECRET_TOKEN}@bucket/path',),
                source_format=ExternalTableFormat.PARQUET,
            )
        assert SECRET_TOKEN not in str(exc.value)

    @pytest.mark.parametrize(
        ('uri', 'expected_marker'),
        [
            (f'gs://bucket/path?token={SECRET_TOKEN}', '?[REDACTED]'),
            (f'gs://bucket/path#{SECRET_TOKEN}', '#[REDACTED]'),
        ],
    )
    def test_query_or_fragment_gcs_uri_rejected_and_redacted(
        self, uri: str, expected_marker: str
    ) -> None:
        with pytest.raises(ValueError) as spec_exc:
            ExternalTableSpec(
                name='ds.uri_secret',
                kind=ExternalTableKind.STANDARD_EXTERNAL,
                uris=(uri,),
                source_format=ExternalTableFormat.PARQUET,
            )
        assert expected_marker in str(spec_exc.value)
        assert SECRET_TOKEN not in str(spec_exc.value)

        with pytest.raises(ValueError) as hive_exc:
            HivePartitioningConfig(source_uri_prefix=uri)
        assert expected_marker in str(hive_exc.value)
        assert SECRET_TOKEN not in str(hive_exc.value)


class TestHivePartitioningAndPruning:
    @pytest.mark.parametrize(
        'mode',
        [HivePartitionMode.AUTO, HivePartitionMode.STRINGS, HivePartitionMode.CUSTOM],
    )
    def test_valid_hive_modes(self, mode: HivePartitionMode) -> None:
        keys = ('dt', 'region')
        key_types = (
            {'DT': 'DATE', 'Region': 'STRING'}
            if mode is HivePartitionMode.CUSTOM
            else {}
        )
        hive = HivePartitioningConfig(
            source_uri_prefix='gs://lake-bucket/events/',
            mode=mode,
            partition_keys=keys,
            partition_key_types=key_types,
        )
        assert validate_hive_partitioning(hive) == ()

    def test_ten_keys_allowed_eleven_rejected_everywhere(self) -> None:
        assert MAX_HIVE_PARTITION_KEYS == 10
        ten_keys = tuple(f'p{i}' for i in range(10))
        ten_cfg = HivePartitioningConfig(
            source_uri_prefix='gs://lake-bucket/ten/',
            mode=HivePartitionMode.CUSTOM,
            partition_keys=ten_keys,
            partition_key_types={k: 'STRING' for k in ten_keys},
        )
        assert validate_hive_partitioning(ten_cfg) == ()
        ten_spec = ExternalTableSpec(
            name='ds.ten_parts',
            kind=ExternalTableKind.STANDARD_EXTERNAL,
            uris=('gs://lake-bucket/ten/*.parquet',),
            hive_partitioning=ten_cfg,
            location='us-central1',
        )
        assert (
            plan_bigquery_external_source(binding_name='ten', spec=ten_spec).is_allowed
            is True
        )

        eleven_keys = tuple(f'p{i}' for i in range(11))
        eleven_cfg = HivePartitioningConfig(
            source_uri_prefix='gs://lake-bucket/eleven/',
            mode=HivePartitionMode.CUSTOM,
            partition_keys=eleven_keys,
            partition_key_types={k: 'STRING' for k in eleven_keys},
        )
        rej_codes = {r.code for r in validate_hive_partitioning(eleven_cfg)}
        assert ExternalTableRejectionCode.TOO_MANY_HIVE_PARTITION_KEYS in rej_codes

        eleven_spec = ExternalTableSpec(
            name='ds.eleven_parts',
            kind=ExternalTableKind.STANDARD_EXTERNAL,
            uris=('gs://lake-bucket/eleven/*.parquet',),
            hive_partitioning=eleven_cfg,
            location='us-central1',
        )
        plan = plan_bigquery_external_source(binding_name='eleven', spec=eleven_spec)
        assert plan.is_allowed is False
        assert (
            ExternalTableRejectionCode.TOO_MANY_HIVE_PARTITION_KEYS
            in _rejection_codes(plan)
        )
        with pytest.raises(ValueError, match='exceeding BigQuery limit of 10'):
            build_create_external_table_sql(eleven_spec)

    @pytest.mark.parametrize(
        ('hive_kwargs', 'expected_code'),
        [
            (
                {'source_uri_prefix': 's3://bucket/prefix/'},
                ExternalTableRejectionCode.INVALID_GCS_URI,
            ),
            (
                {'source_uri_prefix': 'gs://bucket/prefix/*'},
                ExternalTableRejectionCode.INVALID_GCS_URI,
            ),
            (
                {
                    'source_uri_prefix': 'gs://bucket/p/',
                    'partition_keys': ('dt', 'DT'),
                },
                ExternalTableRejectionCode.INVALID_HIVE_PARTITION_CONFIG,
            ),
            (
                {
                    'source_uri_prefix': 'gs://bucket/p/',
                    'partition_keys': ('',),
                },
                ExternalTableRejectionCode.INVALID_HIVE_PARTITION_CONFIG,
            ),
            (
                {
                    'source_uri_prefix': 'gs://bucket/p/',
                    'partition_keys': ('bad-key;drop',),
                },
                ExternalTableRejectionCode.INVALID_HIVE_PARTITION_CONFIG,
            ),
            (
                {
                    'source_uri_prefix': 'gs://bucket/p/',
                    'mode': HivePartitionMode.CUSTOM,
                    'partition_keys': (),
                },
                ExternalTableRejectionCode.INVALID_HIVE_PARTITION_CONFIG,
            ),
            (
                {
                    'source_uri_prefix': 'gs://bucket/p/',
                    'mode': HivePartitionMode.CUSTOM,
                    'partition_keys': ('dt', 'region'),
                    'partition_key_types': {'dt': 'DATE'},
                },
                ExternalTableRejectionCode.INVALID_HIVE_PARTITION_CONFIG,
            ),
            (
                {
                    'source_uri_prefix': 'gs://bucket/p/',
                    'mode': HivePartitionMode.CUSTOM,
                    'partition_keys': ('dt',),
                    'partition_key_types': {'dt': 'DATE', 'extra': 'STRING'},
                },
                ExternalTableRejectionCode.INVALID_HIVE_PARTITION_CONFIG,
            ),
        ],
    )
    def test_invalid_hive_configs_rejected(
        self,
        hive_kwargs: dict[str, Any],
        expected_code: ExternalTableRejectionCode,
    ) -> None:
        cfg = HivePartitioningConfig(**hive_kwargs)
        codes = {r.code for r in validate_hive_partitioning(cfg)}
        assert expected_code in codes

    @pytest.mark.parametrize(
        'kind',
        [
            ExternalTableKind.BIGLAKE_ICEBERG_EXTERNAL,
            ExternalTableKind.BIGLAKE_MANAGED_ICEBERG,
        ],
    )
    def test_iceberg_with_hive_partitioning_rejected(
        self, kind: ExternalTableKind
    ) -> None:
        spec = ExternalTableSpec(
            name='ds.iceberg_hive',
            kind=kind,
            uris=('gs://lake-bucket/iceberg/',),
            source_format=ExternalTableFormat.ICEBERG,
            connection_id=BQ_CONN_RESOURCE,
            hive_partitioning=HivePartitioningConfig(
                source_uri_prefix='gs://lake-bucket/iceberg/',
                mode=HivePartitionMode.AUTO,
                partition_keys=('dt',),
            ),
            location='us-central1',
        )
        plan = plan_bigquery_external_source(binding_name='iceberg_hive', spec=spec)
        assert plan.is_allowed is False
        assert (
            ExternalTableRejectionCode.INVALID_HIVE_PARTITION_CONFIG
            in _rejection_codes(plan)
        )

    def test_hive_pruning_and_projection_metadata(self) -> None:
        spec = ExternalTableSpec(
            name='ds.events',
            kind=ExternalTableKind.STANDARD_EXTERNAL,
            uris=(SAMPLE_URI,),
            hive_partitioning=HivePartitioningConfig(
                source_uri_prefix='gs://lake-bucket/events/',
                mode=HivePartitionMode.CUSTOM,
                partition_keys=('dt', 'region'),
                partition_key_types={'dt': 'DATE', 'region': 'STRING'},
                require_partition_filter=True,
            ),
            location='us-central1',
        )
        opt = _make_opt_plan(
            binding_name='events',
            table_name='ds.events',
            projected_columns=('event_id', 'dt'),
            predicate_columns=('dt',),
            pushed_predicates=("dt >= DATE '2026-01-01'",),
        )
        plan = plan_bigquery_external_source(
            binding_name='events',
            spec=spec,
            optimization_plans=(opt,),
        )
        assert plan.is_allowed is True
        assert plan.hive_pruning is not None
        assert plan.hive_pruning.pruned_partition_keys == ('dt',)
        assert plan.hive_pruning.projected_partition_keys == ('dt',)
        assert plan.hive_pruning.projected_data_columns == ('event_id',)
        assert plan.hive_pruning.partition_filter_satisfied is True
        assert plan.hive_pruning.key_count == 2
        assert plan.hive_pruning.max_keys == MAX_HIVE_PARTITION_KEYS

    def test_require_partition_filter_fails_closed_or_warns(self) -> None:
        spec = ExternalTableSpec(
            name='ds.events',
            kind=ExternalTableKind.STANDARD_EXTERNAL,
            uris=(SAMPLE_URI,),
            hive_partitioning=HivePartitioningConfig(
                source_uri_prefix='gs://lake-bucket/events/',
                partition_keys=('dt', 'region'),
                require_partition_filter=True,
            ),
            location='us-central1',
        )
        no_part_pred = _make_opt_plan(
            binding_name='events',
            table_name='ds.events',
            projected_columns=('event_id',),
            predicate_columns=('event_id',),
            pushed_predicates=('event_id > 10',),
        )
        rejected = plan_bigquery_external_source(
            binding_name='events',
            spec=spec,
            optimization_plans=(no_part_pred,),
        )
        assert rejected.is_allowed is False
        assert rejected.hive_pruning is not None
        assert rejected.hive_pruning.partition_filter_satisfied is False
        assert ExternalTableRejectionCode.PARTITION_FILTER_REQUIRED in _rejection_codes(
            rejected
        )

        unmatched = plan_bigquery_external_source(
            binding_name='events',
            spec=spec,
            optimization_plans=(),
        )
        assert unmatched.is_allowed is True
        assert unmatched.hive_pruning is not None
        assert unmatched.hive_pruning.partition_filter_satisfied is None
        assert any('require_partition_filter' in w for w in unmatched.warnings)


class TestDelegationGovernanceAndRegions:
    @pytest.mark.parametrize(
        'kind',
        [ExternalTableKind.STANDARD_EXTERNAL, ExternalTableKind.TEMP_EXTERNAL],
    )
    def test_direct_gcs_delegation_governance_and_conn_warning(
        self, kind: ExternalTableKind
    ) -> None:
        base = ExternalTableSpec(
            name='ds.direct_ext',
            kind=kind,
            uris=(SAMPLE_URI,),
            connection_id=BQ_CONN_RESOURCE,
            location='us-central1',
        )
        plan = plan_bigquery_external_source(binding_name='direct_ext', spec=base)
        assert plan.is_allowed is True
        assert plan.access_delegation is AccessDelegationMode.DIRECT_GCS_PERMISSIONS
        assert plan.required_iam_roles == DIRECT_GCS_REQUIRED_IAM_ROLES
        assert plan.provisions_iam is False
        assert plan.connection is None
        assert any('ignored' in w for w in plan.warnings)

        with_rls = ExternalTableSpec(
            name='ds.direct_rls',
            kind=kind,
            uris=(SAMPLE_URI,),
            governance=BigLakeGovernanceMetadata(
                rls_policies=('tenant_policy',),
                cls_policy_tags={'email': 'pii_tag'},
            ),
            cluster_by=('event_id',),
            location='us-central1',
        )
        rejected = plan_bigquery_external_source(
            binding_name='direct_rls', spec=with_rls
        )
        assert rejected.is_allowed is False
        codes = _rejection_codes(rejected)
        assert ExternalTableRejectionCode.UNSUPPORTED_RLS_CLS in codes
        assert ExternalTableRejectionCode.UNSUPPORTED_OPERATION in codes

    @pytest.mark.parametrize(
        ('kind', 'source_format', 'conn_id'),
        [
            (
                ExternalTableKind.BIGLAKE_EXTERNAL,
                ExternalTableFormat.PARQUET,
                BQ_CONN_RESOURCE,
            ),
            (
                ExternalTableKind.BIGLAKE_EXTERNAL,
                ExternalTableFormat.PARQUET,
                BQ_CONN_DOTTED,
            ),
            (
                ExternalTableKind.BIGLAKE_ICEBERG_EXTERNAL,
                ExternalTableFormat.ICEBERG,
                BQ_CONN_RESOURCE,
            ),
            (
                ExternalTableKind.BIGLAKE_ICEBERG_EXTERNAL,
                ExternalTableFormat.ICEBERG,
                BQ_CONN_DOTTED,
            ),
        ],
    )
    def test_biglake_connection_delegation_and_rls_cls_supported(
        self,
        kind: ExternalTableKind,
        source_format: ExternalTableFormat,
        conn_id: str,
    ) -> None:
        spec = ExternalTableSpec(
            name='ds.biglake_tbl',
            kind=kind,
            uris=(SAMPLE_URI,),
            source_format=source_format,
            connection_id=conn_id,
            location='us-central1',
            governance=BigLakeGovernanceMetadata(
                rls_policies=('row_policy_1',),
                cls_policy_tags={'ssn': 'projects/p/locations/us/taxonomies/t/tags/s'},
                metadata_cache_mode='AUTOMATIC',
                max_staleness='INTERVAL 1 HOUR',
            ),
        )
        plan = plan_bigquery_external_source(
            binding_name='biglake_tbl',
            spec=spec,
            target_caps=_make_target_caps(),
        )
        assert plan.is_allowed is True
        assert plan.access_delegation is AccessDelegationMode.BIGLAKE_CONNECTION
        assert plan.required_iam_roles == BIGLAKE_REQUIRED_IAM_ROLES
        assert plan.provisions_iam is False
        assert plan.connection is not None
        assert plan.connection.resource_name == BQ_CONN_RESOURCE

    @pytest.mark.parametrize(
        ('conn_id', 'expected_code'),
        [
            (None, ExternalTableRejectionCode.MISSING_CONNECTION_ID),
            ('my_airflow_conn', ExternalTableRejectionCode.INVALID_CONNECTION_ID),
        ],
    )
    def test_biglake_missing_or_bare_connection_rejected(
        self, conn_id: str | None, expected_code: ExternalTableRejectionCode
    ) -> None:
        spec = ExternalTableSpec(
            name='ds.bl_bad_conn',
            kind=ExternalTableKind.BIGLAKE_EXTERNAL,
            uris=(SAMPLE_URI,),
            connection_id=conn_id,
            location='us-central1',
        )
        plan = plan_bigquery_external_source(binding_name='bl_bad_conn', spec=spec)
        assert plan.is_allowed is False
        assert expected_code in _rejection_codes(plan)

    def test_connection_region_mismatch_rejected_even_with_allow_cross_region(
        self,
    ) -> None:
        spec = ExternalTableSpec(
            name='ds.bl_region',
            kind=ExternalTableKind.BIGLAKE_EXTERNAL,
            uris=(SAMPLE_URI,),
            connection_id=BQ_CONN_OTHER_LOC,
            location='us-central1',
        )
        plan = plan_bigquery_external_source(
            binding_name='bl_region',
            spec=spec,
            target_caps=_make_target_caps(region='us-central1'),
            policy=PlannerPolicy(allow_cross_region=True),
        )
        assert plan.is_allowed is False
        assert ExternalTableRejectionCode.REGION_MISMATCH in _rejection_codes(plan)

    def test_gcs_bucket_region_and_require_known_region(self) -> None:
        mismatch_spec = ExternalTableSpec(
            name='ds.bucket_region',
            kind=ExternalTableKind.STANDARD_EXTERNAL,
            uris=(SAMPLE_URI,),
            location='us-central1',
            gcs_bucket_region='eu',
        )
        denied = plan_bigquery_external_source(
            binding_name='bucket_region',
            spec=mismatch_spec,
            target_caps=_make_target_caps(region='us-central1'),
            policy=PlannerPolicy(allow_cross_region=False),
        )
        assert denied.is_allowed is False
        assert ExternalTableRejectionCode.REGION_MISMATCH in _rejection_codes(denied)

        allowed = plan_bigquery_external_source(
            binding_name='bucket_region',
            spec=mismatch_spec,
            target_caps=_make_target_caps(region='us-central1'),
            policy=PlannerPolicy(allow_cross_region=True),
        )
        assert allowed.is_allowed is True

        unknown_spec = ExternalTableSpec(
            name='ds.unknown_region',
            kind=ExternalTableKind.STANDARD_EXTERNAL,
            uris=(SAMPLE_URI,),
            location=None,
        )
        unknown_plan = plan_bigquery_external_source(
            binding_name='unknown_region',
            spec=unknown_spec,
            target_caps=_make_target_caps(region=None),
            policy=PlannerPolicy(require_known_region=True),
        )
        assert unknown_plan.is_allowed is False
        assert ExternalTableRejectionCode.UNKNOWN_REGION in _rejection_codes(
            unknown_plan
        )


class TestRelationCapabilitiesAndPolicies:
    def test_all_relation_kinds_present_and_biglake_table_stays_writable(self) -> None:
        assert set(DEFAULT_RELATION_CAPABILITIES) == set(RelationKind)

        bl_writable = get_relation_capabilities(RelationKind.BIGLAKE_TABLE)
        assert bl_writable.read_only is False
        assert bl_writable.supports_dml is CapabilityState.SUPPORTED
        assert bl_writable.supports_export_job is CapabilityState.SUPPORTED
        assert bl_writable.supports_copy_job is CapabilityState.SUPPORTED
        assert bl_writable.supports_clustering is CapabilityState.SUPPORTED
        assert bl_writable.supports_rls_cls is CapabilityState.SUPPORTED
        assert bl_writable.delegates_storage_access is True
        assert bl_writable.requires_connection_id is True

        bl_ro = get_relation_capabilities(RelationKind.BIGLAKE_TABLE, read_only=True)
        assert bl_ro.read_only is True
        assert bl_ro.supports_dml is CapabilityState.UNSUPPORTED
        assert bl_ro.supports_export_job is CapabilityState.UNSUPPORTED
        assert bl_ro.supports_copy_job is CapabilityState.UNSUPPORTED
        assert bl_ro.supports_clustering is CapabilityState.UNSUPPORTED

    def test_connector_connection_id_and_resolve_relation_operation_provenance(
        self,
    ) -> None:
        conn = ConnectorCapabilities(
            conn_id='bq_bl',
            engine=EngineKind.BIGQUERY,
            relation_kind=RelationKind.BIGLAKE_TABLE,
            region='us-central1',
            connection_id=BQ_CONN_RESOURCE,
        )
        assert conn.connection_id == BQ_CONN_RESOURCE
        assert conn.to_dict()['connection_id'] == BQ_CONN_RESOURCE

        with pytest.raises(ValueError, match='must not contain secret material'):
            ConnectorCapabilities(
                conn_id='bq_secret',
                engine=EngineKind.BIGQUERY,
                connection_id=f'token={SECRET_TOKEN}',
            )

        writable_caps = _make_target_caps(
            relation_kind=RelationKind.BIGLAKE_TABLE,
            connection_id=BQ_CONN_RESOURCE,
        )
        res_ok = writable_caps.resolve_relation_operation('dml')
        assert res_ok.state is CapabilityState.SUPPORTED
        assert res_ok.source == 'relation_kind'

        ro_caps = _make_target_caps(
            relation_kind=RelationKind.BIGLAKE_TABLE,
            read_only=True,
            connection_id=BQ_CONN_RESOURCE,
        )
        res_ro = ro_caps.resolve_relation_operation('dml')
        assert res_ro.state is CapabilityState.UNSUPPORTED
        assert res_ro.source == 'connector'

    @pytest.mark.parametrize(
        'relation_kind',
        list(RelationKind),
    )
    def test_execution_request_relation_flags_across_all_kinds(
        self, relation_kind: RelationKind
    ) -> None:
        profile = get_relation_capabilities(relation_kind)
        endpoint = _make_target_caps(
            conn_id=f'bq_{relation_kind.value}',
            relation_kind=relation_kind,
        )
        policy = PlannerPolicy(movement=MovementMode.ALLOW)
        requests = (
            (
                'require_dml',
                'dml',
                ExecutionRequest(
                    sources=(endpoint,),
                    destination=endpoint,
                    execution_engine=endpoint,
                    require_dml=True,
                ),
            ),
            (
                'require_export_job',
                'export_job',
                ExecutionRequest(
                    sources=(endpoint,),
                    destination=endpoint,
                    execution_engine=endpoint,
                    require_export_job=True,
                ),
            ),
            (
                'require_copy_job',
                'copy_job',
                ExecutionRequest(
                    sources=(endpoint,),
                    destination=endpoint,
                    execution_engine=endpoint,
                    require_copy_job=True,
                ),
            ),
            (
                'require_clustering',
                'clustering',
                ExecutionRequest(
                    sources=(endpoint,),
                    destination=endpoint,
                    execution_engine=endpoint,
                    require_clustering=True,
                ),
            ),
            (
                'require_rls_cls',
                'rls_cls',
                ExecutionRequest(
                    sources=(endpoint,),
                    destination=endpoint,
                    execution_engine=endpoint,
                    require_rls_cls=True,
                ),
            ),
        )
        for flag_name, op_name, req in requests:
            decision = evaluate_execution_plan(req, policy)
            expected_supported = (
                profile.operation_state(op_name) is CapabilityState.SUPPORTED
            )
            if expected_supported:
                assert decision.is_allowed is True, (
                    f'{relation_kind.value} should allow {flag_name}'
                )
            else:
                assert decision.is_allowed is False, (
                    f'{relation_kind.value} should reject {flag_name}'
                )
                assert (
                    RejectionCode.UNSUPPORTED_RELATION_OPERATION
                    in decision.rejection_codes
                )


class TestIcebergTargetsAndDDL:
    @pytest.mark.parametrize(
        ('kind', 'source_format', 'conn_id'),
        [
            (
                ExternalTableKind.STANDARD_EXTERNAL,
                ExternalTableFormat.PARQUET,
                None,
            ),
            (
                ExternalTableKind.TEMP_EXTERNAL,
                ExternalTableFormat.PARQUET,
                None,
            ),
            (
                ExternalTableKind.BIGLAKE_EXTERNAL,
                ExternalTableFormat.PARQUET,
                BQ_CONN_RESOURCE,
            ),
            (
                ExternalTableKind.BIGLAKE_ICEBERG_EXTERNAL,
                ExternalTableFormat.ICEBERG,
                BQ_CONN_RESOURCE,
            ),
        ],
    )
    @pytest.mark.parametrize(
        'write_mode',
        [
            None,
            modes.Append(),
            modes.Replace(),
            modes.Replace(truncate=True),
            modes.Replace(reader_safe=True),
            modes.Merge(conflict_columns=('id',)),
            modes.DeleteInsert(where='id > 0'),
            modes.FailIfExists(),
            modes.LoadPartitionSwap(column='dt'),
        ],
    )
    def test_read_only_external_kinds_rejected_for_all_write_modes(
        self,
        kind: ExternalTableKind,
        source_format: ExternalTableFormat,
        conn_id: str | None,
        write_mode: Any,
    ) -> None:
        spec = ExternalTableSpec(
            name='ds.ro_target',
            kind=kind,
            uris=(SAMPLE_URI,),
            source_format=source_format,
            connection_id=conn_id,
            location='us-central1',
        )
        plan = validate_bigquery_external_target(spec, write_mode)
        assert plan.is_allowed is False
        assert ExternalTableRejectionCode.READ_ONLY_WRITE_TARGET in _rejection_codes(
            plan
        )

    @pytest.mark.parametrize(
        'write_mode',
        [
            None,
            modes.Append(),
            modes.Replace(),
            modes.Replace(truncate=True),
            modes.FailIfExists(),
            modes.Merge(conflict_columns=('id',)),
            modes.DeleteInsert(where='id > 0'),
            modes.ExecuteDDL(),
        ],
    )
    def test_managed_iceberg_allows_supported_bq_modes(self, write_mode: Any) -> None:
        spec = ExternalTableSpec(
            name='ds.managed_iceberg',
            kind=ExternalTableKind.BIGLAKE_MANAGED_ICEBERG,
            uris=('gs://lake-bucket/iceberg-managed/',),
            source_format=ExternalTableFormat.ICEBERG,
            connection_id=BQ_CONN_RESOURCE,
            location='us-central1',
            cluster_by=('event_id',),
        )
        plan = validate_bigquery_external_target(
            spec,
            write_mode,
            require_dml=True,
            require_export_job=True,
            require_copy_job=True,
            require_clustering=True,
        )
        assert plan.is_allowed is True

    @pytest.mark.parametrize(
        'unsupported_mode',
        [
            modes.Replace(reader_safe=True),
            modes.LoadPartitionSwap(column='dt'),
        ],
    )
    def test_managed_iceberg_rejects_unsupported_write_modes(
        self, unsupported_mode: Any
    ) -> None:
        spec = ExternalTableSpec(
            name='ds.managed_iceberg',
            kind=ExternalTableKind.BIGLAKE_MANAGED_ICEBERG,
            uris=('gs://lake-bucket/iceberg-managed/',),
            source_format=ExternalTableFormat.ICEBERG,
            connection_id=BQ_CONN_RESOURCE,
            location='us-central1',
        )
        plan = validate_bigquery_external_target(spec, unsupported_mode)
        assert plan.is_allowed is False
        assert ExternalTableRejectionCode.UNSUPPORTED_OPERATION in _rejection_codes(
            plan
        )

    def test_managed_iceberg_ddl_and_validations(self) -> None:
        spec = ExternalTableSpec(
            name='ds.managed_iceberg',
            kind=ExternalTableKind.BIGLAKE_MANAGED_ICEBERG,
            uris=('gs://lake-bucket/iceberg-managed/',),
            source_format=ExternalTableFormat.ICEBERG,
            connection_id=BQ_CONN_RESOURCE,
            location='us-central1',
            schema={'event_id': 'INT64', 'dt': 'DATE'},
            cluster_by=('dt', 'event_id'),
            governance=BigLakeGovernanceMetadata(
                metadata_cache_mode='AUTOMATIC',
                max_staleness='INTERVAL 30 MINUTE',
            ),
        )
        ddl = build_create_external_table_sql(spec)
        assert ddl.startswith('CREATE TABLE `ds.managed_iceberg`')
        assert 'CREATE EXTERNAL TABLE' not in ddl
        assert 'CLUSTER BY `dt`, `event_id`' in ddl
        assert f'WITH CONNECTION `{BQ_CONN_RESOURCE}`' in ddl
        assert "file_format = 'PARQUET'" in ddl
        assert "table_format = 'ICEBERG'" in ddl
        assert "storage_uri = 'gs://lake-bucket/iceberg-managed/'" in ddl

        with pytest.raises(ValueError, match='cannot be created as a temporary'):
            build_create_external_table_sql(spec, temporary=True)

        multi_uri = ExternalTableSpec(
            name='ds.multi_uri',
            kind=ExternalTableKind.BIGLAKE_MANAGED_ICEBERG,
            uris=('gs://lake-bucket/a/', 'gs://lake-bucket/b/'),
            source_format=ExternalTableFormat.ICEBERG,
            connection_id=BQ_CONN_RESOURCE,
        )
        with pytest.raises(ValueError, match='at most one storage_uri'):
            build_create_external_table_sql(multi_uri)

        dup_cluster = ExternalTableSpec(
            name='ds.dup_cluster',
            kind=ExternalTableKind.BIGLAKE_MANAGED_ICEBERG,
            uris=('gs://lake-bucket/a/',),
            source_format=ExternalTableFormat.ICEBERG,
            connection_id=BQ_CONN_RESOURCE,
            cluster_by=('dt', 'DT'),
        )
        with pytest.raises(ValueError, match='Duplicate cluster_by column'):
            build_create_external_table_sql(dup_cluster)

        bad_cluster = ExternalTableSpec(
            name='ds.bad_cluster',
            kind=ExternalTableKind.BIGLAKE_MANAGED_ICEBERG,
            uris=('gs://lake-bucket/a/',),
            source_format=ExternalTableFormat.ICEBERG,
            connection_id=BQ_CONN_RESOURCE,
            cluster_by=('bad-col;drop',),
        )
        with pytest.raises(ValueError, match='Unsafe BigQuery column identifier'):
            build_create_external_table_sql(bad_cluster)

    def test_external_and_iceberg_external_ddl_and_pure_python_helpers(self) -> None:
        ext_spec = ExternalTableSpec(
            name='ds.bl_hive',
            kind=ExternalTableKind.BIGLAKE_EXTERNAL,
            uris=(SAMPLE_URI,),
            source_format='jsonl',
            connection_id=BQ_CONN_DOTTED,
            location='us-central1',
            schema={'id': 'INT64'},
            hive_partitioning=HivePartitioningConfig(
                source_uri_prefix='gs://lake-bucket/events/',
                mode=HivePartitionMode.CUSTOM,
                partition_keys=('dt',),
                partition_key_types={'DT': 'DATE'},
                require_partition_filter=True,
            ),
            governance=BigLakeGovernanceMetadata(
                metadata_cache_mode='MANUAL',
                max_staleness='INTERVAL 15 MINUTE',
            ),
        )
        ddl = build_create_external_table_sql(ext_spec, temporary=True)
        assert ddl.startswith('CREATE TEMP EXTERNAL TABLE `ds.bl_hive`')
        assert 'WITH PARTITION COLUMNS' in ddl
        assert f'WITH CONNECTION `{BQ_CONN_RESOURCE}`' in ddl
        assert 'require_hive_partition_filter = true' in ddl
        assert "metadata_cache_mode = 'MANUAL'" in ddl

        ice_ext = ExternalTableSpec(
            name='ds.ice_ext',
            kind=ExternalTableKind.BIGLAKE_ICEBERG_EXTERNAL,
            uris=('gs://lake-bucket/ice/metadata/v1.metadata.json',),
            source_format=ExternalTableFormat.ICEBERG,
            connection_id=BQ_CONN_RESOURCE,
            location='us-central1',
        )
        ice_ddl = build_create_external_table_sql(ice_ext)
        assert ice_ddl.startswith('CREATE EXTERNAL TABLE `ds.ice_ext`')
        assert "format = 'ICEBERG'" in ice_ddl

        cfg = build_bigquery_external_config(ext_spec)
        assert cfg['sourceFormat'] == 'NEWLINE_DELIMITED_JSON'
        assert cfg['connectionId'] == BQ_CONN_RESOURCE
        assert cfg['hivePartitioningOptions']['fields'] == [
            {'name': 'dt', 'type': 'DATE'}
        ]
        assert cfg['metadataCacheMode'] == 'MANUAL'
        assert cfg['schema'] == {'fields': [{'name': 'id', 'type': 'INT64'}]}

        caps = connector_capabilities_from_external_spec('bq_ext', ext_spec)
        assert caps.engine is EngineKind.BIGQUERY
        assert caps.relation_kind is RelationKind.BIGLAKE_EXTERNAL_TABLE
        assert caps.read_only is True
        assert caps.connection_id == BQ_CONN_DOTTED

        assert (
            build_drop_temp_external_table_sql('_airsql_ext_tmp_1')
            == 'DROP TABLE IF EXISTS `_airsql_ext_tmp_1`'
        )


class TestBackendTempExternalAndMetadata:
    def test_temp_external_table_registry_idempotent_fault_isolated_and_redacted(
        self,
    ) -> None:
        dropped: list[str] = []

        class _DropBackend:
            def drop_external_table(
                self,
                table_name: str,
                *,
                location: str | None = None,
                project: str | None = None,
            ) -> None:
                _ = (location, project)
                if table_name == 'tmp_fail':
                    raise RuntimeError(f'drop failed token={SECRET_TOKEN}')
                dropped.append(table_name)

        ddl_calls: list[str] = []

        class _FallbackBackend:
            def execute_ddl(
                self,
                sql: str,
                *,
                location: str | None = None,
                project: str | None = None,
            ) -> None:
                _ = (location, project)
                ddl_calls.append(sql)

        reg = TempExternalTableRegistry()
        b_drop = _DropBackend()
        b_fb = _FallbackBackend()
        reg.register(b_drop, 'tmp_fail', location='us-central1')
        reg.register(b_drop, 'tmp_ok', location='us-central1')
        reg.register(b_drop, 'tmp_ok', location='us-central1')  # deduped
        reg.register(b_fb, 'tmp_fb', location='us-central1')

        log = _RecordingLogger()
        first = reg.cleanup_all(log)
        second = reg.cleanup_all(log)

        assert first == ('tmp_ok', 'tmp_fb')
        assert second == ()
        assert dropped == ['tmp_ok']
        assert ddl_calls == ['DROP TABLE IF EXISTS `tmp_fb`']
        assert len(log.warnings) == 1
        assert SECRET_TOKEN not in log.warnings[0]

    def test_temporary_external_table_cleanup_on_success_body_error_and_create_error(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        spec = ExternalTableSpec(
            name='ds.tmp_events',
            kind=ExternalTableKind.TEMP_EXTERNAL,
            uris=(SAMPLE_URI,),
            location='us-central1',
        )

        # Normal exit
        bk, hook = _make_bq_backend(monkeypatch)
        with bk.temporary_external_table(
            spec, binding_name='events', attempt_key='k1'
        ) as plan:
            assert plan.is_temporary is True
            assert plan.temp_table_name is not None
            temp_name = plan.temp_table_name
        sqls = [q[0] for q in hook.client.queries]
        assert sqls[0].startswith(f'CREATE TEMP EXTERNAL TABLE `{temp_name}`')
        assert sqls[1] == f'DROP TABLE IF EXISTS `{temp_name}`'

        # Body exception — drop still runs, original exception not masked
        bk2, hook2 = _make_bq_backend(monkeypatch)
        with (
            pytest.raises(RuntimeError, match='body boom'),
            bk2.temporary_external_table(spec, binding_name='events', attempt_key='k2'),
        ):
            raise RuntimeError('body boom')
        assert any(
            q[0].startswith('DROP TABLE IF EXISTS ') for q in hook2.client.queries
        )

        # Create failure — drop still attempted, create error not masked
        bk3, hook3 = _make_bq_backend(monkeypatch)
        calls: list[str] = []

        def _fail_create(
            sql: str, *_args: object, **_kwargs: object
        ) -> modes.OperationSummary:
            calls.append(sql)
            if sql.startswith('CREATE '):
                raise RuntimeError('create boom')
            raise RuntimeError('drop boom')

        monkeypatch.setattr(bk3, 'execute_ddl', _fail_create)
        monkeypatch.setattr(
            bk3,
            'drop_external_table',
            lambda name, **_kw: _fail_create(f'DROP {name}'),
        )
        with (
            pytest.raises(RuntimeError, match='create boom'),
            bk3.temporary_external_table(spec, binding_name='events', attempt_key='k3'),
        ):
            pytest.fail('should not enter context body')
        assert len(calls) == 2
        assert calls[0].startswith('CREATE TEMP EXTERNAL TABLE ')
        assert calls[1].startswith('DROP ')
        assert hook3.client.file_loads == []

    def test_execute_with_temp_external_tables_lifecycle(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        spec = ExternalTableSpec(
            name='ds.ext_src',
            kind=ExternalTableKind.TEMP_EXTERNAL,
            uris=(SAMPLE_URI,),
            location='us-central1',
        )
        bk, hook = _make_bq_backend(monkeypatch)
        summary = bk.execute_with_temp_external_tables(
            'SELECT 1',
            {'ext_src': spec},
        )
        assert summary.dry_run is False
        assert hook.client.loads == []
        assert hook.client.file_loads == []
        sqls = [q[0] for q in hook.client.queries]
        assert sqls[0].startswith('CREATE TEMP EXTERNAL TABLE ')
        assert sqls[1] == 'SELECT 1'
        assert sqls[2].startswith('DROP TABLE IF EXISTS ')

        # dry_run skips create and drop
        bk_dry, hook_dry = _make_bq_backend(monkeypatch)
        dry_sum = bk_dry.execute_with_temp_external_tables(
            'SELECT 1',
            {'ext_src': spec},
            dry_run=True,
        )
        assert dry_sum.dry_run is True
        assert [q[0] for q in hook_dry.client.queries] == ['SELECT 1']

        # Read-only target_spec rejected upfront before any DDL or query
        bk_ro, hook_ro = _make_bq_backend(monkeypatch)
        ro_target = ExternalTableSpec(
            name='ds.ro_out',
            kind=ExternalTableKind.BIGLAKE_ICEBERG_EXTERNAL,
            uris=('gs://lake-bucket/ice/',),
            source_format=ExternalTableFormat.ICEBERG,
            connection_id=BQ_CONN_RESOURCE,
            location='us-central1',
        )
        with pytest.raises(ExternalTablePlanError, match='read_only_write_target'):
            bk_ro.execute_with_temp_external_tables(
                'SELECT 1',
                {'ext_src': spec},
                target_spec=ro_target,
                mode=modes.Append(),
            )
        assert hook_ro.client.queries == []

        # Create failure triggers cleanup without masking create error
        bk_fail, _ = _make_bq_backend(monkeypatch)
        dropped: list[str] = []

        def _create_fails(sql: str, **_kw: object) -> modes.OperationSummary:
            if sql.startswith('CREATE '):
                raise RuntimeError('create exploded')
            return modes.OperationSummary('ddl', 0, 0, 0, 0.0, None, 'sql')

        monkeypatch.setattr(bk_fail, 'execute_ddl', _create_fails)
        monkeypatch.setattr(
            bk_fail, 'drop_external_table', lambda name, **_kw: dropped.append(name)
        )
        with pytest.raises(RuntimeError, match='create exploded'):
            bk_fail.execute_with_temp_external_tables('SELECT 1', {'ext_src': spec})
        assert len(dropped) == 1

    @pytest.mark.parametrize(
        ('table_obj', 'expected_kind', 'expected_ro'),
        [
            (None, RelationKind.UNKNOWN.value, None),
            (
                SimpleNamespace(
                    table_type='TABLE',
                    external_data_configuration=None,
                    biglake_configuration=None,
                    table_format=None,
                ),
                RelationKind.MANAGED_TABLE.value,
                False,
            ),
            (
                SimpleNamespace(
                    table_type='EXTERNAL',
                    external_data_configuration=SimpleNamespace(
                        connection_id=None,
                        source_format='PARQUET',
                        source_uris=[SAMPLE_URI],
                        hive_partitioning=SimpleNamespace(
                            mode='AUTO', require_partition_filter=True
                        ),
                    ),
                    biglake_configuration=None,
                    table_format=None,
                ),
                RelationKind.EXTERNAL_TABLE.value,
                True,
            ),
            (
                SimpleNamespace(
                    table_type='EXTERNAL',
                    external_data_configuration=SimpleNamespace(
                        connection_id=BQ_CONN_RESOURCE,
                        source_format='PARQUET',
                        source_uris=[SAMPLE_URI],
                        hive_partitioning=None,
                    ),
                    biglake_configuration=None,
                    table_format=None,
                ),
                RelationKind.BIGLAKE_EXTERNAL_TABLE.value,
                True,
            ),
            (
                SimpleNamespace(
                    table_type='EXTERNAL',
                    external_data_configuration=SimpleNamespace(
                        connection_id=BQ_CONN_RESOURCE,
                        source_format='ICEBERG',
                        source_uris=['gs://lake-bucket/ice/'],
                        hive_partitioning=None,
                    ),
                    biglake_configuration=None,
                    table_format=None,
                ),
                RelationKind.BIGLAKE_ICEBERG_EXTERNAL.value,
                True,
            ),
            (
                SimpleNamespace(
                    table_type='BIGLAKE',
                    external_data_configuration=None,
                    biglake_configuration=SimpleNamespace(
                        connection_id=BQ_CONN_RESOURCE
                    ),
                    table_format='ICEBERG',
                ),
                RelationKind.BIGLAKE_MANAGED_ICEBERG.value,
                False,
            ),
        ],
    )
    def test_inspect_external_table_metadata_all_six_states(
        self,
        monkeypatch: pytest.MonkeyPatch,
        table_obj: Any,
        expected_kind: str,
        expected_ro: bool | None,
    ) -> None:
        bk, hook = _make_bq_backend(monkeypatch)
        target = Table(
            conn_id='bigquery_conn',
            table_name='ds.inspected',
            project='proj-a',
            location='us-central1',
            db_type='bigquery',
        )
        key = 'proj-a.ds.inspected'
        if table_obj is None:
            monkeypatch.setattr(
                hook.client,
                'get_table',
                lambda ref: (_ for _ in ()).throw(NotFound(f'missing {ref}')),
            )
            info = bk.inspect_external_table_metadata(target)
            assert info == {'exists': False, 'relation_kind': expected_kind}
            return
        hook.client.tables[key] = table_obj
        info = bk.inspect_external_table_metadata(target)
        assert info['exists'] is True
        assert info['relation_kind'] == expected_kind
        assert info['is_read_only'] is expected_ro


class TestLazyImportsSerializationAndRedaction:
    def test_fresh_process_keeps_heavy_deps_lazy(self) -> None:
        script = (
            'import sys; '
            'import airsql, airsql.planner, airsql.planner.external_tables; '
            "assert 'sqlglot' not in sys.modules, 'sqlglot imported eagerly'; "
            "assert 'google.cloud.bigquery' not in sys.modules, 'bq imported eagerly'; "
            "assert 'psycopg' not in sys.modules, 'psycopg imported eagerly'"
        )
        proc = subprocess.run(  # noqa: S603
            [sys.executable, '-c', script],
            capture_output=True,
            text=True,
            check=False,
        )
        assert proc.returncode == 0, proc.stderr

    def test_planner_lazy_exports_available(self) -> None:
        for name in (
            'ExternalTableSpec',
            'ExternalTablePlan',
            'ExternalTableKind',
            'ExternalTableFormat',
            'HivePartitioningConfig',
            'TempExternalTableRegistry',
            'plan_bigquery_external_source',
            'validate_bigquery_external_target',
            'build_create_external_table_sql',
        ):
            assert hasattr(planner, name)

    def test_to_dict_json_safe_redaction_and_zero_sqlglot_leakage(self) -> None:
        spec = ExternalTableSpec(
            name='ds.events',
            kind=ExternalTableKind.TEMP_EXTERNAL,
            uris=(SAMPLE_URI,),
            location='us-central1',
            hive_partitioning=HivePartitioningConfig(
                source_uri_prefix='gs://lake-bucket/events/',
                partition_keys=('dt',),
            ),
        )
        plan = plan_bigquery_external_source(
            binding_name='events',
            spec=spec,
            attempt_key='att-42',
            plan_digest='digest-abc',
        )
        payload = plan.to_dict()
        dumped = json.dumps(payload, sort_keys=True)
        assert 'sqlglot' not in dumped.lower()
        assert payload['is_allowed'] is True
        assert payload['provisions_iam'] is False
        assert 'external table plan [ALLOWED]' in plan.explain()

        rej = ExternalTableRejection(
            code=ExternalTableRejectionCode.INVALID_GCS_URI,
            message=f'bad dsn {SECRET_DSN}',
            subject=f'token={SECRET_TOKEN}',
            remediation=f'remove token={SECRET_TOKEN}',
        )
        rej_json = json.dumps(rej.to_dict())
        assert 'hunter2' not in rej_json
        assert SECRET_TOKEN not in rej_json

        bad_plan = ExternalTablePlan(
            is_allowed=False,
            binding_name=f'b_token={SECRET_TOKEN}',
            spec=spec,
            relation_kind=spec.relation_kind,
            relation_capabilities=get_relation_capabilities(spec.relation_kind),
            access_delegation=spec.access_delegation,
            connection=None,
            required_iam_roles=DIRECT_GCS_REQUIRED_IAM_ROLES,
            avoids_load_job=False,
            is_temporary=True,
            rejections=(rej,),
            warnings=(f'warn token={SECRET_TOKEN}',),
        )
        assert SECRET_TOKEN not in bad_plan.explain()
        assert 'hunter2' not in bad_plan.explain()
        assert SECRET_TOKEN not in json.dumps(bad_plan.to_dict())
        with pytest.raises(ExternalTablePlanError) as exc:
            bad_plan.require_allowed()
        assert SECRET_TOKEN not in str(exc.value)
        assert 'hunter2' not in str(exc.value)

    def test_build_attempt_temp_external_table_name_deterministic_and_unique(
        self,
    ) -> None:
        a = build_attempt_temp_external_table_name(
            'Events-Raw', attempt_key='att-1', plan_digest='dig-1'
        )
        b = build_attempt_temp_external_table_name(
            'Events-Raw', attempt_key='att-1', plan_digest='dig-1'
        )
        c = build_attempt_temp_external_table_name(
            'Events-Raw', attempt_key='att-2', plan_digest='dig-1'
        )
        d = build_attempt_temp_external_table_name(
            'Events-Raw', attempt_key='att-1', plan_digest='dig-2'
        )
        e = build_attempt_temp_external_table_name('Events-Raw')
        assert a == b
        assert a != c
        assert a != d
        assert a.startswith('_airsql_ext_events_raw_')
        assert e.startswith('_airsql_ext_events_raw_')
        logging.getLogger(__name__).debug('temp names verified: %s %s', a, e)
