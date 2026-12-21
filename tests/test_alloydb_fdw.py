"""Offline unit tests for AlloyDB FDW federation and alloydb_sync safety (#93)."""

from __future__ import annotations

import json
import socket
import subprocess
import sys
from types import SimpleNamespace
from typing import Any

import pytest
from airflow.sdk.bases.hook import BaseHook

from airsql import modes
from airsql.analysis.types import SQLAnalysisError, SQLParseError, TableIdentifier
from airsql.backends.postgres import PostgresBackend
from airsql.planner.alloydb_fdw import (
    ALLOYDB_SYNC_STRATEGY_DESCRIPTOR,
    AlloyDBFDWExtension,
    AlloyDBFDWPlan,
    AlloyDBFDWPlanError,
    AlloyDBFDWRejectionCode,
    AlloyDBSyncEvaluation,
    AlloyDBSyncRejectionCode,
    AlloyDBSyncSafetyError,
    ForeignTableMetadata,
    build_foreign_table_ddl_hint,
    evaluate_alloydb_sync_strategy,
    get_fdw_pushdown_boundary,
    plan_alloydb_fdw_source,
    rewrite_sql_with_fdw_tables,
    validate_alloydb_platform_mechanism,
    validate_bigquery_to_alloydb_type,
    validate_postgres_fdw_type,
)
from airsql.planner.capabilities import (
    DEFAULT_ENGINE_CAPABILITIES,
    ConnectorCapabilities,
    EffectiveCapabilities,
    EngineKind,
    FederationMapping,
    FederationMechanism,
    FederationSourceType,
    RelationKind,
    StagingRoute,
    WriteModeKind,
    describe_connection,
)
from airsql.planner.cross_engine import (
    CrossEnginePlanRequest,
    PlacementKind,
    plan_cross_engine_sql,
)
from airsql.planner.policies import MovementMode, PlannerPolicy
from airsql.planner.pushdown import SourceOptimizationPlan
from airsql.schema import CanonicalType, ColumnSpec, SchemaSpec
from airsql.table import Table
from tests.conftest import FakePGConn, FakePostgresHook

DEFAULT_REGION = 'us-central1'
OTHER_REGION = 'us-east1'

MIXED_BQ_SCHEMA: dict[str, str] = {
    'order_id': 'INT64',
    'customer_name': 'STRING',
    'region': 'STRING',
    'amount': 'NUMERIC(12, 2)',
    'geo_point': 'GEOGRAPHY',
    'metadata_struct': 'STRUCT<source STRING, rank INT64>',
}


@pytest.fixture(autouse=True)
def _strict_offline(monkeypatch: pytest.MonkeyPatch) -> None:
    """Forbid network sockets and Airflow connection lookups in all unit tests."""

    def _boom(*args: object, **kwargs: object) -> None:
        raise AssertionError(
            f'offline AlloyDB FDW test attempted I/O: args={args!r}, kwargs={kwargs!r}'
        )

    monkeypatch.setattr(BaseHook, 'get_connection', classmethod(_boom))
    monkeypatch.setattr(socket, 'create_connection', _boom)


def _rejection_codes(plan: AlloyDBFDWPlan) -> set[AlloyDBFDWRejectionCode]:
    return {rej.code for rej in plan.rejections}


def _sync_rejection_codes(
    evaluation: AlloyDBSyncEvaluation,
) -> set[AlloyDBSyncRejectionCode]:
    return {rej.code for rej in evaluation.rejections}


def _bq_caps(
    conn_id: str = 'bq_src',
    *,
    region: str | None = DEFAULT_REGION,
    relation_kind: RelationKind = RelationKind.MANAGED_TABLE,
    read_only: bool = False,
) -> EffectiveCapabilities:
    return describe_connection(
        ConnectorCapabilities(
            conn_id=conn_id,
            engine=EngineKind.BIGQUERY,
            region=region,
            relation_kind=relation_kind,
            read_only=read_only,
        ),
        check_provider=False,
    )


def _pg_caps(
    conn_id: str = 'pg_src',
    *,
    engine: EngineKind = EngineKind.POSTGRES,
    region: str | None = DEFAULT_REGION,
    relation_kind: RelationKind = RelationKind.MANAGED_TABLE,
    read_only: bool = False,
) -> EffectiveCapabilities:
    return describe_connection(
        ConnectorCapabilities(
            conn_id=conn_id,
            engine=engine,
            region=region,
            relation_kind=relation_kind,
            read_only=read_only,
        ),
        check_provider=False,
    )


def _alloydb_caps(
    conn_id: str = 'alloydb_dst',
    *,
    region: str | None = DEFAULT_REGION,
    relation_kind: RelationKind = RelationKind.MANAGED_TABLE,
    read_only: bool = False,
) -> EffectiveCapabilities:
    return describe_connection(
        ConnectorCapabilities(
            conn_id=conn_id,
            engine=EngineKind.ALLOYDB,
            region=region,
            relation_kind=relation_kind,
            read_only=read_only,
        ),
        check_provider=False,
    )


def _bq_table(
    conn_id: str = 'bq_src',
    table_name: str = 'acme-proj.sales.orders',
) -> Table:
    return Table(conn_id=conn_id, table_name=table_name, db_type='bigquery')


def _pg_table(
    conn_id: str = 'pg_src',
    table_name: str = 'crm.customers',
) -> Table:
    return Table(conn_id=conn_id, table_name=table_name, db_type='postgres')


def _bq_fdw_mapping(
    *,
    source_conn_id: str = 'bq_src',
    target_conn_id: str = 'alloydb_dst',
    federation_conn_id: str = 'bq_fdw_srv',
    region: str | None = DEFAULT_REGION,
    approved: bool = True,
    source_type: FederationSourceType | None = FederationSourceType.BIGQUERY_TABLE,
) -> FederationMapping:
    return FederationMapping(
        source_conn_id=source_conn_id,
        target_conn_id=target_conn_id,
        federation_conn_id=federation_conn_id,
        mechanism=FederationMechanism.BIGQUERY_FDW,
        region=region,
        approved=approved,
        source_type=source_type,
    )


def _pg_fdw_mapping(
    *,
    source_conn_id: str = 'pg_src',
    target_conn_id: str = 'alloydb_dst',
    federation_conn_id: str = 'pg_fdw_srv',
    region: str | None = DEFAULT_REGION,
    approved: bool = True,
    source_type: FederationSourceType | None = FederationSourceType.POSTGRES,
) -> FederationMapping:
    return FederationMapping(
        source_conn_id=source_conn_id,
        target_conn_id=target_conn_id,
        federation_conn_id=federation_conn_id,
        mechanism=FederationMechanism.POSTGRES_FDW,
        region=region,
        approved=approved,
        source_type=source_type,
    )


def _bq_foreign_table(
    *,
    foreign_table_name: str = 'fdw.bq_orders',
    server_name: str = 'bq_fdw_srv',
    remote_table: str = 'acme-proj.sales.orders',
    remote_relation_kind: RelationKind = RelationKind.MANAGED_TABLE,
    extension: str = 'bigquery_fdw',
    location: str | None = DEFAULT_REGION,
    options: dict[str, str] | None = None,
) -> ForeignTableMetadata:
    return ForeignTableMetadata(
        foreign_table_name=foreign_table_name,
        server_name=server_name,
        extension=extension,
        remote_table=remote_table,
        remote_relation_kind=remote_relation_kind,
        options=options
        if options is not None
        else {'project_id': 'acme-proj', 'dataset_id': 'sales', 'table': 'orders'},
        location=location,
    )


def _pg_foreign_table(
    *,
    foreign_table_name: str = 'fdw.pg_customers',
    server_name: str = 'pg_fdw_srv',
    remote_table: str = 'crm.customers',
    extension: str = 'postgres_fdw',
    location: str | None = DEFAULT_REGION,
    options: dict[str, str] | None = None,
) -> ForeignTableMetadata:
    return ForeignTableMetadata(
        foreign_table_name=foreign_table_name,
        server_name=server_name,
        extension=extension,
        remote_table=remote_table,
        options=options
        if options is not None
        else {'schema_name': 'crm', 'table_name': 'customers'},
        location=location,
    )


def _opt_plan(
    *,
    binding_name: str = 'orders',
    table_name: str = 'acme-proj.sales.orders',
    dialect: str = 'bigquery',
    projected_columns: tuple[str, ...] = ('order_id', 'customer_name'),
    required_columns: tuple[str, ...] | None = None,
    predicate_columns: tuple[str, ...] = (),
    pushed_predicates: tuple[str, ...] = (),
    projection_pruned: bool = True,
    available_columns: tuple[str, ...] = tuple(MIXED_BQ_SCHEMA),
    estimated_bytes_after: int | None = None,
) -> SourceOptimizationPlan:
    return SourceOptimizationPlan(
        source=TableIdentifier.parse(table_name, dialect=dialect),  # type: ignore[arg-type]  # ty: ignore[invalid-argument-type]
        alias='o',
        binding_name=binding_name,
        dialect=dialect,  # type: ignore[arg-type]  # ty: ignore[invalid-argument-type]
        available_columns=available_columns,
        projected_columns=projected_columns,
        required_columns=required_columns
        if required_columns is not None
        else projected_columns,
        predicate_columns=predicate_columns,
        projection_pruned=projection_pruned,
        projection_reason='pruned unused columns',
        pushed_predicates=pushed_predicates,
        estimated_bytes_after=estimated_bytes_after,
    )


def test_alloydb_fdw_keeps_heavy_dependencies_lazy() -> None:
    script = (
        'import sys; '
        'import airsql; '
        'import airsql.planner; '
        'import airsql.planner.alloydb_fdw; '
        "heavy = ('sqlglot', 'psycopg', 'google.cloud.bigquery'); "
        'loaded = [m for m in heavy if m in sys.modules]; '
        "assert not loaded, f'eagerly imported: {loaded}'"
    )
    proc = subprocess.run(  # noqa: S603
        [sys.executable, '-c', script],
        check=False,
        capture_output=True,
        text=True,
    )
    assert proc.returncode == 0, proc.stderr or proc.stdout


class TestAlloyDBFDWPlanning:
    """Planning bigquery_fdw and postgres_fdw sources into AlloyDB."""

    @pytest.mark.parametrize(
        ('source_type', 'relation_kind'),
        [
            (FederationSourceType.BIGQUERY_TABLE, RelationKind.MANAGED_TABLE),
            (
                FederationSourceType.BIGLAKE_ICEBERG,
                RelationKind.BIGLAKE_ICEBERG_EXTERNAL,
            ),
            (
                FederationSourceType.BIGLAKE_ICEBERG,
                RelationKind.BIGLAKE_MANAGED_ICEBERG,
            ),
            (None, RelationKind.BIGLAKE_ICEBERG_EXTERNAL),
            (None, RelationKind.BIGLAKE_MANAGED_ICEBERG),
        ],
    )
    def test_bigquery_fdw_supports_bq_managed_and_biglake_iceberg(
        self,
        source_type: FederationSourceType | None,
        relation_kind: RelationKind,
    ) -> None:
        plan = plan_alloydb_fdw_source(
            binding_name='orders',
            source_table=_bq_table(),
            source_caps=_bq_caps(relation_kind=relation_kind),
            target_caps=_alloydb_caps(),
            mapping=_bq_fdw_mapping(source_type=source_type),
            foreign_table=_bq_foreign_table(remote_relation_kind=relation_kind),
            policy=PlannerPolicy(movement=MovementMode.FEDERATED_ONLY),
            source_schema={'order_id': 'INT64', 'customer_name': 'STRING'},
        )
        assert plan.is_allowed is True
        assert plan.extension == 'bigquery_fdw'
        assert plan.remote_relation_kind is relation_kind
        assert plan.foreign_table_ref_sql == 'fdw.bq_orders'
        assert plan.setup_ddl_hint is not None
        assert 'CREATE FOREIGN TABLE fdw.bq_orders' in plan.setup_ddl_hint
        assert plan.provisions_extensions is False
        assert plan.provisions_iam is False
        assert plan.required_extensions == ('bigquery_fdw',)

    def test_bigquery_fdw_warns_on_non_standard_relation_kind(self) -> None:
        plan = plan_alloydb_fdw_source(
            binding_name='ext_orders',
            source_table=_bq_table(),
            source_caps=_bq_caps(relation_kind=RelationKind.EXTERNAL_TABLE),
            target_caps=_alloydb_caps(),
            mapping=_bq_fdw_mapping(),
            foreign_table=_bq_foreign_table(
                remote_relation_kind=RelationKind.EXTERNAL_TABLE
            ),
            source_schema={'order_id': 'INT64'},
        )
        assert plan.is_allowed is True
        assert any('not a standard BigQuery managed' in w for w in plan.warnings)

    @pytest.mark.parametrize(
        ('source_engine', 'source_type'),
        [
            (EngineKind.POSTGRES, FederationSourceType.POSTGRES),
            (EngineKind.POSTGRES, FederationSourceType.CLOUD_SQL_POSTGRES),
            (EngineKind.ALLOYDB, FederationSourceType.ALLOYDB_POSTGRES),
        ],
    )
    def test_postgres_fdw_supports_postgres_cloudsql_and_alloydb_sources(
        self,
        source_engine: EngineKind,
        source_type: FederationSourceType,
    ) -> None:
        plan = plan_alloydb_fdw_source(
            binding_name='customers',
            source_table=_pg_table(),
            source_caps=_pg_caps(engine=source_engine),
            target_caps=_alloydb_caps(),
            mapping=_pg_fdw_mapping(source_type=source_type),
            foreign_table=_pg_foreign_table(),
            policy=PlannerPolicy(movement=MovementMode.FEDERATED_ONLY),
            source_schema={'customer_id': 'integer', 'email': 'text'},
        )
        assert plan.is_allowed is True
        assert plan.extension == 'postgres_fdw'
        assert plan.foreign_table_ref_sql == 'fdw.pg_customers'
        assert plan.required_extensions == ('postgres_fdw',)
        assert plan.provisions_extensions is False
        assert plan.provisions_iam is False

    def test_provisions_extensions_and_iam_always_forbidden(self) -> None:
        with pytest.raises(ValueError, match='provisions'):
            AlloyDBFDWPlan(
                is_allowed=True,
                binding_name='orders',
                extension='bigquery_fdw',
                foreign_table=None,
                source_conn_id='bq_src',
                target_conn_id='alloydb_dst',
                remote_relation_kind=RelationKind.MANAGED_TABLE,
                pushdown_boundary=get_fdw_pushdown_boundary('bigquery_fdw'),
                provisions_extensions=True,
            )

        with pytest.raises(ValueError, match='provisions'):
            AlloyDBFDWPlan(
                is_allowed=True,
                binding_name='orders',
                extension='bigquery_fdw',
                foreign_table=None,
                source_conn_id='bq_src',
                target_conn_id='alloydb_dst',
                remote_relation_kind=RelationKind.MANAGED_TABLE,
                pushdown_boundary=get_fdw_pushdown_boundary('bigquery_fdw'),
                provisions_iam=True,
            )

    def test_policy_mapping_engine_and_region_rejections(self) -> None:
        missing = plan_alloydb_fdw_source(
            binding_name='orders',
            source_table=_bq_table(),
            source_caps=_bq_caps(),
            target_caps=_alloydb_caps(),
            mapping=None,
        )
        assert missing.is_allowed is False
        assert AlloyDBFDWRejectionCode.MISSING_MAPPING in _rejection_codes(missing)

        unapproved = plan_alloydb_fdw_source(
            binding_name='orders',
            source_table=_bq_table(),
            source_caps=_bq_caps(),
            target_caps=_alloydb_caps(),
            mapping=_bq_fdw_mapping(approved=False),
        )
        assert AlloyDBFDWRejectionCode.UNAPPROVED_MAPPING in _rejection_codes(
            unapproved
        )

        denied = plan_alloydb_fdw_source(
            binding_name='orders',
            source_table=_bq_table(),
            source_caps=_bq_caps(),
            target_caps=_alloydb_caps(),
            mapping=_bq_fdw_mapping(),
            policy=PlannerPolicy(allow_federation=False),
        )
        assert AlloyDBFDWRejectionCode.POLICY_DENIED in _rejection_codes(denied)

        mv_deny = plan_alloydb_fdw_source(
            binding_name='orders',
            source_table=_bq_table(),
            source_caps=_bq_caps(),
            target_caps=_alloydb_caps(),
            mapping=_bq_fdw_mapping(),
            policy=PlannerPolicy(movement=MovementMode.DENY),
        )
        assert AlloyDBFDWRejectionCode.POLICY_DENIED in _rejection_codes(mv_deny)

        wrong_target = plan_alloydb_fdw_source(
            binding_name='orders',
            source_table=_bq_table(),
            source_caps=_bq_caps(),
            target_caps=_pg_caps('pg_dst', engine=EngineKind.POSTGRES),
            mapping=_bq_fdw_mapping(target_conn_id='pg_dst'),
        )
        assert AlloyDBFDWRejectionCode.UNSUPPORTED_TARGET_ENGINE in _rejection_codes(
            wrong_target
        )

        ext_conflict = plan_alloydb_fdw_source(
            binding_name='orders',
            source_table=_bq_table(),
            source_caps=_bq_caps(),
            target_caps=_alloydb_caps(),
            mapping=_bq_fdw_mapping(),
            foreign_table=_pg_foreign_table(),
        )
        assert AlloyDBFDWRejectionCode.UNSUPPORTED_EXTENSION in _rejection_codes(
            ext_conflict
        )

        mismatch = plan_alloydb_fdw_source(
            binding_name='orders',
            source_table=_bq_table(),
            source_caps=_bq_caps(region=DEFAULT_REGION),
            target_caps=_alloydb_caps(region=OTHER_REGION),
            mapping=_bq_fdw_mapping(region=DEFAULT_REGION),
        )
        assert AlloyDBFDWRejectionCode.REGION_MISMATCH in _rejection_codes(mismatch)

        cross_allowed = plan_alloydb_fdw_source(
            binding_name='orders',
            source_table=_bq_table(),
            source_caps=_bq_caps(region=DEFAULT_REGION),
            target_caps=_alloydb_caps(region=OTHER_REGION),
            mapping=_bq_fdw_mapping(region=DEFAULT_REGION),
            foreign_table=_bq_foreign_table(location=DEFAULT_REGION),
            policy=PlannerPolicy(allow_cross_region=True),
        )
        assert cross_allowed.is_allowed is True

        unknown_reg = plan_alloydb_fdw_source(
            binding_name='orders',
            source_table=_bq_table(),
            source_caps=_bq_caps(region=None),
            target_caps=_alloydb_caps(region=DEFAULT_REGION),
            mapping=_bq_fdw_mapping(region=DEFAULT_REGION),
            policy=PlannerPolicy(require_known_region=True),
        )
        assert AlloyDBFDWRejectionCode.UNKNOWN_REGION in _rejection_codes(unknown_reg)


class TestBuildForeignTableDDLHint:
    """Identifier quoting, literal escaping, NUL/semicolon guards, and redaction."""

    def test_quoting_escaping_and_secret_redaction(self) -> None:
        meta = ForeignTableMetadata(
            foreign_table_name='My Schema.order"items',
            server_name='bq-srv"1',
            extension='bigquery_fdw',
            remote_table='acme-proj.sales.orders',
            options={
                'note': "O'Reilly",
                'table': 'orders',
                'password': 'super-secret-password',
                'dsn': 'postgresql://svc:leak_pw@db/prod',
                'custom"opt': 'postgresql://svc:inline_pw@db/prod',
            },
        )
        ddl = build_foreign_table_ddl_hint(meta)
        assert 'CREATE EXTENSION IF NOT EXISTS bigquery_fdw;' in ddl
        assert '"My Schema"."order""items"' in ddl
        assert 'SERVER "bq-srv""1"' in ddl
        assert "'O''Reilly'" in ddl
        assert '"custom""opt"' in ddl
        assert 'super-secret-password' not in ddl
        assert 'leak_pw' not in ddl
        assert 'inline_pw' not in ddl
        assert "'[REDACTED]'" in ddl

    @pytest.mark.parametrize(
        'bad_value',
        ['bad;DROP TABLE x', 'bad\x00name', '   '],
    )
    def test_rejects_unsafe_identifiers_with_nul_semicolon_or_empty(
        self, bad_value: str
    ) -> None:
        with pytest.raises(ValueError):
            ForeignTableMetadata(
                foreign_table_name=bad_value,
                server_name='srv',
                extension='bigquery_fdw',
                remote_table='proj.ds.tbl',
            )

    def test_rejects_nul_in_options(self) -> None:
        with pytest.raises(ValueError, match='NUL'):
            ForeignTableMetadata(
                foreign_table_name='fdw.t',
                server_name='srv',
                extension='bigquery_fdw',
                remote_table='proj.ds.tbl',
                options={'table': 'a\x00b'},
            )

    @pytest.mark.parametrize(
        'bad_ext',
        [
            'file_fdw',
            'native_gcs_external_table',
            'gcs_external_table',
            'gcs_fdw',
            'google_columnar_engine',
            'columnar_engine',
            'oracle_fdw',
        ],
    )
    def test_build_ddl_hint_rejects_platform_misconceptions_and_unknown_ext(
        self, bad_ext: str
    ) -> None:
        meta = ForeignTableMetadata(
            foreign_table_name='fdw.bad_tbl',
            server_name='bad_srv',
            extension=bad_ext,
            remote_table='gs://bucket/data.parquet',
        )
        with pytest.raises(ValueError):
            build_foreign_table_ddl_hint(meta)


class TestFDWTypeValidationAndPruning:
    """Data type mapping matrices and projection-pruning type checks."""

    @pytest.mark.parametrize(
        ('bq_type', 'expected_pg', 'expects_warning'),
        [
            ('BOOL', 'boolean', False),
            ('BOOLEAN', 'boolean', False),
            ('INT64', 'bigint', False),
            ('INT', 'bigint', False),
            ('INTEGER', 'bigint', False),
            ('SMALLINT', 'bigint', False),
            ('BIGINT', 'bigint', False),
            ('TINYINT', 'bigint', False),
            ('BYTEINT', 'bigint', False),
            ('FLOAT64', 'double precision', False),
            ('FLOAT', 'double precision', False),
            ('STRING', 'text', False),
            ('STRING(120)', 'text', False),
            ('BYTES', 'bytea', False),
            ('BYTES(64)', 'bytea', False),
            ('DATE', 'date', False),
            ('TIME', 'time without time zone', False),
            ('DATETIME', 'timestamp without time zone', False),
            ('TIMESTAMP', 'timestamp with time zone', False),
            ('JSON', 'jsonb', False),
            ('NUMERIC', 'numeric', False),
            ('NUMERIC(10)', 'numeric(10)', False),
            ('NUMERIC(12, 2)', 'numeric(12, 2)', False),
            ('DECIMAL(38, 9)', 'numeric(38, 9)', False),
            ('BIGNUMERIC', 'numeric', True),
            ('BIGDECIMAL', 'numeric', True),
            ('BIGNUMERIC(50, 10)', 'numeric(50, 10)', True),
            ('NUMERIC(50, 10)', 'numeric(50, 10)', True),
            ('ARRAY<STRING>', 'text[]', False),
            ('ARRAY<INT64>', 'bigint[]', False),
            ('ARRAY<NUMERIC(10, 2)>', 'numeric(10, 2)[]', False),
            ('ARRAY<BIGNUMERIC>', 'numeric[]', True),
        ],
    )
    def test_bigquery_to_alloydb_supported_types(
        self,
        bq_type: str,
        expected_pg: str,
        expects_warning: bool,
    ) -> None:
        pg_type, reason, warning = validate_bigquery_to_alloydb_type(bq_type)
        assert pg_type == expected_pg
        assert reason is None
        assert (warning is not None) is expects_warning

    @pytest.mark.parametrize(
        'unsupported_bq_type',
        [
            'GEOGRAPHY',
            'STRUCT<a INT64, b STRING>',
            'STRUCT',
            'RECORD',
            'INTERVAL',
            'RANGE<DATE>',
            'RANGE',
            'ARRAY<ARRAY<INT64>>',
            'ARRAY<STRUCT<a INT64>>',
            'ARRAY<>',
            '',
            '   ',
            'HLL_SKETCH',
        ],
    )
    def test_bigquery_to_alloydb_rejects_unsupported_types(
        self, unsupported_bq_type: str
    ) -> None:
        pg_type, reason, _ = validate_bigquery_to_alloydb_type(unsupported_bq_type)
        assert pg_type is None
        assert reason is not None

    def test_projection_pruning_allows_pruned_unsupported_columns_but_select_star_fails(
        self,
    ) -> None:
        pruned_plan = plan_alloydb_fdw_source(
            binding_name='orders',
            source_table=_bq_table(),
            source_caps=_bq_caps(),
            target_caps=_alloydb_caps(),
            mapping=_bq_fdw_mapping(),
            foreign_table=_bq_foreign_table(),
            source_schema=MIXED_BQ_SCHEMA,
            optimization_plans=(
                _opt_plan(
                    projected_columns=('order_id', 'customer_name'),
                    projection_pruned=True,
                ),
            ),
        )
        assert pruned_plan.is_allowed is True
        assert [c.column_name for c in pruned_plan.column_type_checks] == [
            'order_id',
            'customer_name',
        ]

        unpruned_plan = plan_alloydb_fdw_source(
            binding_name='orders',
            source_table=_bq_table(),
            source_caps=_bq_caps(),
            target_caps=_alloydb_caps(),
            mapping=_bq_fdw_mapping(),
            foreign_table=_bq_foreign_table(),
            source_schema=MIXED_BQ_SCHEMA,
            optimization_plans=(
                _opt_plan(
                    projected_columns=tuple(MIXED_BQ_SCHEMA),
                    projection_pruned=False,
                ),
            ),
        )
        assert unpruned_plan.is_allowed is False
        assert AlloyDBFDWRejectionCode.UNSUPPORTED_TYPE in _rejection_codes(
            unpruned_plan
        )

    def test_strict_type_validation_rejects_unknown_schema(self) -> None:
        plan = plan_alloydb_fdw_source(
            binding_name='orders',
            source_table=_bq_table(),
            source_caps=_bq_caps(),
            target_caps=_alloydb_caps(),
            mapping=_bq_fdw_mapping(),
            strict_type_validation=True,
        )
        assert plan.is_allowed is False
        assert AlloyDBFDWRejectionCode.UNKNOWN_SCHEMA in _rejection_codes(plan)

        schema_spec = SchemaSpec(
            columns=(
                ColumnSpec(
                    name='order_id',
                    raw_type='INT64',
                    canonical_type=CanonicalType.INT64,
                ),
            ),
            dialect='bigquery',
        )
        missing_col = plan_alloydb_fdw_source(
            binding_name='orders',
            source_table=_bq_table(),
            source_caps=_bq_caps(),
            target_caps=_alloydb_caps(),
            mapping=_bq_fdw_mapping(),
            source_schema=schema_spec,
            optimization_plans=(_opt_plan(projected_columns=('order_id', 'missing')),),
            strict_type_validation=True,
        )
        assert missing_col.is_allowed is False
        assert AlloyDBFDWRejectionCode.UNKNOWN_SCHEMA in _rejection_codes(missing_col)

    @pytest.mark.parametrize(
        'pg_type',
        [
            'boolean',
            'smallint',
            'integer',
            'bigint',
            'real',
            'double precision',
            'text',
            'uuid',
            'bytea',
            'date',
            'timestamptz',
            'jsonb',
            'inet',
            'int4range',
            'int8range',
            'numrange',
            'tsrange',
            'tstzrange',
            'daterange',
            'int4multirange',
            'tstzmultirange',
            'text[]',
            'integer[]',
            'text array',
            'ARRAY<text>',
            'pg_catalog.int4',
            'numeric(10, 2)',
            'numeric(1000, 0)',
            'varchar(255)',
            'timestamp(6)',
            'timestamp(0) with time zone',
            'interval(3)',
            'bit varying(8)',
            'float',
            'float(1)',
            'float(24)',
            'float(53)',
        ],
    )
    def test_postgres_fdw_accepts_scalars_ranges_arrays_and_valid_modifiers(
        self, pg_type: str
    ) -> None:
        resolved, reason, warning = validate_postgres_fdw_type(pg_type)
        assert resolved is not None
        assert reason is None
        assert warning is None

    @pytest.mark.parametrize(
        'bad_pg_type',
        [
            'numeric(foo)',
            'numeric(0)',
            'numeric(1001)',
            'numeric(5, 6)',
            'numeric()',
            'varchar(0)',
            'varchar(abc)',
            'timestamp(7)',
            'timestamp(-1)',
            'float(foo)',
            'float(0)',
            'float(54)',
            'float(99)',
            'float(1, 2)',
            'float()',
            'integer[][]',
            'ARRAY<ARRAY<text>>',
            'regclass',
            'trigger',
            'internal',
            'void',
            'anyelement',
            'unknown',
            'pg_lsn',
            '',
            'custom_udt_not_supported',
        ],
    )
    def test_postgres_fdw_rejects_invalid_modifiers_pseudo_and_multidim(
        self, bad_pg_type: str
    ) -> None:
        resolved, reason, _ = validate_postgres_fdw_type(bad_pg_type)
        assert resolved is None
        assert reason is not None


class TestPushdownAndCostBoundaries:
    """FDW pushdown capabilities, predicate retention, and cost/row bounds."""

    def test_pushdown_boundaries_differ_for_bigquery_fdw_vs_postgres_fdw(self) -> None:
        bq_bound = get_fdw_pushdown_boundary(AlloyDBFDWExtension.BIGQUERY_FDW)
        pg_bound = get_fdw_pushdown_boundary('postgres_fdw')

        assert bq_bound.supports_projection_pushdown is True
        assert bq_bound.supports_predicate_pushdown is True
        assert bq_bound.supports_limit_pushdown is True
        assert bq_bound.supports_aggregate_pushdown is False
        assert bq_bound.supports_join_pushdown is False
        assert bq_bound.supports_sort_pushdown is False
        assert bq_bound.supports_writes is False
        assert bq_bound.recommended_max_rows == 5_000_000
        assert bq_bound.recommended_max_bytes == 2 * 1024**3

        assert pg_bound.supports_aggregate_pushdown is True
        assert pg_bound.supports_join_pushdown is True
        assert pg_bound.supports_sort_pushdown is True
        assert pg_bound.supports_writes is False
        assert pg_bound.recommended_max_rows is None
        assert pg_bound.recommended_max_bytes is None
        assert bq_bound.to_dict()['extension'] == 'bigquery_fdw'

    def test_predicate_pushdown_vs_local_retention(self) -> None:
        opt = _opt_plan(
            projected_columns=('order_id', 'customer_name'),
            predicate_columns=('region', 'amount'),
            pushed_predicates=(
                "region = 'us'",
                'amount >= %(min_amt)s',
                'amount INVALID_OP ???',
            ),
        )
        plan = plan_alloydb_fdw_source(
            binding_name='orders',
            source_table=_bq_table(),
            source_caps=_bq_caps(),
            target_caps=_alloydb_caps(),
            mapping=_bq_fdw_mapping(),
            foreign_table=_bq_foreign_table(),
            source_schema=MIXED_BQ_SCHEMA,
            optimization_plans=(opt,),
        )
        assert plan.is_allowed is True
        assert plan.pushed_predicates == ("region = 'us'",)
        assert plan.retained_predicates == (
            'amount >= %(min_amt)s',
            'amount INVALID_OP ???',
        )
        assert 'amount' in plan.projected_columns

    def test_max_staged_limits_reject_and_recommended_bounds_warn(self) -> None:
        rejected = plan_alloydb_fdw_source(
            binding_name='orders',
            source_table=_bq_table(),
            source_caps=_bq_caps(),
            target_caps=_alloydb_caps(),
            mapping=_bq_fdw_mapping(),
            policy=PlannerPolicy(max_staged_rows=1_000, max_staged_bytes=10_000),
            source_stats={'estimated_rows': 2_000, 'estimated_bytes': 20_000},
        )
        assert rejected.is_allowed is False
        assert (
            rejected.rejections[0].code
            is AlloyDBFDWRejectionCode.COST_OR_ROW_LIMIT_EXCEEDED
        )
        assert len(rejected.rejections) == 2

        warned = plan_alloydb_fdw_source(
            binding_name='orders',
            source_table=_bq_table(),
            source_caps=_bq_caps(),
            target_caps=_alloydb_caps(),
            mapping=_bq_fdw_mapping(),
            source_schema={'order_id': 'INT64'},
            source_stats={
                'estimated_rows': 6_000_000,
                'estimated_bytes': 3 * 1024**3,
            },
        )
        assert warned.is_allowed is True
        assert len(warned.warnings) == 2
        assert sum('recommended FDW threshold' in w for w in warned.warnings) == 2


class TestAlloyDBPlatformBoundaries:
    """Rejections for file_fdw, GCS external tables, and google_columnar_engine."""

    @pytest.mark.parametrize(
        ('mechanism', 'expected_code'),
        [
            ('file_fdw', AlloyDBFDWRejectionCode.PLATFORM_UNSUPPORTED_FILE_FDW),
            (
                'native_gcs_external_table',
                AlloyDBFDWRejectionCode.PLATFORM_UNSUPPORTED_GCS_EXTERNAL,
            ),
            (
                'gcs_external_table',
                AlloyDBFDWRejectionCode.PLATFORM_UNSUPPORTED_GCS_EXTERNAL,
            ),
            (
                'gcs_fdw',
                AlloyDBFDWRejectionCode.PLATFORM_UNSUPPORTED_GCS_EXTERNAL,
            ),
            (
                'google_columnar_engine',
                AlloyDBFDWRejectionCode.MISCONCEPTION_COLUMNAR_ENGINE,
            ),
            (
                'columnar_engine',
                AlloyDBFDWRejectionCode.MISCONCEPTION_COLUMNAR_ENGINE,
            ),
        ],
    )
    def test_platform_boundaries_rejected_via_validator_ft_and_mapping(
        self,
        mechanism: str,
        expected_code: AlloyDBFDWRejectionCode,
    ) -> None:
        direct = validate_alloydb_platform_mechanism(mechanism)
        assert direct is not None
        assert direct.code is expected_code

        via_ft = plan_alloydb_fdw_source(
            binding_name='bad_src',
            source_table=_bq_table(),
            source_caps=_bq_caps(),
            target_caps=_alloydb_caps(),
            mapping=_bq_fdw_mapping(),
            foreign_table=ForeignTableMetadata(
                foreign_table_name='fdw.bad',
                server_name='srv',
                extension=mechanism,
                remote_table='gs://bucket/file.parquet',
            ),
        )
        assert via_ft.is_allowed is False
        assert _rejection_codes(via_ft) == {expected_code}

        via_mapping_conn = plan_alloydb_fdw_source(
            binding_name='bad_src',
            source_table=_bq_table(),
            source_caps=_bq_caps(),
            target_caps=_alloydb_caps(),
            mapping=FederationMapping(
                source_conn_id='bq_src',
                target_conn_id='alloydb_dst',
                federation_conn_id=mechanism,
                mechanism=FederationMechanism.BIGQUERY_FDW,
                region=DEFAULT_REGION,
            ),
            foreign_table=None,
        )
        assert via_mapping_conn.is_allowed is False
        assert _rejection_codes(via_mapping_conn) == {expected_code}

        duck_mapping: Any = SimpleNamespace(
            source_conn_id='bq_src',
            target_conn_id='alloydb_dst',
            federation_conn_id='custom_srv',
            mechanism=mechanism,
            approved=True,
            region=DEFAULT_REGION,
            source_type=None,
        )
        via_mapping_mech = plan_alloydb_fdw_source(
            binding_name='bad_src',
            source_table=_bq_table(),
            source_caps=_bq_caps(),
            target_caps=_alloydb_caps(),
            mapping=duck_mapping,
            foreign_table=None,
        )
        assert via_mapping_mech.is_allowed is False
        assert _rejection_codes(via_mapping_mech) == {expected_code}

    def test_alloydb_engine_capability_notes_document_boundaries(self) -> None:
        alloy_notes = ' '.join(DEFAULT_ENGINE_CAPABILITIES[EngineKind.ALLOYDB].notes)
        assert 'file_fdw' in alloy_notes
        assert 'native GCS external tables' in alloy_notes
        assert 'google_columnar_engine' in alloy_notes
        assert 'alloydb_sync' in alloy_notes
        assert 'drops and recreates' in alloy_notes
        assert DEFAULT_ENGINE_CAPABILITIES[EngineKind.POSTGRES].notes == ()


class TestRewriteSQLWithFDWTables:
    """Fail-closed SQL rewriting for AlloyDB FDW foreign tables."""

    def test_raises_on_rejected_plan_and_missing_foreign_table_ref(self) -> None:
        rejected = plan_alloydb_fdw_source(
            binding_name='orders',
            source_table=_bq_table(),
            source_caps=_bq_caps(),
            target_caps=_alloydb_caps(),
            mapping=None,
        )
        with pytest.raises(AlloyDBFDWPlanError):
            rewrite_sql_with_fdw_tables(
                'SELECT order_id FROM orders',
                {'orders': rejected},
                sources={'orders': _bq_table()},
            )

        no_ft = plan_alloydb_fdw_source(
            binding_name='orders',
            source_table=_bq_table(),
            source_caps=_bq_caps(),
            target_caps=_alloydb_caps(),
            mapping=_bq_fdw_mapping(),
            foreign_table=None,
        )
        assert no_ft.is_allowed is True
        assert no_ft.foreign_table_ref_sql is None
        with pytest.raises(ValueError, match='foreign_table_ref_sql is missing'):
            rewrite_sql_with_fdw_tables(
                'SELECT order_id FROM orders',
                {'orders': no_ft},
                sources={'orders': _bq_table()},
            )

    def test_rewrites_logical_binding_and_source_table_cleanly(self) -> None:
        pg_tbl = _pg_table(table_name='crm.customers')
        plan = plan_alloydb_fdw_source(
            binding_name='customers',
            source_table=pg_tbl,
            source_caps=_pg_caps(),
            target_caps=_alloydb_caps(),
            mapping=_pg_fdw_mapping(),
            foreign_table=_pg_foreign_table(foreign_table_name='fdw.pg_customers'),
        )
        sql = (
            'WITH customers AS (SELECT 1 AS customer_id) '
            'SELECT c.customer_id, l.id '
            'FROM crm.customers AS c '
            'JOIN public.local_orders AS l ON c.customer_id = l.customer_id '
            'JOIN customers AS cte_c ON cte_c.customer_id = c.customer_id'
        )
        rewritten = rewrite_sql_with_fdw_tables(
            sql,
            {'customers': plan},
            sources={'customers': pg_tbl},
        )
        assert 'fdw.pg_customers AS c' in rewritten
        assert 'public.local_orders AS l' in rewritten
        assert 'WITH customers AS (SELECT 1 AS customer_id)' in rewritten

        binding_sql = 'SELECT c.customer_id FROM customers AS c'
        rewritten_binding = rewrite_sql_with_fdw_tables(
            binding_sql,
            {'customers': plan},
            sources={'customers': pg_tbl},
        )
        assert 'fdw.pg_customers AS c' in rewritten_binding


class TestAlloyDBSyncSafety:
    """Fail-closed safety evaluation for opt-in alloydb_sync."""

    def test_descriptor_properties_and_to_dict(self) -> None:
        payload = ALLOYDB_SYNC_STRATEGY_DESCRIPTOR.to_dict()
        assert json.loads(json.dumps(payload)) == payload
        assert ALLOYDB_SYNC_STRATEGY_DESCRIPTOR.supports_reader_safe_replace is False
        assert ALLOYDB_SYNC_STRATEGY_DESCRIPTOR.drops_and_recreates_on_replace is True
        assert '#77' in ' '.join(ALLOYDB_SYNC_STRATEGY_DESCRIPTOR.safety_notes)

    @pytest.mark.parametrize(
        ('write_mode', 'require_reader_safe_replace'),
        [
            (modes.Replace(reader_safe=True), False),
            (modes.LoadReaderSafeReplace(), False),
            (WriteModeKind.READER_SAFE_REPLACE, False),
            (modes.Append(), True),
            (modes.Replace(reader_safe=False), True),
        ],
    )
    def test_unconditionally_rejects_reader_safe_replace(
        self,
        write_mode: Any,
        require_reader_safe_replace: bool,
    ) -> None:
        evaluation = evaluate_alloydb_sync_strategy(
            source_caps=_bq_caps(),
            target_caps=_alloydb_caps(),
            write_mode=write_mode,
            policy=PlannerPolicy(allow_alloydb_sync=True),
            require_reader_safe_replace=require_reader_safe_replace,
        )
        assert evaluation.eligible is False
        assert evaluation.reader_safe_required is True
        assert (
            AlloyDBSyncRejectionCode.READER_SAFE_REPLACE_UNSUPPORTED
            in _sync_rejection_codes(evaluation)
        )
        msg = evaluation.explain()
        assert 'drops and recreates' in msg
        assert '#77' in msg
        assert evaluation.recommended_alternative is not None
        assert 'bq_to_pg_direct_arrow' in evaluation.recommended_alternative
        assert 'bq_to_pg_gcs_staging' in evaluation.recommended_alternative
        with pytest.raises(AlloyDBSyncSafetyError):
            evaluation.require_eligible()

    def test_rejects_opt_in_engine_pair_read_only_policy_regions_and_modes(
        self,
    ) -> None:
        not_opted = evaluate_alloydb_sync_strategy(
            source_caps=_bq_caps(),
            target_caps=_alloydb_caps(),
            write_mode=modes.Append(),
            policy=PlannerPolicy(allow_alloydb_sync=False),
        )
        assert not_opted.eligible is False
        assert AlloyDBSyncRejectionCode.SYNC_NOT_OPTED_IN in _sync_rejection_codes(
            not_opted
        )

        bq_to_pg = evaluate_alloydb_sync_strategy(
            source_caps=_bq_caps(),
            target_caps=_pg_caps('pg_dst', engine=EngineKind.POSTGRES),
            write_mode=modes.Append(),
            policy=PlannerPolicy(allow_alloydb_sync=True),
        )
        assert (
            AlloyDBSyncRejectionCode.UNSUPPORTED_ENGINE_PAIR
            in _sync_rejection_codes(bq_to_pg)
        )

        pg_to_alloy = evaluate_alloydb_sync_strategy(
            source_caps=_pg_caps(),
            target_caps=_alloydb_caps(),
            write_mode=modes.Append(),
            policy=PlannerPolicy(allow_alloydb_sync=True),
        )
        assert (
            AlloyDBSyncRejectionCode.UNSUPPORTED_ENGINE_PAIR
            in _sync_rejection_codes(pg_to_alloy)
        )

        ro_target = evaluate_alloydb_sync_strategy(
            source_caps=_bq_caps(),
            target_caps=_alloydb_caps(read_only=True),
            write_mode=modes.Append(),
            policy=PlannerPolicy(allow_alloydb_sync=True),
        )
        assert AlloyDBSyncRejectionCode.READ_ONLY_TARGET in _sync_rejection_codes(
            ro_target
        )

        for movement in (MovementMode.DENY, MovementMode.FEDERATED_ONLY):
            pol_denied = evaluate_alloydb_sync_strategy(
                source_caps=_bq_caps(),
                target_caps=_alloydb_caps(),
                write_mode=modes.Append(),
                policy=PlannerPolicy(allow_alloydb_sync=True, movement=movement),
            )
            assert AlloyDBSyncRejectionCode.POLICY_DENIED in _sync_rejection_codes(
                pol_denied
            )

        reg_mismatch = evaluate_alloydb_sync_strategy(
            source_caps=_bq_caps(region=DEFAULT_REGION),
            target_caps=_alloydb_caps(region=OTHER_REGION),
            write_mode=modes.Append(),
            policy=PlannerPolicy(allow_alloydb_sync=True),
        )
        assert AlloyDBSyncRejectionCode.REGION_MISMATCH in _sync_rejection_codes(
            reg_mismatch
        )

        unk_region = evaluate_alloydb_sync_strategy(
            source_caps=_bq_caps(region=None),
            target_caps=_alloydb_caps(region=DEFAULT_REGION),
            write_mode=modes.Append(),
            policy=PlannerPolicy(allow_alloydb_sync=True, require_known_region=True),
        )
        assert AlloyDBSyncRejectionCode.UNKNOWN_REGION in _sync_rejection_codes(
            unk_region
        )

        for bad_mode in (
            modes.Merge(conflict_columns=('id',)),
            modes.DeleteInsert(where='id = 1'),
            modes.FailIfExists(),
        ):
            bad_eval = evaluate_alloydb_sync_strategy(
                source_caps=_bq_caps(),
                target_caps=_alloydb_caps(),
                write_mode=bad_mode,
                policy=PlannerPolicy(allow_alloydb_sync=True),
            )
            assert (
                AlloyDBSyncRejectionCode.UNSUPPORTED_WRITE_MODE
                in _sync_rejection_codes(bad_eval)
            )

    def test_allows_append_and_unsafe_replace_with_warning(self) -> None:
        append_eval = evaluate_alloydb_sync_strategy(
            source_caps=_bq_caps(),
            target_caps=_alloydb_caps(),
            write_mode=modes.Append(),
            policy=PlannerPolicy(allow_alloydb_sync=True),
        )
        assert append_eval.require_eligible() is append_eval
        assert append_eval.warnings == ()

        replace_eval = evaluate_alloydb_sync_strategy(
            source_caps=_bq_caps(),
            target_caps=_alloydb_caps(),
            write_mode=modes.Replace(reader_safe=False),
            policy=PlannerPolicy(allow_alloydb_sync=True),
        )
        assert replace_eval.eligible is True
        assert any('drops and recreates' in w for w in replace_eval.warnings)
        payload = replace_eval.to_dict()
        assert json.loads(json.dumps(payload)) == payload


class TestPostgresBackendFDWCatalogHelpers:
    """Opt-in FDW catalog helpers on PostgresBackend using FakePGConn."""

    @staticmethod
    def _backend(handler: Any = None) -> tuple[PostgresBackend, FakePGConn]:
        conn = FakePGConn(handler)
        bk = PostgresBackend('alloydb_conn')
        bk._get_hook = lambda: FakePostgresHook('alloydb_conn', conn)  # type: ignore[method-assign]  # ty: ignore[invalid-assignment]
        return bk, conn

    def test_is_foreign_table_true_false_and_session_temp_zero_queries(self) -> None:
        bk_true, conn_true = self._backend(lambda _sql, _p: {'rows': [(True,)]})
        assert (
            bk_true.is_foreign_table(Table(conn_id='alloydb_conn', table_name='fdw.t'))
            is True
        )
        assert len(conn_true.executed) == 1

        bk_false, _ = self._backend(lambda _sql, _p: {'rows': [(False,)]})
        assert (
            bk_false.is_foreign_table(
                Table(conn_id='alloydb_conn', table_name='public.t')
            )
            is False
        )

        bk_tmp, conn_tmp = self._backend()
        tmp_tbl = Table(
            conn_id='alloydb_conn',
            table_name='tmp_items',
            temporary=True,
            temporary_mode='session',
            db_type='postgres',
        )
        assert bk_tmp.is_foreign_table(tmp_tbl) is False
        assert conn_tmp.executed == []

    def test_get_foreign_table_metadata_redacts_secrets_and_never_queries_user_mapping(
        self,
    ) -> None:
        def _handler(_sql: str, _params: Any) -> dict[str, Any]:
            return {
                'rows': [
                    (
                        'fdw',
                        'remote_orders',
                        'bq_srv',
                        'bigquery_fdw',
                        [
                            'project_id=acme-proj',
                            'query=SELECT id FROM orders WHERE status = 1',
                            'password=super_secret_pw',
                            'api_token=tok_12345',
                            'endpoint=postgresql://svc:inline_secret@db/prod',
                        ],
                    )
                ]
            }

        bk, conn = self._backend(_handler)
        meta = bk.get_foreign_table_metadata(
            Table(conn_id='alloydb_conn', table_name='fdw.remote_orders')
        )
        assert meta is not None
        assert meta.foreign_table_name == 'fdw.remote_orders'
        assert meta.server_name == 'bq_srv'
        assert meta.extension == 'bigquery_fdw'
        assert meta.options['query'] == 'SELECT id FROM orders WHERE status = 1'
        assert meta.options['password'] == '[REDACTED]'  # noqa: S105
        assert meta.options['api_token'] == '[REDACTED]'  # noqa: S105
        assert 'inline_secret' not in meta.options['endpoint']
        assert all('pg_user_mapping' not in sql.lower() for sql, _ in conn.executed)

        bk_none, conn_none = self._backend(lambda _sql, _p: {'rows': []})
        assert (
            bk_none.get_foreign_table_metadata(
                Table(conn_id='alloydb_conn', table_name='public.missing')
            )
            is None
        )
        assert all(
            'pg_user_mapping' not in sql.lower() for sql, _ in conn_none.executed
        )

        bk_tmp, conn_tmp = self._backend()
        tmp_tbl = Table(
            conn_id='alloydb_conn',
            table_name='tmp_items',
            temporary=True,
            temporary_mode='session',
            db_type='postgres',
        )
        assert bk_tmp.get_foreign_table_metadata(tmp_tbl) is None
        assert conn_tmp.executed == []

    def test_list_installed_fdw_extensions_and_describe_capabilities(self) -> None:
        bk, conn = self._backend(
            lambda _sql, _p: {'rows': [('bigquery_fdw',), ('postgres_fdw',)]}
        )
        assert bk.list_installed_fdw_extensions() == ('bigquery_fdw', 'postgres_fdw')
        assert len(conn.executed) == 1

        bk_caps, conn_caps = self._backend()
        caps = bk_caps.describe_foreign_table_capabilities(
            Table(conn_id='alloydb_conn', table_name='fdw.orders'),
            region=DEFAULT_REGION,
        )
        assert caps.engine is EngineKind.ALLOYDB
        assert caps.relation_kind is RelationKind.FOREIGN_TABLE
        assert caps.read_only is True
        assert caps.region == DEFAULT_REGION
        assert conn_caps.executed == []


class TestCrossEngineFDWPlanning:
    """Integration with plan_cross_engine_sql for FDW reads, misconceptions, and guards."""

    def test_bigquery_fdw_and_postgres_fdw_rewrite_dependencies_and_fingerprint(
        self,
    ) -> None:
        bq_src = _bq_table('bq_src', 'acme-proj.sales.orders')
        pg_src = _pg_table('pg_src', 'crm.customers')
        bq_ft = _bq_foreign_table(foreign_table_name='fdw.bq_orders')
        pg_ft = _pg_foreign_table(foreign_table_name='fdw.pg_customers')

        def _plan(
            *,
            src: Table,
            src_engine: EngineKind,
            sql: str,
            binding_name: str,
            mapping: FederationMapping,
            foreign_table: ForeignTableMetadata,
        ) -> Any:
            return plan_cross_engine_sql(
                CrossEnginePlanRequest(
                    sql=sql,
                    sources={binding_name: src},
                    execution_engine=ConnectorCapabilities(
                        conn_id='alloydb_dst',
                        engine=EngineKind.ALLOYDB,
                        region=DEFAULT_REGION,
                    ),
                    endpoint_capabilities={
                        src.conn_id: ConnectorCapabilities(
                            conn_id=src.conn_id,
                            engine=src_engine,
                            region=DEFAULT_REGION,
                        ),
                    },
                    planner_policy=PlannerPolicy(movement=MovementMode.FEDERATED_ONLY),
                    federation_mappings=(mapping,),
                    alloydb_foreign_tables={binding_name: foreign_table},
                    schemas={
                        binding_name: {
                            'id': 'INT64'
                            if src_engine is EngineKind.BIGQUERY
                            else 'integer'
                        }
                    },
                )
            )

        bq_plan = _plan(
            src=bq_src,
            src_engine=EngineKind.BIGQUERY,
            sql='SELECT id FROM orders',
            binding_name='orders',
            mapping=_bq_fdw_mapping(),
            foreign_table=bq_ft,
        )
        pg_plan = _plan(
            src=pg_src,
            src_engine=EngineKind.POSTGRES,
            sql='SELECT id FROM customers',
            binding_name='customers',
            mapping=_pg_fdw_mapping(),
            foreign_table=pg_ft,
        )

        assert bq_plan.is_allowed is True
        assert bq_plan.executable_sql is not None
        assert 'fdw.bq_orders' in bq_plan.executable_sql
        assert bq_plan.source_bindings[0].placement is PlacementKind.FEDERATED_READ
        assert 'bq_fdw_srv' in bq_plan.dependencies.required_federation_conn_ids
        assert 'fdw_plan: status=allowed extension=bigquery_fdw' in bq_plan.explain()
        payload = bq_plan.to_dict()
        assert json.loads(json.dumps(payload)) == payload

        assert pg_plan.is_allowed is True
        assert pg_plan.executable_sql is not None
        assert 'fdw.pg_customers' in pg_plan.executable_sql
        assert pg_plan.source_bindings[0].placement is PlacementKind.FEDERATED_READ
        assert 'pg_fdw_srv' in pg_plan.dependencies.required_federation_conn_ids
        assert bq_plan.fingerprint.digest != pg_plan.fingerprint.digest

        alt_bq_ft = _bq_foreign_table(foreign_table_name='fdw.bq_orders_v2')
        alt_bq_plan = _plan(
            src=bq_src,
            src_engine=EngineKind.BIGQUERY,
            sql='SELECT id FROM orders',
            binding_name='orders',
            mapping=_bq_fdw_mapping(),
            foreign_table=alt_bq_ft,
        )
        assert alt_bq_plan.fingerprint.digest != bq_plan.fingerprint.digest

    @pytest.mark.parametrize(
        'misconception',
        ['file_fdw', 'gcs_external_table', 'google_columnar_engine'],
    )
    def test_colocated_platform_misconceptions_fail_closed(
        self, misconception: str
    ) -> None:
        colocated_tbl = Table(
            conn_id='alloydb_main',
            table_name='public.external_data',
            db_type='postgres',
        )
        plan = plan_cross_engine_sql(
            CrossEnginePlanRequest(
                sql='SELECT id FROM ext_src',
                sources={'ext_src': colocated_tbl},
                execution_engine=ConnectorCapabilities(
                    conn_id='alloydb_main',
                    engine=EngineKind.ALLOYDB,
                    region=DEFAULT_REGION,
                ),
                alloydb_foreign_tables={
                    'ext_src': ForeignTableMetadata(
                        foreign_table_name='fdw.bad_tbl',
                        server_name='bad_srv',
                        extension=misconception,
                        remote_table='gs://bucket/file.parquet',
                    )
                },
            )
        )
        assert plan.is_allowed is False
        assert plan.source_bindings[0].placement is PlacementKind.REJECTED

    def test_explicit_fdw_mapping_without_foreign_table_fails_closed(self) -> None:
        bq_src = _bq_table('bq_src', 'acme-proj.sales.orders')
        plan = plan_cross_engine_sql(
            CrossEnginePlanRequest(
                sql='SELECT id FROM orders',
                sources={'orders': bq_src},
                execution_engine=ConnectorCapabilities(
                    conn_id='alloydb_dst',
                    engine=EngineKind.ALLOYDB,
                    region=DEFAULT_REGION,
                ),
                endpoint_capabilities={
                    'bq_src': ConnectorCapabilities(
                        conn_id='bq_src',
                        engine=EngineKind.BIGQUERY,
                        region=DEFAULT_REGION,
                    ),
                },
                planner_policy=PlannerPolicy(
                    movement=MovementMode.ALLOW,
                    allow_federation=True,
                ),
                federation_mappings=(_bq_fdw_mapping(),),
                staging_routes=(
                    StagingRoute(
                        bucket='stage-bucket',
                        scheme='gs',
                        formats=('parquet',),
                        conn_id='bq_src',
                    ),
                ),
            )
        )
        assert plan.is_allowed is False
        assert plan.executable_sql is None
        assert any('foreign_table_ref_sql is missing' in r for r in plan.reasons)

    def test_read_only_foreign_table_destination_write_rejected_upfront(self) -> None:
        src = Table(conn_id='alloydb_dst', table_name='public.src', db_type='postgres')
        dst = Table(conn_id='alloydb_dst', table_name='fdw.ro_dst', db_type='postgres')
        plan = plan_cross_engine_sql(
            CrossEnginePlanRequest(
                sql='SELECT id FROM src',
                sources={'src': src},
                destination=dst,
                write_mode=modes.Append(),
                execution_engine=ConnectorCapabilities(
                    conn_id='alloydb_dst',
                    engine=EngineKind.ALLOYDB,
                    region=DEFAULT_REGION,
                ),
                endpoint_capabilities={
                    'alloydb_dst': ConnectorCapabilities(
                        conn_id='alloydb_dst',
                        engine=EngineKind.ALLOYDB,
                        region=DEFAULT_REGION,
                        relation_kind=RelationKind.FOREIGN_TABLE,
                        read_only=True,
                    ),
                },
            )
        )
        assert plan.is_allowed is False
        assert plan.destination is not None
        assert plan.destination.placement is PlacementKind.REJECTED

    def test_no_sqlglot_exception_leakage_and_secret_redaction_in_fdw(self) -> None:
        pg_tbl = _pg_table()
        secret_opt = 'postgresql://svc:leak_secret_token@db/prod'  # noqa: S105
        plan = plan_alloydb_fdw_source(
            binding_name='customers',
            source_table=pg_tbl,
            source_caps=_pg_caps(),
            target_caps=_alloydb_caps(),
            mapping=_pg_fdw_mapping(),
            foreign_table=_pg_foreign_table(
                options={'dsn': secret_opt, 'table_name': 'customers'}
            ),
            optimization_plans=(
                _opt_plan(
                    binding_name='customers',
                    table_name='crm.customers',
                    dialect='postgres',
                    projected_columns=('customer_id',),
                    pushed_predicates=("note = 'postgresql://u:secret_pw@db/prod'",),
                    available_columns=('customer_id', 'note'),
                ),
            ),
        )
        explained = plan.explain()
        serialized = json.dumps(plan.to_dict())
        assert 'leak_secret_token' not in explained
        assert 'leak_secret_token' not in serialized
        assert 'secret_pw' not in explained
        assert 'secret_pw' not in serialized

        with pytest.raises((SQLAnalysisError, SQLParseError, ValueError)) as exc_info:
            rewrite_sql_with_fdw_tables(
                'SELECT FROM WHERE (((',
                {'customers': plan},
                sources={'customers': pg_tbl},
            )
        assert not type(exc_info.value).__module__.startswith('sqlglot')
