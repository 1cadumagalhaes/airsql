"""Unit, example DAG, and Airflow 3.4+ E2E tests for Issue #65 partition alignment."""

from __future__ import annotations

import json
import os
import subprocess
import sys
from datetime import UTC, datetime
from types import SimpleNamespace
from typing import TYPE_CHECKING, Any, cast

import airflow.sdk as airflow_sdk
import pytest
from airflow.exceptions import AirflowTimetableInvalid
from airflow.sdk import (
    DAG,
    Asset,
    AssetAll,
    CronPartitionTimetable,
    DayWindow,
    IdentityMapper,
    MinimumCount,
    PartitionedAssetTimetable,
    RollupMapper,
    StartOfDayMapper,
    WaitForAll,
)
from airflow.serialization.serialized_objects import DagSerialization

from airsql.decorators import sql
from airsql.partitions import (
    COMPACT_HOURLY_PARTITION_KEY_FORMAT,
    DAILY_PARTITION_KEY_FORMAT,
    HOURLY_PARTITION_KEY_FORMAT,
    MAX_PARTITION_KEY_LENGTH,
    UnsupportedAirflowPartitioningError,
    align_daily_assets,
    align_hourly_to_daily_rollup,
    align_partitioned_assets,
    as_partitioned_asset,
    daily_partition_mapper,
    daily_partition_schedule,
    extract_partition_key,
    hourly_partition_schedule,
    hourly_to_daily_rollup_mapper,
    identity_partition_mapper,
    require_partition_alignment,
    supports_partition_alignment,
)
from airsql.table import Table

if TYPE_CHECKING:
    from pathlib import Path


# ---------------------------------------------------------------------------
# Part 1 — Unit tests for airsql.partitions
# ---------------------------------------------------------------------------


class TestAsPartitionedAsset:
    """Tests for ``as_partitioned_asset`` normalization and type validation."""

    def test_accepts_asset_and_postgres_and_bigquery_tables(self) -> None:
        raw_asset = Asset(uri='airsql://database/pg_main/analytics.raw')
        pg_table = Table(
            conn_id='pg_main',
            table_name='analytics.orders',
            db_type='postgres',
        )
        bq_table = Table(
            conn_id='bq_main',
            table_name='analytics.events',
            project='my-proj',
            db_type='bigquery',
        )

        assert as_partitioned_asset(raw_asset) is raw_asset

        pg_asset = as_partitioned_asset(pg_table)
        assert isinstance(pg_asset, Asset)
        assert pg_asset.uri == 'airsql://database/pg_main/analytics.orders'

        bq_asset = as_partitioned_asset(bq_table)
        assert isinstance(bq_asset, Asset)
        assert bq_asset.uri == 'airsql://database/bq_main/my-proj.analytics.events'

    @pytest.mark.parametrize('bad_source', ['analytics.orders', 42, None])
    def test_rejects_invalid_types(self, bad_source: object) -> None:
        with pytest.raises(TypeError, match='Expected Asset or Table'):
            as_partitioned_asset(cast('Any', bad_source))


class TestPartitionMappers:
    """Tests for identity, daily, and hourly-to-daily rollup mappers."""

    def test_identity_partition_mapper(self) -> None:
        default_mapper = identity_partition_mapper()
        bounded_mapper = identity_partition_mapper(max_downstream_keys=10)

        assert isinstance(default_mapper, IdentityMapper)
        assert default_mapper.max_downstream_keys is None
        assert isinstance(bounded_mapper, IdentityMapper)
        assert bounded_mapper.max_downstream_keys == 10

    def test_daily_partition_mapper_defaults_and_custom_values(self) -> None:
        mapper = daily_partition_mapper(
            input_format=HOURLY_PARTITION_KEY_FORMAT,
            output_format='%Y/%m/%d',
            timezone='America/Sao_Paulo',
            max_downstream_keys=5,
        )

        assert isinstance(mapper, StartOfDayMapper)
        assert mapper.input_format == HOURLY_PARTITION_KEY_FORMAT
        assert mapper.output_format == '%Y/%m/%d'
        assert str(mapper._timezone) == 'America/Sao_Paulo'
        assert mapper.max_downstream_keys == 5

    @pytest.mark.parametrize(
        ('kwargs', 'expected_field'),
        [
            ({'input_format': ''}, 'input_format'),
            ({'input_format': '   '}, 'input_format'),
            ({'output_format': ''}, 'output_format'),
            ({'output_format': '\t '}, 'output_format'),
            ({'timezone': ''}, 'timezone'),
            ({'timezone': '   '}, 'timezone'),
        ],
    )
    def test_daily_partition_mapper_rejects_blank_inputs(
        self,
        kwargs: dict[str, Any],
        expected_field: str,
    ) -> None:
        with pytest.raises(ValueError, match=expected_field):
            daily_partition_mapper(**kwargs)

    def test_hourly_to_daily_rollup_mapper_wait_policies(self) -> None:
        default_mapper = hourly_to_daily_rollup_mapper()
        assert isinstance(default_mapper, RollupMapper)
        assert isinstance(default_mapper.window, DayWindow)
        assert isinstance(default_mapper.wait_policy, WaitForAll)
        assert isinstance(default_mapper.upstream_mapper, StartOfDayMapper)
        assert (
            default_mapper.upstream_mapper.input_format == HOURLY_PARTITION_KEY_FORMAT
        )
        assert (
            default_mapper.upstream_mapper.output_format == DAILY_PARTITION_KEY_FORMAT
        )

        min_mapper = hourly_to_daily_rollup_mapper(
            input_format=COMPACT_HOURLY_PARTITION_KEY_FORMAT,
            min_hours=20,
            max_downstream_keys=3,
        )
        assert min_mapper.wait_policy == MinimumCount(20)
        assert min_mapper.max_downstream_keys == 3
        assert (
            min_mapper.upstream_mapper.input_format
            == COMPACT_HOURLY_PARTITION_KEY_FORMAT
        )

        missing_mapper = hourly_to_daily_rollup_mapper(max_missing_hours=2)
        assert missing_mapper.wait_policy == MinimumCount(-2)

        explicit_mapper = hourly_to_daily_rollup_mapper(wait_policy=MinimumCount(12))
        assert explicit_mapper.wait_policy == MinimumCount(12)

    @pytest.mark.parametrize(
        'kwargs',
        [
            {'wait_policy': WaitForAll(), 'min_hours': 20},
            {'wait_policy': WaitForAll(), 'max_missing_hours': 2},
            {'min_hours': 20, 'max_missing_hours': 2},
            {'wait_policy': WaitForAll(), 'min_hours': 20, 'max_missing_hours': 2},
        ],
    )
    def test_hourly_to_daily_rollup_mapper_rejects_multiple_policies(
        self,
        kwargs: dict[str, Any],
    ) -> None:
        with pytest.raises(ValueError, match='Specify at most one'):
            hourly_to_daily_rollup_mapper(**kwargs)

    @pytest.mark.parametrize(
        'kwargs',
        [
            {'min_hours': True},
            {'min_hours': False},
            {'min_hours': 0},
            {'min_hours': 25},
            {'max_missing_hours': True},
            {'max_missing_hours': False},
            {'max_missing_hours': 0},
            {'max_missing_hours': 24},
        ],
    )
    def test_hourly_to_daily_rollup_mapper_rejects_invalid_thresholds(
        self,
        kwargs: dict[str, Any],
    ) -> None:
        with pytest.raises(ValueError, match=r'min_hours|max_missing_hours'):
            hourly_to_daily_rollup_mapper(**kwargs)

    @pytest.mark.parametrize(
        ('kwargs', 'expected_field'),
        [
            ({'input_format': ''}, 'input_format'),
            ({'output_format': '  '}, 'output_format'),
            ({'timezone': ''}, 'timezone'),
        ],
    )
    def test_hourly_to_daily_rollup_mapper_rejects_blank_strings(
        self,
        kwargs: dict[str, Any],
        expected_field: str,
    ) -> None:
        with pytest.raises(ValueError, match=expected_field):
            hourly_to_daily_rollup_mapper(**kwargs)


class TestTimetableBuilders:
    """Tests for alignment and schedule timetable builder functions."""

    def test_align_partitioned_assets_single_and_multi_source(self) -> None:
        orders = Table(conn_id='pg', table_name='analytics.orders')
        payments = Table(conn_id='pg', table_name='analytics.payments')

        single_tt = align_partitioned_assets([orders])
        assert isinstance(single_tt, PartitionedAssetTimetable)
        assert single_tt.asset_condition == orders.as_asset()
        assert single_tt.batch_asset_events is True
        assert isinstance(single_tt.default_partition_mapper, IdentityMapper)

        daily_mapper = daily_partition_mapper()
        multi_tt = align_partitioned_assets(
            [orders, payments],
            mappers={orders.as_asset(): daily_mapper},
        )
        assert isinstance(multi_tt, PartitionedAssetTimetable)
        assert isinstance(multi_tt.asset_condition, AssetAll)
        assert multi_tt.batch_asset_events is True
        assert multi_tt.partition_mapper_config == {orders.as_asset(): daily_mapper}

    def test_align_partitioned_assets_validation_errors(self) -> None:
        orders = Table(conn_id='pg', table_name='analytics.orders')
        payments = Table(conn_id='pg', table_name='analytics.payments')
        other = Asset(uri='airsql://database/pg/analytics.other')

        with pytest.raises(ValueError, match='sources must not be empty'):
            align_partitioned_assets([])

        with pytest.raises(ValueError, match='Duplicate asset URI'):
            align_partitioned_assets([orders, orders.as_asset()])

        with pytest.raises(ValueError, match='not present in sources'):
            align_partitioned_assets(
                [orders], mappers={other: identity_partition_mapper()}
            )

        with pytest.raises(AirflowTimetableInvalid, match='batch_asset_events=True'):
            align_partitioned_assets([orders, payments], batch_asset_events=False)

        with pytest.raises(AirflowTimetableInvalid, match='batch_asset_events=True'):
            align_partitioned_assets(
                [orders],
                mappers={orders.as_asset(): hourly_to_daily_rollup_mapper()},
                batch_asset_events=False,
            )

    def test_align_daily_assets_variants(self) -> None:
        orders = Table(conn_id='pg', table_name='analytics.orders')
        payments = Table(conn_id='pg', table_name='analytics.payments')

        uniform_tt = align_daily_assets(
            [orders, payments],
            input_format=HOURLY_PARTITION_KEY_FORMAT,
            timezone='America/Sao_Paulo',
        )
        assert isinstance(uniform_tt, PartitionedAssetTimetable)
        assert uniform_tt.batch_asset_events is True
        for asset in (orders.as_asset(), payments.as_asset()):
            mapper = uniform_tt.partition_mapper_config[asset]
            assert isinstance(mapper, StartOfDayMapper)
            assert mapper.input_format == HOURLY_PARTITION_KEY_FORMAT
            assert str(mapper._timezone) == 'America/Sao_Paulo'

        per_source_tt = align_daily_assets(
            [orders, payments],
            input_format={
                orders.as_asset(): DAILY_PARTITION_KEY_FORMAT,
                payments.as_asset(): HOURLY_PARTITION_KEY_FORMAT,
            },
            timezone='UTC',
        )
        assert (
            per_source_tt.partition_mapper_config[orders.as_asset()].input_format
            == DAILY_PARTITION_KEY_FORMAT
        )
        assert (
            per_source_tt.partition_mapper_config[payments.as_asset()].input_format
            == HOURLY_PARTITION_KEY_FORMAT
        )

        identity_tt = align_daily_assets([orders, payments], identity=True)
        assert isinstance(identity_tt.default_partition_mapper, IdentityMapper)
        assert identity_tt.partition_mapper_config == {}

        with pytest.raises(ValueError, match='cannot be combined with identity=True'):
            align_daily_assets(
                [orders, payments],
                input_format={orders.as_asset(): DAILY_PARTITION_KEY_FORMAT},
                identity=True,
            )

    def test_align_hourly_to_daily_rollup_variants_and_errors(self) -> None:
        hourly = Table(conn_id='bq', table_name='analytics.hourly_events', project='p')
        daily = Table(conn_id='pg', table_name='analytics.daily_orders')

        hourly_only = align_hourly_to_daily_rollup(
            hourly_sources=[hourly],
            min_hours=20,
            timezone='America/Sao_Paulo',
        )
        assert isinstance(hourly_only, PartitionedAssetTimetable)
        assert hourly_only.asset_condition == hourly.as_asset()
        rollup_mapper = hourly_only.partition_mapper_config[hourly.as_asset()]
        assert isinstance(rollup_mapper, RollupMapper)
        assert rollup_mapper.wait_policy == MinimumCount(20)
        assert str(rollup_mapper.upstream_mapper._timezone) == 'America/Sao_Paulo'

        combined = align_hourly_to_daily_rollup(
            hourly_sources=[hourly],
            daily_sources=[daily],
            max_missing_hours=2,
        )
        assert isinstance(combined.asset_condition, AssetAll)
        assert combined.partition_mapper_config[
            hourly.as_asset()
        ].wait_policy == MinimumCount(-2)
        assert isinstance(
            combined.partition_mapper_config[daily.as_asset()],
            StartOfDayMapper,
        )

        explicit = align_hourly_to_daily_rollup(
            hourly_sources=[hourly],
            wait_policy=MinimumCount(18),
        )
        assert explicit.partition_mapper_config[
            hourly.as_asset()
        ].wait_policy == MinimumCount(18)

        with pytest.raises(ValueError, match='hourly_sources must not be empty'):
            align_hourly_to_daily_rollup(hourly_sources=[])

        with pytest.raises(ValueError, match='cannot appear in both'):
            align_hourly_to_daily_rollup(
                hourly_sources=[hourly],
                daily_sources=[hourly.as_asset()],
            )

    def test_partition_schedules(self) -> None:
        daily_sched = daily_partition_schedule(
            '15 1 * * *',
            timezone='America/Sao_Paulo',
            key_format='%Y/%m/%d',
            run_offset=-1,
            run_immediately=True,
        )
        assert isinstance(daily_sched, CronPartitionTimetable)
        assert daily_sched.expression == '15 1 * * *'
        assert daily_sched.timezone == 'America/Sao_Paulo'
        assert daily_sched.key_format == '%Y/%m/%d'
        assert daily_sched.run_offset == -1
        assert daily_sched.run_immediately is True

        hourly_sched = hourly_partition_schedule(
            '30 * * * *',
            key_format=COMPACT_HOURLY_PARTITION_KEY_FORMAT,
            run_offset=1,
            run_immediately=False,
        )
        assert isinstance(hourly_sched, CronPartitionTimetable)
        assert hourly_sched.expression == '30 * * * *'
        assert hourly_sched.key_format == COMPACT_HOURLY_PARTITION_KEY_FORMAT
        assert hourly_sched.run_offset == 1
        assert hourly_sched.run_immediately is False


class TestExtractPartitionKey:
    """Tests for ``extract_partition_key`` context extraction and validation."""

    def test_reads_context_partition_key_and_dag_run_fallback(self) -> None:
        assert extract_partition_key({'partition_key': '2026-01-01'}) == '2026-01-01'
        assert (
            extract_partition_key({
                'partition_key': '2026-01-02',
                'dag_run': SimpleNamespace(partition_key='2026-01-01'),
            })
            == '2026-01-02'
        )
        assert (
            extract_partition_key({
                'dag_run': SimpleNamespace(partition_key='2026-01-03')
            })
            == '2026-01-03'
        )

    def test_missing_key_required_vs_optional(self) -> None:
        assert extract_partition_key({}) is None
        assert (
            extract_partition_key({'dag_run': SimpleNamespace(partition_key=None)})
            is None
        )

        with pytest.raises(ValueError, match='Missing partition_key'):
            extract_partition_key({}, required=True)

    @pytest.mark.parametrize(
        'bad_key',
        ['', '   ', '2026-01-01\n', 'bad\x00key', 'x' * (MAX_PARTITION_KEY_LENGTH + 1)],
    )
    def test_rejects_invalid_or_control_char_keys(self, bad_key: str) -> None:
        with pytest.raises(ValueError, match='Asset partition key'):
            extract_partition_key({'partition_key': bad_key})

    def test_rejects_non_string_partition_key(self) -> None:
        with pytest.raises(TypeError, match='must be a str'):
            extract_partition_key({'partition_key': 20260101})


class TestSerializationAndCapabilities:
    """Tests for DAG serialization round-trips and fail-closed SDK capability checks."""

    def test_dag_serialization_round_trip_for_daily_and_rollup(self) -> None:
        orders = Table(conn_id='pg', table_name='analytics.orders')
        payments = Table(conn_id='pg', table_name='analytics.payments')
        hourly = Table(conn_id='bq', table_name='analytics.hourly_events', project='p')

        with DAG(
            dag_id='test_rt_daily',
            start_date=datetime(2026, 1, 1, tzinfo=UTC),
            schedule=align_daily_assets([orders, payments]),
        ) as daily_dag:
            pass

        with DAG(
            dag_id='test_rt_rollup',
            start_date=datetime(2026, 1, 1, tzinfo=UTC),
            schedule=align_hourly_to_daily_rollup(
                hourly_sources=[hourly],
                daily_sources=[orders],
            ),
        ) as rollup_dag:
            pass

        rt_daily = DagSerialization.from_dict(DagSerialization.to_dict(daily_dag))
        assert rt_daily.timetable.partitioned is True
        assert rt_daily.timetable.batch_asset_events is True

        rt_rollup = DagSerialization.from_dict(DagSerialization.to_dict(rollup_dag))
        assert rt_rollup.timetable.partitioned is True
        assert rt_rollup.timetable.batch_asset_events is True

        mapper_config: dict[Any, Any] = cast(
            'Any',
            rt_rollup.timetable,
        ).partition_mapper_config
        hourly_mapper = next(
            mapper
            for asset, mapper in mapper_config.items()
            if asset.uri == hourly.as_asset().uri
        )
        assert (
            isinstance(hourly_mapper, RollupMapper)
            or type(hourly_mapper).__name__ == 'RollupMapper'
        )
        assert len(hourly_mapper.to_upstream('2026-01-01')) == 24

    def test_missing_sdk_symbol_fails_closed(
        self,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        monkeypatch.setattr(airflow_sdk, 'RollupMapper', None)

        assert supports_partition_alignment() is False

        with pytest.raises(
            UnsupportedAirflowPartitioningError,
            match=r'Apache Airflow >= 3\.4\.0.*airflow\.sdk\.RollupMapper',
        ):
            require_partition_alignment()

        orders = Table(conn_id='pg', table_name='analytics.orders')
        with pytest.raises(
            UnsupportedAirflowPartitioningError,
            match=r'Apache Airflow >= 3\.4\.0.*airflow\.sdk\.RollupMapper',
        ):
            align_daily_assets([orders])


# ---------------------------------------------------------------------------
# Part 2 — Example DAG validation (examples/partition_alignment_dag.py)
# ---------------------------------------------------------------------------


class TestExamplePartitionAlignmentDag:
    """Offline validation of ``examples/partition_alignment_dag.py``."""

    def test_all_five_dags_exist_and_round_trip(self) -> None:
        import examples.partition_alignment_dag as ex  # noqa: PLC0415

        dag_names = (
            'daily_orders_dag',
            'daily_payments_dag',
            'daily_reconciliation_dag',
            'hourly_events_dag',
            'daily_events_rollup_dag',
        )
        for name in dag_names:
            dag = getattr(ex, name)
            assert isinstance(dag, DAG)
            rt = DagSerialization.from_dict(DagSerialization.to_dict(dag))
            assert rt.dag_id == dag.dag_id
            assert rt.timetable.partitioned is True

    def test_canonical_table_asset_uris(self) -> None:
        import examples.partition_alignment_dag as ex  # noqa: PLC0415

        expected_uris = {
            'DAILY_ORDERS': 'airsql://database/pg_analytics/analytics.daily_orders',
            'DAILY_PAYMENTS': 'airsql://database/pg_analytics/analytics.daily_payments',
            'DAILY_RECONCILIATION': (
                'airsql://database/pg_analytics/analytics.daily_reconciliation'
            ),
            'HOURLY_EVENTS': (
                'airsql://database/bq_analytics/example-analytics.analytics.hourly_events'
            ),
            'DAILY_EVENTS_ROLLUP': (
                'airsql://database/bq_analytics/'
                'example-analytics.analytics.daily_events_rollup'
            ),
        }
        for attr, expected_uri in expected_uris.items():
            table = getattr(ex, attr)
            assert table.as_asset().uri == expected_uri

    def test_consumer_timetables_use_batched_partition_alignment(self) -> None:
        import examples.partition_alignment_dag as ex  # noqa: PLC0415

        for consumer in (ex.daily_reconciliation_dag, ex.daily_events_rollup_dag):
            assert isinstance(consumer.timetable, PartitionedAssetTimetable)
            assert consumer.timetable.batch_asset_events is True

    def test_sql_public_decorator_inventory_is_strictly_17_methods(self) -> None:
        methods = {
            name
            for name in dir(sql)
            if not name.startswith('_') and callable(getattr(sql, name))
        }
        assert len(methods) == 17
        assert methods == {
            'append',
            'check',
            'dataframe',
            'ddl',
            'delete_insert',
            'export',
            'extract_and_load',
            'extract_and_merge',
            'load',
            'load_dataframe',
            'merge',
            'merge_dataframe',
            'query',
            'records',
            'replace',
            'scalar',
            'truncate',
        }


# ---------------------------------------------------------------------------
# Part 3 — Real Airflow 3.4+ isolated subprocess E2E tests
# ---------------------------------------------------------------------------


_E2E_DAG_TEMPLATE = """
from datetime import UTC, datetime
from airflow.sdk import DAG
import airsql.operators as ops_mod
from airsql.decorators import sql
from airsql.modes import OperationSummary
from airsql.partitions import (
    align_daily_assets,
    align_hourly_to_daily_rollup,
    extract_partition_key,
)
from airsql.table import Table


class _StubE2EBackend:
    dialect = 'postgres'

    def execute_sql_to_table(self, sql_text, dst, mode, **kw):
        return OperationSummary(
            operation_type=mode.value if hasattr(mode, 'value') else str(mode),
            rows_loaded=5,
            duration_seconds=0.05,
            bytes_processed=128,
        )


ops_mod.resolve_backend = lambda *a, **kw: _StubE2EBackend()

ORDERS = Table(conn_id='pg_e2e', table_name='analytics.daily_orders')
PAYMENTS = Table(conn_id='pg_e2e', table_name='analytics.daily_payments')
RECON = Table(conn_id='pg_e2e', table_name='analytics.daily_reconciliation')
HOURLY_EVENTS = Table(
    conn_id='bq_e2e',
    table_name='analytics.hourly_events',
    project='e2e-proj',
    db_type='bigquery',
)
DAILY_ROLLUP = Table(
    conn_id='bq_e2e',
    table_name='analytics.daily_events_rollup',
    project='e2e-proj',
    db_type='bigquery',
)
HOURLY_TOL = Table(
    conn_id='bq_e2e',
    table_name='analytics.hourly_tol',
    project='e2e-proj',
    db_type='bigquery',
)
DAILY_TOL_ROLLUP = Table(
    conn_id='bq_e2e',
    table_name='analytics.daily_tol_rollup',
    project='e2e-proj',
    db_type='bigquery',
)


def _producer_pk(ctx):
    pk = extract_partition_key(ctx)
    if pk is not None:
        return pk
    return (getattr(ctx.get('dag_run'), 'conf', None) or {}).get('partition_key')


START = datetime(2026, 1, 1, tzinfo=UTC)

with DAG(dag_id='prod_orders', start_date=START, schedule=None, is_paused_upon_creation=False):
    @sql.append(ORDERS, source_conn='pg_e2e', asset_partition_key=_producer_pk)
    def t_orders():
        return 'SELECT 1'
    t_orders()

with DAG(dag_id='prod_payments', start_date=START, schedule=None, is_paused_upon_creation=False):
    @sql.append(PAYMENTS, source_conn='pg_e2e', asset_partition_key=_producer_pk)
    def t_payments():
        return 'SELECT 1'
    t_payments()

with DAG(dag_id='prod_hourly', start_date=START, schedule=None, is_paused_upon_creation=False):
    @sql.append(HOURLY_EVENTS, source_conn='bq_e2e', asset_partition_key=_producer_pk)
    def t_hourly():
        return 'SELECT 1'
    t_hourly()

with DAG(dag_id='prod_hourly_tol', start_date=START, schedule=None, is_paused_upon_creation=False):
    @sql.append(HOURLY_TOL, source_conn='bq_e2e', asset_partition_key=_producer_pk)
    def t_hourly_tol():
        return 'SELECT 1'
    t_hourly_tol()

with DAG(
    dag_id='cons_recon',
    start_date=START,
    schedule=align_daily_assets([ORDERS, PAYMENTS]),
    is_paused_upon_creation=False,
):
    @sql.replace(
        RECON,
        source_table=[ORDERS, PAYMENTS],
        source_conn='pg_e2e',
        asset_partition_key=extract_partition_key,
    )
    def t_recon():
        return 'SELECT 1'
    t_recon()

with DAG(
    dag_id='cons_rollup',
    start_date=START,
    schedule=align_hourly_to_daily_rollup(
        hourly_sources=[HOURLY_EVENTS],
        daily_sources=[ORDERS],
    ),
    is_paused_upon_creation=False,
):
    @sql.replace(
        DAILY_ROLLUP,
        source_table=[HOURLY_EVENTS, ORDERS],
        source_conn='bq_e2e',
        asset_partition_key=extract_partition_key,
    )
    def t_rollup():
        return 'SELECT 1'
    t_rollup()

with DAG(
    dag_id='cons_rollup_tol',
    start_date=START,
    schedule=align_hourly_to_daily_rollup(
        hourly_sources=[HOURLY_TOL],
        max_missing_hours=1,
    ),
    is_paused_upon_creation=False,
):
    @sql.replace(
        DAILY_TOL_ROLLUP,
        source_table=[HOURLY_TOL],
        source_conn='bq_e2e',
        asset_partition_key=extract_partition_key,
    )
    def t_rollup_tol():
        return 'SELECT 1'
    t_rollup_tol()
"""


_E2E_RUNNER_SCRIPT = """
import json
import sys
from pathlib import Path

dags_dir = Path(sys.argv[1])

from airflow.utils.db import initdb
initdb()
from airflow.dag_processing.bundles.manager import DagBundlesManager
DagBundlesManager().sync_bundles_to_db()
from airflow.dag_processing.dagbag import DagBag, sync_bag_to_db
from airflow.jobs.job import Job
from airflow.jobs.scheduler_job_runner import SchedulerJobRunner
from airflow.models.asset import AssetEvent, AssetModel, AssetPartitionDagRun
from airflow.models.dagrun import DagRun
from airflow.sdk import timezone
from airflow.sdk.definitions.dag import _run_task
from airflow.serialization.serialized_objects import DagSerialization
from airflow.utils.session import create_session
from airflow.utils.state import DagRunState, TaskInstanceState

bag = DagBag(dag_folder=str(dags_dir))
assert not bag.import_errors, bag.import_errors
with create_session() as sess:
    sync_bag_to_db(bag, bundle_name='dags-folder', bundle_version=None, session=sess)
    sess.commit()

RECON_URI = 'airsql://database/pg_e2e/analytics.daily_reconciliation'
ROLLUP_URI = 'airsql://database/bq_e2e/e2e-proj.analytics.daily_events_rollup'
TOL_URI = 'airsql://database/bq_e2e/e2e-proj.analytics.daily_tol_rollup'
HOURLY_URI = 'airsql://database/bq_e2e/e2e-proj.analytics.hourly_events'


def _emit(dag_id: str, partition_key: str) -> None:
    dr = bag.dags[dag_id].test(run_conf={'partition_key': partition_key})
    assert str(dr.state) == 'success', f'{dag_id}({partition_key}) failed: {dr.state}'


def _execute_scheduled_run(dr_id: int) -> str:
    with create_session() as sess:
        dr = sess.get(DagRun, dr_id)
        assert dr is not None
        dag = bag.dags[dr.dag_id]
        dr.dag = DagSerialization.deserialize_dag(DagSerialization.serialize_dag(dag))
        dr.set_state(DagRunState.RUNNING)
        sess.commit()
        while dr.state == DagRunState.RUNNING:
            sess.expire_all()
            schedulable, _ = dr.update_state(session=sess)
            for ti in schedulable:
                if ti.try_number == 0:
                    ti.try_number = 1
                ti.state = TaskInstanceState.SCHEDULED
                ti.scheduled_dttm = timezone.utcnow()
            sess.commit()
            scheduled = [
                ti
                for ti in dr.get_task_instances(session=sess)
                if ti.state == TaskInstanceState.SCHEDULED
            ]
            for ti in scheduled:
                _run_task(ti=ti, task=dag.task_dict[ti.task_id], run_triggerer=True)
        return str(dr.state)


def _tick_and_run_new_consumers() -> list[dict]:
    runner = SchedulerJobRunner(job=Job())
    with create_session() as sess:
        before_ids = {row[0] for row in sess.query(DagRun.id).all()}
        runner._create_dagruns_for_partitioned_asset_dags(session=sess)
        sess.commit()
        new_runs = [
            (dr.id, dr.dag_id, dr.partition_key)
            for dr in sess.query(DagRun).order_by(DagRun.id).all()
            if dr.id not in before_ids
        ]
    executed = []
    for dr_id, dag_id, pk in new_runs:
        state = _execute_scheduled_run(dr_id)
        executed.append({'dag_id': dag_id, 'partition_key': pk, 'state': state})
    return executed


def _snapshot() -> dict:
    with create_session() as sess:
        ev_rows = (
            sess.query(AssetEvent, AssetModel.uri)
            .join(AssetModel, AssetEvent.asset_id == AssetModel.id)
            .order_by(AssetEvent.id)
            .all()
        )
        apdr_rows = sess.query(AssetPartitionDagRun).order_by(AssetPartitionDagRun.id).all()
        dr_rows = sess.query(DagRun).order_by(DagRun.id).all()
        return {
            'events': [
                {'uri': uri, 'partition_key': ev.partition_key, 'extra': ev.extra}
                for ev, uri in ev_rows
            ],
            'apdrs': [
                {
                    'target_dag_id': a.target_dag_id,
                    'partition_key': a.partition_key,
                    'created_dag_run_id': a.created_dag_run_id,
                }
                for a in apdr_rows
            ],
            'dag_runs': [
                {'dag_id': d.dag_id, 'partition_key': d.partition_key, 'state': str(d.state)}
                for d in dr_rows
            ],
        }


results = {}

# Scenario 1a: mismatched daily windows (orders 2026-01-02, payments 2026-01-01)
_emit('prod_orders', '2026-01-02')
_emit('prod_payments', '2026-01-01')
results['s1_mismatched_exec'] = _tick_and_run_new_consumers()
results['s1_mismatched_snap'] = _snapshot()

# Scenario 1b: late / out-of-order orders 2026-01-01 completes ONLY 2026-01-01
_emit('prod_orders', '2026-01-01')
results['s1_late_complete_exec'] = _tick_and_run_new_consumers()
results['s1_late_complete_snap'] = _snapshot()

# Scenario 2a: duplicate orders 2026-01-02 while payments 2026-01-02 still missing
_emit('prod_orders', '2026-01-02')
results['s2_dup_daily_exec'] = _tick_and_run_new_consumers()
results['s2_dup_daily_snap'] = _snapshot()

# Scenario 2b: duplicate hour 00 + out-of-order hours 22..01 (24 events, 23 distinct hours)
_emit('prod_orders', '2026-01-03')
_emit('prod_hourly', '2026-01-03T00:00:00')
_emit('prod_hourly', '2026-01-03T00:00:00')
for hour in range(22, 0, -1):
    _emit('prod_hourly', f'2026-01-03T{hour:02d}:00:00')
results['s2_dup_rollup_exec'] = _tick_and_run_new_consumers()
results['s2_dup_rollup_snap'] = _snapshot()

# Scenario 3: final missing hour 23 completes 2026-01-03 rollup
_emit('prod_hourly', '2026-01-03T23:00:00')
results['s3_rollup_complete_exec'] = _tick_and_run_new_consumers()
results['s3_rollup_complete_snap'] = _snapshot()

# Scenario 4: single-partition backfill (2026-01-10 complete, 2026-01-11 incomplete)
_emit('prod_orders', '2026-01-10')
_emit('prod_payments', '2026-01-10')
_emit('prod_orders', '2026-01-11')
results['s4_backfill_exec'] = _tick_and_run_new_consumers()
results['s4_backfill_snap'] = _snapshot()

# Scenario 5: MinimumCount tolerance (max_missing_hours=1 -> fires on 23rd hour)
for hour in range(22):
    _emit('prod_hourly_tol', f'2026-01-04T{hour:02d}:00:00')
results['s5_22_hours_exec'] = _tick_and_run_new_consumers()
results['s5_22_hours_snap'] = _snapshot()

_emit('prod_hourly_tol', '2026-01-04T22:00:00')
results['s5_23_hours_exec'] = _tick_and_run_new_consumers()
results['s5_23_hours_snap'] = _snapshot()

print('__E2E_JSON__:' + json.dumps(results))
"""

_RECON_URI = 'airsql://database/pg_e2e/analytics.daily_reconciliation'
_ROLLUP_URI = 'airsql://database/bq_e2e/e2e-proj.analytics.daily_events_rollup'
_TOL_URI = 'airsql://database/bq_e2e/e2e-proj.analytics.daily_tol_rollup'
_HOURLY_URI = 'airsql://database/bq_e2e/e2e-proj.analytics.hourly_events'


def _events_for(snap: dict[str, Any], uri: str) -> list[str | None]:
    return [ev['partition_key'] for ev in snap['events'] if ev['uri'] == uri]


def _runs_for(snap: dict[str, Any], dag_id: str) -> list[dict[str, Any]]:
    return [dr for dr in snap['dag_runs'] if dr['dag_id'] == dag_id]


def _assert_e2e_scenarios(data: dict[str, Any]) -> None:
    # Scenario 1: Out-of-order & mismatched daily windows
    assert data['s1_mismatched_exec'] == []
    assert _runs_for(data['s1_mismatched_snap'], 'cons_recon') == []
    assert _events_for(data['s1_mismatched_snap'], _RECON_URI) == []

    assert data['s1_late_complete_exec'] == [
        {'dag_id': 'cons_recon', 'partition_key': '2026-01-01', 'state': 'success'}
    ]
    assert _events_for(data['s1_late_complete_snap'], _RECON_URI) == ['2026-01-01']
    apdr_0102 = [
        a
        for a in data['s1_late_complete_snap']['apdrs']
        if a['target_dag_id'] == 'cons_recon' and a['partition_key'] == '2026-01-02'
    ]
    assert len(apdr_0102) == 1
    assert apdr_0102[0]['created_dag_run_id'] is None

    # Scenario 2: Duplicate events never trigger incomplete daily or rollup windows
    assert data['s2_dup_daily_exec'] == []
    assert _events_for(data['s2_dup_daily_snap'], _RECON_URI) == ['2026-01-01']

    assert data['s2_dup_rollup_exec'] == []
    assert len(_events_for(data['s2_dup_rollup_snap'], _HOURLY_URI)) == 24
    assert _runs_for(data['s2_dup_rollup_snap'], 'cons_rollup') == []
    assert _events_for(data['s2_dup_rollup_snap'], _ROLLUP_URI) == []

    # Scenario 3: Final missing hour completes out-of-order hourly-to-daily rollup
    assert data['s3_rollup_complete_exec'] == [
        {'dag_id': 'cons_rollup', 'partition_key': '2026-01-03', 'state': 'success'}
    ]
    assert _events_for(data['s3_rollup_complete_snap'], _ROLLUP_URI) == ['2026-01-03']

    # Scenario 4: Single-partition backfill (2026-01-10 fires, 2026-01-11 stays pending)
    assert data['s4_backfill_exec'] == [
        {'dag_id': 'cons_recon', 'partition_key': '2026-01-10', 'state': 'success'}
    ]
    assert _events_for(data['s4_backfill_snap'], _RECON_URI) == [
        '2026-01-01',
        '2026-01-10',
    ]
    assert [
        dr['partition_key'] for dr in _runs_for(data['s4_backfill_snap'], 'cons_recon')
    ] == ['2026-01-01', '2026-01-10']

    # Scenario 5: MinimumCount tolerance (max_missing_hours=1 -> fires at 23rd hour)
    assert data['s5_22_hours_exec'] == []
    assert _runs_for(data['s5_22_hours_snap'], 'cons_rollup_tol') == []
    assert _events_for(data['s5_22_hours_snap'], _TOL_URI) == []

    assert data['s5_23_hours_exec'] == [
        {
            'dag_id': 'cons_rollup_tol',
            'partition_key': '2026-01-04',
            'state': 'success',
        }
    ]
    assert _events_for(data['s5_23_hours_snap'], _TOL_URI) == ['2026-01-04']


class TestPartitionAlignmentAirflow3E2E:
    """Real Airflow 3.4+ partition alignment E2E suite in an isolated subprocess."""

    def test_all_five_partition_alignment_e2e_scenarios(self, tmp_path: Path) -> None:
        dags_dir = tmp_path / 'dags'
        dags_dir.mkdir()
        (dags_dir / 'alignment_e2e_dags.py').write_text(
            _E2E_DAG_TEMPLATE,
            encoding='utf-8',
        )
        runner_file = tmp_path / 'run_alignment_e2e.py'
        runner_file.write_text(_E2E_RUNNER_SCRIPT, encoding='utf-8')

        env = os.environ.copy()
        env.update({
            'AIRFLOW_HOME': str(tmp_path),
            'AIRFLOW__CORE__DAGS_FOLDER': str(dags_dir),
            'AIRFLOW__DATABASE__SQL_ALCHEMY_CONN': f'sqlite:///{tmp_path}/airflow.db',
            'AIRFLOW__CORE__LOAD_EXAMPLES': 'False',
            'AIRFLOW__CORE__UNIT_TEST_MODE': 'True',
        })
        proc = subprocess.run(  # noqa: S603
            [sys.executable, str(runner_file), str(dags_dir)],
            env=env,
            capture_output=True,
            text=True,
            timeout=120,
            check=False,
        )
        assert proc.returncode == 0, f'Subprocess failed:\n{proc.stderr}\n{proc.stdout}'

        payload_line = next(
            (
                line.removeprefix('__E2E_JSON__:')
                for line in proc.stdout.splitlines()
                if line.startswith('__E2E_JSON__:')
            ),
            None,
        )
        assert payload_line is not None, f'Missing JSON output:\n{proc.stdout}'
        _assert_e2e_scenarios(json.loads(payload_line))
