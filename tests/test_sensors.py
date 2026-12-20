"""Unit tests for AirSQL sensors using real Airflow 3 contracts."""

from __future__ import annotations

from datetime import datetime, timedelta
from typing import TYPE_CHECKING, Any, cast

import pytest
from airflow.providers.common.sql.sensors.sql import SqlSensor
from airflow.providers.google.cloud.hooks import bigquery as bq_hook_mod
from airflow.providers.google.cloud.triggers.bigquery import BigQueryInsertJobTrigger
from airflow.providers.standard.triggers.temporal import TimeDeltaTrigger
from airflow.sdk import DAG, timezone
from airflow.sdk.exceptions import (
    AirflowException,
    AirflowSensorTimeout,
    AirflowSkipException,
    TaskDeferred,
)
from google.cloud import bigquery

import airsql.sensors as sensors_pkg
from airsql.sensors import RetryingSqlSensor
from airsql.sensors.bigquery import BigQuerySqlSensor, BigQueryTableExistenceSensor
from airsql.sensors.postgres import PostgresSqlSensor
from airsql.table import Table
from tests.conftest import FakeBigQueryHook, FakeBQClient, FakeBQJob

if TYPE_CHECKING:
    from airflow.sdk import Context


class _FakeTI:
    """Minimal Airflow TaskInstance XCom double for reschedule tests."""

    def __init__(
        self,
        *,
        task_id: str = 'task',
        map_index: int = -1,
        try_number: int = 1,
        xcoms: dict[tuple[str, int, str], Any] | None = None,
    ) -> None:
        self.task_id = task_id
        self.map_index = map_index
        self.try_number = try_number
        self.xcoms: dict[str, Any] = {}
        self._scoped_xcoms: dict[tuple[str, int, str], Any] = (
            xcoms if xcoms is not None else {}
        )
        self.pull_calls: list[dict[str, Any]] = []

    def xcom_pull(
        self,
        task_ids: str | None = None,
        key: str = 'return_value',
        map_indexes: int | None = None,
    ) -> Any:
        self.pull_calls.append({
            'task_ids': task_ids,
            'key': key,
            'map_indexes': map_indexes,
        })
        tid = task_ids or self.task_id
        m_idx = self.map_index if map_indexes is None else map_indexes
        return self._scoped_xcoms.get((tid, m_idx, key))

    def xcom_push(self, key: str, value: Any) -> None:
        self.xcoms[key] = value
        self._scoped_xcoms[(self.task_id, self.map_index, key)] = value


class _MinimalTI:
    """Legacy-signature TI double accepting only key on xcom_pull."""

    def __init__(self) -> None:
        self.xcoms: dict[str, Any] = {}

    def xcom_pull(self, key: str = 'return_value') -> Any:
        return self.xcoms.get(key)

    def xcom_push(self, key: str, value: Any) -> None:
        self.xcoms[key] = value


class _SingularMapIndexTI:
    """TI double expecting singular map_index parameter on xcom_pull."""

    def __init__(self, map_index: int = 3) -> None:
        self.map_index = map_index
        self.xcoms: dict[tuple[str | None, int | None, str], Any] = {}
        self.pull_calls: list[dict[str, Any]] = []

    def xcom_pull(
        self,
        key: str = 'return_value',
        task_ids: str | None = None,
        map_index: int | None = None,
    ) -> Any:
        self.pull_calls.append({
            'key': key,
            'task_ids': task_ids,
            'map_index': map_index,
        })
        return self.xcoms.get((task_ids, map_index, key))

    def xcom_push(self, key: str, value: Any) -> None:
        self.xcoms[(None, self.map_index, key)] = value


def _ti_ctx(ti: Any, key: str = 'ti') -> Context:
    return cast('Context', {key: ti})


def _forbid_deferrable_kwarg(monkeypatch: pytest.MonkeyPatch) -> list[dict[str, Any]]:
    """Simulate common-sql 2.0.1 SqlSensor.__init__, which rejects deferrable."""
    original_init = SqlSensor.__init__
    seen_kwargs: list[dict[str, Any]] = []

    def _legacy_init(self: Any, *args: Any, **kwargs: Any) -> None:
        seen_kwargs.append(dict(kwargs))
        if 'deferrable' in kwargs:
            raise TypeError("unexpected keyword argument 'deferrable'")
        original_init(self, *args, **kwargs)

    monkeypatch.setattr(SqlSensor, '__init__', _legacy_init)
    return seen_kwargs


class _DeferrableBQJob(FakeBQJob):
    """FakeBQJob carrying job_id, project, location, and result() call capture."""

    def __init__(
        self,
        *,
        job_id: str = 'job-123',
        project: str = 'test-project',
        location: str = 'us-central1',
        rows: list[tuple[Any, ...]] | None = None,
    ) -> None:
        super().__init__(rows=rows)
        self.job_id = job_id
        self.project = project
        self.location = location
        self.result_calls: list[tuple[int | None, float | None]] = []

    def result(
        self, timeout: float | None = None, *, max_results: int | None = None
    ) -> Any:
        self.result_calls.append((max_results, timeout))
        return super().result(timeout=timeout)


class _DeferrableBQClient(FakeBQClient):
    """FakeBQClient supporting get_job() lookup for deferrable resume."""

    def __init__(self, project: str = 'test-project') -> None:
        super().__init__(project=project)
        self.jobs: dict[str, _DeferrableBQJob] = {}
        self.get_job_calls: list[tuple[str, str | None, str | None]] = []
        self.query_projects: list[str | None] = []

    def query(
        self,
        sql: str,
        job_config: Any = None,
        location: str | None = None,
        project: str | None = None,
    ) -> _DeferrableBQJob:
        self.query_projects.append(project)
        self.queries.append((sql, job_config, location))
        job = _DeferrableBQJob(
            job_id='bq-async-job-1',
            project=project or self.project,
            location=location or 'us-central1',
            rows=self.default_rows,
        )
        self.jobs[job.job_id] = job
        return job

    def get_job(
        self,
        job_id: str,
        project: str | None = None,
        location: str | None = None,
    ) -> _DeferrableBQJob:
        self.get_job_calls.append((job_id, project, location))
        return self.jobs[job_id]


class TestRetryingSqlSensorConfig:
    """Verify poke_retries does not unintentionally shadow BaseOperator.retries."""

    def test_poke_retries_defaults_and_does_not_shadow_airflow_retries(self) -> None:
        default_sensor = RetryingSqlSensor(
            task_id='default_s', conn_id='c', sql='SELECT 1'
        )
        assert default_sensor.poke_retries == 1
        assert default_sensor.retries == 0

        poke_only = BigQuerySqlSensor(
            task_id='poke_only', conn_id='c', sql='SELECT 1', poke_retries=3
        )
        assert poke_only.poke_retries == 3
        assert poke_only.retries == 0

        both = PostgresSqlSensor(
            task_id='both',
            conn_id='c',
            sql='SELECT 1',
            poke_retries=4,
            retries=2,
        )
        assert both.poke_retries == 4
        assert both.retries == 2

        legacy_retries = BigQuerySqlSensor(
            task_id='legacy', conn_id='c', sql='SELECT 1', retries=2
        )
        assert legacy_retries.poke_retries == 2
        assert legacy_retries.retries == 2


class TestRetryingSqlSensorXComScoping:
    """Verify task-scoped XCom keys, map_index isolation, and non-int fallback."""

    def test_xcom_key_scoped_by_task_id_and_map_index(self) -> None:
        shared_store: dict[tuple[str, int, str], Any] = {}
        ti_a0 = _FakeTI(task_id='sensor_a', map_index=0, xcoms=shared_store)
        ti_a1 = _FakeTI(task_id='sensor_a', map_index=1, xcoms=shared_store)
        ti_b0 = _FakeTI(task_id='sensor_b', map_index=0, xcoms=shared_store)

        s_a = RetryingSqlSensor(
            task_id='sensor_a', conn_id='c', sql='SELECT 1', poke_retries=2
        )
        s_b = RetryingSqlSensor(
            task_id='sensor_b', conn_id='c', sql='SELECT 1', poke_retries=2
        )

        assert s_a._next_poke_count(_ti_ctx(ti_a0)) == 1
        assert s_a._next_poke_count(_ti_ctx(ti_a0)) == 2
        assert s_a._next_poke_count(_ti_ctx(ti_a1)) == 1
        assert s_b._next_poke_count(_ti_ctx(ti_b0)) == 1

        assert ti_a0.pull_calls[-1] == {
            'task_ids': 'sensor_a',
            'key': '_airsql_poke_count:sensor_a:try_1',
            'map_indexes': 0,
        }
        assert ti_a1.pull_calls[-1] == {
            'task_ids': 'sensor_a',
            'key': '_airsql_poke_count:sensor_a:try_1',
            'map_indexes': 1,
        }
        assert ti_b0.pull_calls[-1] == {
            'task_ids': 'sensor_b',
            'key': '_airsql_poke_count:sensor_b:try_1',
            'map_indexes': 0,
        }

    def test_non_int_xcom_values_recover_to_zero(self) -> None:
        sensor = RetryingSqlSensor(
            task_id='s_bad', conn_id='c', sql='SELECT 1', poke_retries=2
        )
        for corrupted in ('bad', ['unexpected'], {'count': 2}, True, -3, None):
            ti = _FakeTI(task_id='s_bad', map_index=-1)
            ti.xcom_push('_airsql_poke_count:s_bad:try_1', corrupted)
            assert sensor._next_poke_count(_ti_ctx(ti)) == 1

    def test_works_with_minimal_and_singular_map_index_ti_doubles(self) -> None:
        sensor = RetryingSqlSensor(
            task_id='s_compat', conn_id='c', sql='SELECT 1', poke_retries=2
        )
        minimal_ti = _MinimalTI()
        assert sensor._next_poke_count(_ti_ctx(minimal_ti)) == 1
        assert sensor._next_poke_count(_ti_ctx(minimal_ti)) == 2
        assert minimal_ti.xcoms['_airsql_poke_count:s_compat:try_1'] == 2

        singular_ti = _SingularMapIndexTI(map_index=4)
        assert sensor._next_poke_count(_ti_ctx(singular_ti)) == 1
        assert singular_ti.pull_calls == [
            {
                'key': '_airsql_poke_count:s_compat:try_1',
                'task_ids': 's_compat',
                'map_index': 4,
            }
        ]

    def test_nested_sensor_advances_poke_count_and_isolates_try_number(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setattr(SqlSensor, 'poke', lambda self, ctx: False)
        shared_store: dict[tuple[str, int, str], Any] = {}
        parent_ti = _FakeTI(
            task_id='parent_transfer', map_index=-1, try_number=1, xcoms=shared_store
        )
        sensor = PostgresSqlSensor(
            task_id='child_sensor',
            conn_id='postgres_conn',
            sql='SELECT 1',
            poke_retries=2,
        )

        assert sensor.poke(_ti_ctx(parent_ti)) is False
        assert sensor.poke_count == 1
        assert sensor.poke(_ti_ctx(parent_ti)) is False
        assert sensor.poke_count == 2
        with pytest.raises(AirflowSkipException):
            sensor.poke(_ti_ctx(parent_ti))
        assert sensor.poke_count == 3
        assert parent_ti.pull_calls[-1] == {
            'task_ids': 'parent_transfer',
            'key': '_airsql_poke_count:child_sensor:try_1',
            'map_indexes': -1,
        }

        # Next Airflow task retry resets poke counter cleanly via try_number scope
        retry_ti = _FakeTI(
            task_id='parent_transfer', map_index=-1, try_number=2, xcoms=shared_store
        )
        assert sensor.poke(_ti_ctx(retry_ti)) is False
        assert sensor.poke_count == 1


class TestBigQuerySqlSensor:
    """Verify BigQuerySqlSensor poke truthiness, reschedule XComs, and deferrable."""

    def test_poke_returns_false_on_zero_and_true_on_positive(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        client = _DeferrableBQClient()
        hook = FakeBigQueryHook(client=client)
        sensor = BigQuerySqlSensor(
            task_id='bq_check',
            conn_id='bigquery_conn',
            sql='SELECT COUNT(*) FROM ds.tbl',
            retries=1,
            maximum_bytes_billed=5_000_000,
        )
        monkeypatch.setattr(sensor, '_get_hook', lambda: hook)

        client.default_rows = [(0,)]
        assert sensor.poke({}) is False
        assert client.jobs['bq-async-job-1'].result_calls == [(1, 300)]
        _, cfg, _ = client.queries[0]
        assert isinstance(cfg, bigquery.QueryJobConfig)
        assert cfg.maximum_bytes_billed == 5_000_000

        client.default_rows = [(5,)]
        assert sensor.poke({}) is True

    def test_poke_raises_real_airflow_skip_exception_after_retries(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        client = _DeferrableBQClient()
        client.default_rows = [(0,)]
        hook = FakeBigQueryHook(client=client)
        sensor = BigQuerySqlSensor(
            task_id='bq_skip',
            conn_id='bigquery_conn',
            sql='SELECT COUNT(*) FROM ds.tbl',
            poke_retries=2,
        )
        monkeypatch.setattr(sensor, '_get_hook', lambda: hook)

        assert sensor.poke({}) is False
        assert client.queries[0][1] is None
        assert sensor.poke({}) is False
        with pytest.raises(AirflowSkipException):
            sensor.poke({})

    def test_poke_count_persists_across_reschedules_via_xcom(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        ti = _FakeTI(task_id='bq_resched', map_index=2)
        client = _DeferrableBQClient()
        client.default_rows = [(0,)]
        hook = FakeBigQueryHook(client=client)

        s1 = BigQuerySqlSensor(
            task_id='bq_resched',
            conn_id='bigquery_conn',
            sql='SELECT COUNT(*) FROM ds.tbl',
            poke_retries=1,
        )
        monkeypatch.setattr(s1, '_get_hook', lambda: hook)
        assert s1.poke(_ti_ctx(ti)) is False
        assert ti.xcoms['_airsql_poke_count:bq_resched:try_1'] == 1
        assert s1.poke_count == 1

        s2 = BigQuerySqlSensor(
            task_id='bq_resched',
            conn_id='bigquery_conn',
            sql='SELECT COUNT(*) FROM ds.tbl',
            poke_retries=1,
        )
        monkeypatch.setattr(s2, '_get_hook', lambda: hook)
        with pytest.raises(AirflowSkipException):
            s2.poke(_ti_ctx(ti, 'task_instance'))
        assert ti.xcoms['_airsql_poke_count:bq_resched:try_1'] == 2
        assert s2.poke_count == 2

    def test_deferrable_execute_defers_with_bigquery_trigger(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        client = _DeferrableBQClient(project='proj-a')
        hook = FakeBigQueryHook(
            gcp_conn_id='bigquery_conn',
            project_id='proj-a',
            location='EU',
            client=client,
        )
        sensor = BigQuerySqlSensor(
            task_id='bq_defer',
            conn_id='bigquery_conn',
            sql='SELECT COUNT(*) FROM ds.tbl',
            location='EU',
            timeout=120,
            maximum_bytes_billed=2_000_000,
            deferrable=True,
        )
        monkeypatch.setattr(sensor, '_get_hook', lambda: hook)

        with pytest.raises(TaskDeferred) as exc_info:
            sensor.execute({})

        exc = exc_info.value
        assert exc.method_name == 'execute_complete'
        assert exc.timeout == timedelta(seconds=120)
        assert isinstance(exc.trigger, BigQueryInsertJobTrigger)
        assert exc.trigger.conn_id == 'bigquery_conn'
        assert exc.trigger.job_id == 'bq-async-job-1'
        assert exc.trigger.project_id == 'proj-a'
        assert exc.trigger.location == 'EU'
        _, cfg, _ = client.queries[0]
        assert isinstance(cfg, bigquery.QueryJobConfig)
        assert cfg.maximum_bytes_billed == 2_000_000

    def test_non_deferrable_execute_calls_super(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        called: list[str] = []
        monkeypatch.setattr(
            SqlSensor, 'execute', lambda self, ctx: called.append(self.task_id) or 'ok'
        )
        sensor = BigQuerySqlSensor(
            task_id='bq_sync',
            conn_id='bigquery_conn',
            sql='SELECT 1',
            deferrable=False,
        )
        assert sensor.execute({}) == 'ok'
        assert called == ['bq_sync']

    def test_deferrable_not_forwarded_to_legacy_sql_sensor_init(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        seen_kwargs = _forbid_deferrable_kwarg(monkeypatch)

        omitted = BigQuerySqlSensor(
            task_id='bq_legacy_omitted',
            conn_id='bigquery_conn',
            sql='SELECT 1',
        )
        explicit_false = BigQuerySqlSensor(
            task_id='bq_legacy_false',
            conn_id='bigquery_conn',
            sql='SELECT 1',
            deferrable=False,
        )
        explicit_true = BigQuerySqlSensor(
            task_id='bq_legacy_true',
            conn_id='bigquery_conn',
            sql='SELECT 1',
            deferrable=True,
        )

        assert [
            omitted.deferrable,
            explicit_false.deferrable,
            explicit_true.deferrable,
        ] == [False, False, True]
        assert len(seen_kwargs) == 3
        assert all('deferrable' not in kwargs for kwargs in seen_kwargs)

    def test_dag_parsing_preserves_sensor_deferrable_modes(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        def _build_dag(dag_id: str) -> DAG:
            dag = DAG(
                dag_id=dag_id,
                schedule=None,
                start_date=datetime(2026, 1, 15, tzinfo=timezone.utc),
            )
            BigQuerySqlSensor(
                task_id='bq_omitted',
                dag=dag,
                conn_id='bigquery_conn',
                sql='SELECT 1',
                location='southamerica-east1',
                timeout=90,
            )
            BigQuerySqlSensor(
                task_id='bq_false',
                dag=dag,
                conn_id='bigquery_conn',
                sql='SELECT 1',
                location='southamerica-east1',
                timeout=90,
                deferrable=False,
            )
            BigQuerySqlSensor(
                task_id='bq_true',
                dag=dag,
                conn_id='bigquery_conn',
                sql='SELECT 1',
                location='southamerica-east1',
                timeout=90,
                deferrable=True,
            )
            return dag

        normal_dag = _build_dag('bq_sensor_deferrable_dag_normal')
        assert len(normal_dag.tasks) == 3
        assert [cast('BigQuerySqlSensor', t).deferrable for t in normal_dag.tasks] == [
            False,
            False,
            True,
        ]

        _forbid_deferrable_kwarg(monkeypatch)
        legacy_dag = _build_dag('bq_sensor_deferrable_dag_legacy')
        assert len(legacy_dag.tasks) == 3
        assert [cast('BigQuerySqlSensor', t).deferrable for t in legacy_dag.tasks] == [
            False,
            False,
            True,
        ]

    @pytest.mark.parametrize(
        ('extra_kwargs', 'expected_deferrable'),
        [({}, False), ({'deferrable': False}, False)],
    )
    def test_synchronous_execute_and_poke_use_project_and_non_default_region(
        self,
        monkeypatch: pytest.MonkeyPatch,
        extra_kwargs: dict[str, Any],
        expected_deferrable: bool,
    ) -> None:
        client = _DeferrableBQClient(project='prod-analytics')
        client.default_rows = [(1,)]
        hook = FakeBigQueryHook(
            gcp_conn_id='bigquery_conn',
            project_id='prod-analytics',
            location='us-central1',
            client=client,
        )
        sensor = BigQuerySqlSensor(
            task_id='bq_sync_geo',
            conn_id='bigquery_conn',
            sql='SELECT 1',
            location='southamerica-east1',
            **extra_kwargs,
        )
        monkeypatch.setattr(sensor, '_get_hook', lambda: hook)
        assert sensor.deferrable is expected_deferrable

        assert sensor.execute({}) is None
        assert client.query_projects == ['prod-analytics']
        assert client.queries[-1][2] == 'southamerica-east1'

        assert sensor.poke({}) is True
        assert client.query_projects == ['prod-analytics', 'prod-analytics']
        assert client.queries[-1][2] == 'southamerica-east1'

    def test_deferrable_trigger_and_resume_use_project_and_non_default_region(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        base_now = datetime(2026, 1, 15, 12, 0, 0, tzinfo=timezone.utc)
        clock = {'now': base_now}
        monkeypatch.setattr(timezone, 'utcnow', lambda: clock['now'])

        client = _DeferrableBQClient(project='prod-analytics')
        client.default_rows = [(1,)]
        hook = FakeBigQueryHook(
            gcp_conn_id='bigquery_conn',
            project_id='prod-analytics',
            location='us-central1',
            client=client,
        )
        sensor = BigQuerySqlSensor(
            task_id='bq_defer_geo',
            conn_id='bigquery_conn',
            sql='SELECT COUNT(*) FROM ds.tbl',
            location='southamerica-east1',
            timeout=150,
            deferrable=True,
        )
        monkeypatch.setattr(sensor, '_get_hook', lambda: hook)

        ti = _FakeTI(task_id='bq_defer_geo')
        with pytest.raises(TaskDeferred) as exc_info:
            sensor.execute(_ti_ctx(ti))

        exc = exc_info.value
        assert exc.method_name == 'execute_complete'
        assert exc.timeout == timedelta(seconds=150)
        assert isinstance(exc.trigger, BigQueryInsertJobTrigger)
        assert exc.trigger.conn_id == 'bigquery_conn'
        assert exc.trigger.job_id == 'bq-async-job-1'
        assert exc.trigger.project_id == 'prod-analytics'
        assert exc.trigger.location == 'southamerica-east1'
        assert client.query_projects == ['prod-analytics']
        assert client.queries[-1][2] == 'southamerica-east1'

        assert (
            sensor.execute_complete(
                _ti_ctx(ti),
                {
                    'status': 'success',
                    'job_id': 'bq-async-job-1',
                    'project_id': 'prod-analytics',
                    'location': 'southamerica-east1',
                },
            )
            is True
        )
        assert client.get_job_calls[-1] == (
            'bq-async-job-1',
            'prod-analytics',
            'southamerica-east1',
        )

        assert (
            sensor.execute_complete(
                _ti_ctx(ti),
                {'status': 'success', 'job_id': 'bq-async-job-1'},
            )
            is True
        )
        assert client.get_job_calls[-1] == (
            'bq-async-job-1',
            'prod-analytics',
            'southamerica-east1',
        )

        clock['now'] = base_now + timedelta(seconds=151)
        with pytest.raises(AirflowSensorTimeout, match='timed out'):
            sensor.execute_complete(
                _ti_ctx(ti),
                {'status': 'success', 'job_id': 'bq-async-job-1'},
            )

    def test_execute_complete_uses_timedelta_backoff_and_skips_on_exhaustion(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        client = _DeferrableBQClient(project='proj-a')
        job_ok = _DeferrableBQJob(job_id='job-ok', rows=[(1,)])
        job_zero = _DeferrableBQJob(job_id='job-zero', rows=[(0,)])
        client.jobs.update({'job-ok': job_ok, 'job-zero': job_zero})
        hook = FakeBigQueryHook(
            gcp_conn_id='bigquery_conn', project_id='proj-a', client=client
        )
        sensor = BigQuerySqlSensor(
            task_id='bq_resume',
            conn_id='bigquery_conn',
            sql='SELECT COUNT(*) FROM ds.tbl',
            poke_retries=1,
            poke_interval=30,
            timeout=180,
            deferrable=True,
        )
        monkeypatch.setattr(sensor, '_get_hook', lambda: hook)

        ti = _FakeTI(task_id='bq_resume')
        before = timezone.utcnow()
        with pytest.raises(TaskDeferred) as delay_exc:
            sensor.execute_complete(
                _ti_ctx(ti), {'status': 'success', 'job_id': 'job-zero'}
            )
        assert (len(job_zero.result_calls), job_zero.result_calls[0][0]) == (1, 1)
        assert 175.0 <= cast('float', job_zero.result_calls[0][1]) <= 180.0
        assert delay_exc.value.method_name == 'execute_retry_delay'
        assert delay_exc.value.timeout is not None
        assert (
            timedelta(seconds=175) <= delay_exc.value.timeout <= timedelta(seconds=180)
        )
        assert isinstance(delay_exc.value.trigger, TimeDeltaTrigger)
        assert (
            timedelta(seconds=25)
            <= delay_exc.value.trigger.moment - before
            <= timedelta(seconds=35)
        )
        assert len(client.queries) == 0
        assert ti.xcoms['_airsql_poke_count:bq_resume:try_1'] == 1

        with pytest.raises(TaskDeferred) as retry_query_exc:
            sensor.execute_retry_delay(_ti_ctx(ti), delay_exc.value.trigger.moment)
        assert retry_query_exc.value.method_name == 'execute_complete'
        assert retry_query_exc.value.timeout is not None
        assert (
            timedelta(seconds=175)
            <= retry_query_exc.value.timeout
            <= timedelta(seconds=180)
        )
        assert isinstance(retry_query_exc.value.trigger, BigQueryInsertJobTrigger)
        assert retry_query_exc.value.trigger.job_id == 'bq-async-job-1'
        assert len(client.queries) == 1

        with pytest.raises(AirflowSkipException):
            sensor.execute_complete(
                _ti_ctx(ti), {'status': 'success', 'job_id': 'job-zero'}
            )
        assert len(client.queries) == 1
        assert ti.xcoms['_airsql_poke_count:bq_resume:try_1'] == 2

        ti_ok = _FakeTI(task_id='bq_resume')
        with pytest.raises(TaskDeferred):
            sensor.execute_complete(
                _ti_ctx(ti_ok), {'status': 'success', 'job_id': 'job-zero'}
            )
        assert (
            sensor.execute_complete(
                _ti_ctx(ti_ok), {'status': 'success', 'job_id': 'job-ok'}
            )
            is True
        )
        assert (len(job_ok.result_calls), job_ok.result_calls[0][0]) == (1, 1)
        assert 175.0 <= cast('float', job_ok.result_calls[0][1]) <= 180.0
        assert ti_ok.xcoms['_airsql_poke_count:bq_resume:try_1'] == 2

        with pytest.raises(AirflowException, match='Quota exceeded'):
            sensor.execute_complete(
                {}, {'status': 'error', 'message': 'Quota exceeded'}
            )

        with pytest.raises(AirflowException):
            sensor.execute_complete({}, None)

        with pytest.raises(AirflowException, match='job_id'):
            sensor.execute_complete({}, {'status': 'success'})

    def test_deferrable_cumulative_deadline_decrements_and_times_out(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        base_now = datetime(2026, 1, 15, 12, 0, 0, tzinfo=timezone.utc)
        clock = {'now': base_now}
        monkeypatch.setattr(timezone, 'utcnow', lambda: clock['now'])

        client = _DeferrableBQClient(project='proj-a')
        client.jobs['job-zero'] = _DeferrableBQJob(job_id='job-zero', rows=[(0,)])
        hook = FakeBigQueryHook(
            gcp_conn_id='bigquery_conn', project_id='proj-a', client=client
        )

        ti = _FakeTI(task_id='bq_deadline')
        s1 = BigQuerySqlSensor(
            task_id='bq_deadline',
            conn_id='bigquery_conn',
            sql='SELECT COUNT(*) FROM ds.tbl',
            poke_retries=5,
            poke_interval=30,
            timeout=180,
            deferrable=True,
        )
        monkeypatch.setattr(s1, '_get_hook', lambda: hook)

        with pytest.raises(TaskDeferred) as exc1:
            s1.execute(_ti_ctx(ti))
        assert exc1.value.timeout == timedelta(seconds=180)

        # Fresh instance (simulating worker restart after trigger), 50s later
        clock['now'] = base_now + timedelta(seconds=50)
        s2 = BigQuerySqlSensor(
            task_id='bq_deadline',
            conn_id='bigquery_conn',
            sql='SELECT COUNT(*) FROM ds.tbl',
            poke_retries=5,
            poke_interval=30,
            timeout=180,
            deferrable=True,
        )
        monkeypatch.setattr(s2, '_get_hook', lambda: hook)
        with pytest.raises(TaskDeferred) as exc2:
            s2.execute_complete(
                _ti_ctx(ti), {'status': 'success', 'job_id': 'job-zero'}
            )
        assert exc2.value.timeout == timedelta(seconds=130)

        # 179.5s elapsed -> remaining clamped to >= 1s
        clock['now'] = base_now + timedelta(seconds=179, milliseconds=500)
        with pytest.raises(TaskDeferred) as exc3:
            s2.execute_retry_delay(_ti_ctx(ti), None)
        assert exc3.value.timeout == timedelta(seconds=1)

        # Past cumulative deadline -> raises AirflowSensorTimeout
        clock['now'] = base_now + timedelta(seconds=181)
        with pytest.raises(AirflowSensorTimeout, match='timed out'):
            s2.execute_retry_delay(_ti_ctx(ti), None)

        # With soft_fail=True -> raises AirflowSkipException on timeout
        ti_soft = _FakeTI(task_id='bq_soft')
        clock['now'] = base_now
        s_soft = BigQuerySqlSensor(
            task_id='bq_soft',
            conn_id='bigquery_conn',
            sql='SELECT COUNT(*) FROM ds.tbl',
            poke_retries=5,
            timeout=60,
            soft_fail=True,
            deferrable=True,
        )
        monkeypatch.setattr(s_soft, '_get_hook', lambda: hook)
        with pytest.raises(TaskDeferred):
            s_soft.execute(_ti_ctx(ti_soft))
        clock['now'] = base_now + timedelta(seconds=61)
        with pytest.raises(AirflowSkipException, match='soft_fail'):
            s_soft.execute_retry_delay(_ti_ctx(ti_soft), None)

    def test_execute_complete_rechecks_deadline_and_bounds_job_result_timeout(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        base_now = datetime(2026, 1, 15, 12, 0, 0, tzinfo=timezone.utc)
        clock = {'now': base_now}
        monkeypatch.setattr(timezone, 'utcnow', lambda: clock['now'])

        client = _DeferrableBQClient(project='proj-a')
        job_ok = _DeferrableBQJob(job_id='job-ok', rows=[(1,)])
        job_zero = _DeferrableBQJob(job_id='job-zero', rows=[(0,)])
        client.jobs.update({'job-ok': job_ok, 'job-zero': job_zero})
        hook = FakeBigQueryHook(
            gcp_conn_id='bigquery_conn', project_id='proj-a', client=client
        )

        # Timeout > 300s caps job.result timeout at 300.0
        ti_big = _FakeTI(task_id='bq_big')
        s_big = BigQuerySqlSensor(
            task_id='bq_big',
            conn_id='bigquery_conn',
            sql='SELECT 1',
            timeout=500,
            deferrable=True,
        )
        monkeypatch.setattr(s_big, '_get_hook', lambda: hook)
        with pytest.raises(TaskDeferred):
            s_big.execute(_ti_ctx(ti_big))
        assert (
            s_big.execute_complete(
                _ti_ctx(ti_big), {'status': 'success', 'job_id': 'job-ok'}
            )
            is True
        )
        assert job_ok.result_calls[-1] == (1, 300.0)

        # Remaining deadline (130s) and subsecond remaining (0.5s) bound job.result
        ti = _FakeTI(task_id='bq_rem')
        s = BigQuerySqlSensor(
            task_id='bq_rem',
            conn_id='bigquery_conn',
            sql='SELECT 1',
            poke_retries=5,
            timeout=180,
            deferrable=True,
        )
        monkeypatch.setattr(s, '_get_hook', lambda: hook)
        with pytest.raises(TaskDeferred):
            s.execute(_ti_ctx(ti))

        clock['now'] = base_now + timedelta(seconds=50)
        with pytest.raises(TaskDeferred):
            s.execute_complete(_ti_ctx(ti), {'status': 'success', 'job_id': 'job-zero'})
        assert job_zero.result_calls[-1] == (1, 130.0)

        clock['now'] = base_now + timedelta(seconds=179, milliseconds=500)
        with pytest.raises(TaskDeferred):
            s.execute_complete(_ti_ctx(ti), {'status': 'success', 'job_id': 'job-zero'})
        assert job_zero.result_calls[-1] == (1, 0.5)

        # Expired deadline in execute_complete raises BEFORE fetching job.result (even on passing rows)
        calls_before = len(job_ok.result_calls)
        clock['now'] = base_now + timedelta(seconds=181)
        with pytest.raises(AirflowSensorTimeout, match='timed out'):
            s.execute_complete(_ti_ctx(ti), {'status': 'success', 'job_id': 'job-ok'})
        assert len(job_ok.result_calls) == calls_before

        # Expired deadline with soft_fail=True raises AirflowSkipException instead of returning True
        ti_soft = _FakeTI(task_id='bq_soft_ec')
        clock['now'] = base_now
        s_soft = BigQuerySqlSensor(
            task_id='bq_soft_ec',
            conn_id='bigquery_conn',
            sql='SELECT 1',
            timeout=60,
            soft_fail=True,
            deferrable=True,
        )
        monkeypatch.setattr(s_soft, '_get_hook', lambda: hook)
        with pytest.raises(TaskDeferred):
            s_soft.execute(_ti_ctx(ti_soft))
        clock['now'] = base_now + timedelta(seconds=61)
        with pytest.raises(AirflowSkipException, match='soft_fail'):
            s_soft.execute_complete(
                _ti_ctx(ti_soft), {'status': 'success', 'job_id': 'job-ok'}
            )
        assert len(job_ok.result_calls) == calls_before

    def test_execute_complete_times_out_when_job_result_retrieval_exceeds_deadline(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        base_now = datetime(2026, 1, 15, 12, 0, 0, tzinfo=timezone.utc)
        clock = {'now': base_now}
        monkeypatch.setattr(timezone, 'utcnow', lambda: clock['now'])

        class _SlowResultJob(_DeferrableBQJob):
            def result(
                self, timeout: float | None = None, *, max_results: int | None = None
            ) -> Any:
                clock['now'] = clock['now'] + timedelta(seconds=3)
                return super().result(timeout=timeout, max_results=max_results)

        client = _DeferrableBQClient(project='proj-a')
        slow_job = _SlowResultJob(job_id='job-slow', rows=[(1,)])
        client.jobs['job-slow'] = slow_job
        hook = FakeBigQueryHook(
            gcp_conn_id='bigquery_conn', project_id='proj-a', client=client
        )

        # 2s remaining before job.result(), retrieval takes 3s -> raises AirflowSensorTimeout (not True)
        ti = _FakeTI(task_id='bq_slow_result')
        sensor = BigQuerySqlSensor(
            task_id='bq_slow_result',
            conn_id='bigquery_conn',
            sql='SELECT 1',
            timeout=10,
            deferrable=True,
        )
        monkeypatch.setattr(sensor, '_get_hook', lambda: hook)
        with pytest.raises(TaskDeferred):
            sensor.execute(_ti_ctx(ti))

        clock['now'] = base_now + timedelta(seconds=8)
        with pytest.raises(AirflowSensorTimeout, match='timed out'):
            sensor.execute_complete(
                _ti_ctx(ti), {'status': 'success', 'job_id': 'job-slow'}
            )
        assert slow_job.result_calls[-1] == (1, 2.0)

        # Same with soft_fail=True -> raises AirflowSkipException instead of returning True
        ti_soft = _FakeTI(task_id='bq_slow_soft')
        clock['now'] = base_now
        sensor_soft = BigQuerySqlSensor(
            task_id='bq_slow_soft',
            conn_id='bigquery_conn',
            sql='SELECT 1',
            timeout=10,
            soft_fail=True,
            deferrable=True,
        )
        monkeypatch.setattr(sensor_soft, '_get_hook', lambda: hook)
        with pytest.raises(TaskDeferred):
            sensor_soft.execute(_ti_ctx(ti_soft))

        clock['now'] = base_now + timedelta(seconds=8)
        with pytest.raises(AirflowSkipException, match='soft_fail'):
            sensor_soft.execute_complete(
                _ti_ctx(ti_soft), {'status': 'success', 'job_id': 'job-slow'}
            )

        # If get_job itself pushes past deadline, job.result() is NOT called
        calls_before = len(slow_job.result_calls)

        def _slow_get_job(
            job_id: str, project: str | None = None, location: str | None = None
        ) -> _DeferrableBQJob:
            clock['now'] = clock['now'] + timedelta(seconds=3)
            return slow_job

        monkeypatch.setattr(client, 'get_job', _slow_get_job)
        ti_get = _FakeTI(task_id='bq_slow_get_job')
        clock['now'] = base_now
        sensor_get = BigQuerySqlSensor(
            task_id='bq_slow_get_job',
            conn_id='bigquery_conn',
            sql='SELECT 1',
            timeout=10,
            deferrable=True,
        )
        monkeypatch.setattr(sensor_get, '_get_hook', lambda: hook)
        with pytest.raises(TaskDeferred):
            sensor_get.execute(_ti_ctx(ti_get))

        clock['now'] = base_now + timedelta(seconds=8)
        with pytest.raises(AirflowSensorTimeout, match='timed out'):
            sensor_get.execute_complete(
                _ti_ctx(ti_get), {'status': 'success', 'job_id': 'job-slow'}
            )
        assert len(slow_job.result_calls) == calls_before

    def test_execute_complete_preserves_subsecond_job_result_timeout(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        base_now = datetime(2026, 1, 15, 12, 0, 0, tzinfo=timezone.utc)
        clock = {'now': base_now}
        monkeypatch.setattr(timezone, 'utcnow', lambda: clock['now'])

        client = _DeferrableBQClient(project='proj-a')
        job_ok = _DeferrableBQJob(job_id='job-subsec', rows=[(1,)])
        client.jobs['job-subsec'] = job_ok
        hook = FakeBigQueryHook(
            gcp_conn_id='bigquery_conn', project_id='proj-a', client=client
        )

        ti = _FakeTI(task_id='bq_subsec')
        sensor = BigQuerySqlSensor(
            task_id='bq_subsec',
            conn_id='bigquery_conn',
            sql='SELECT 1',
            timeout=10,
            deferrable=True,
        )
        monkeypatch.setattr(sensor, '_get_hook', lambda: hook)
        with pytest.raises(TaskDeferred):
            sensor.execute(_ti_ctx(ti))

        clock['now'] = base_now + timedelta(seconds=9, milliseconds=750)
        assert (
            sensor.execute_complete(
                _ti_ctx(ti), {'status': 'success', 'job_id': 'job-subsec'}
            )
            is True
        )
        assert job_ok.result_calls[-1] == (1, 0.25)

    def test_preserves_hook_location_fallback_and_parameters(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        hook_kwargs: list[dict[str, Any]] = []
        shared_client = _DeferrableBQClient(project='conn-proj')
        shared_client.default_rows = [(1,)]

        class _SpyHook:
            def __init__(self, **kwargs: Any) -> None:
                hook_kwargs.append(kwargs)
                self.project_id = 'conn-proj'
                self.location = 'EU'
                self.client = shared_client

            def get_client(self) -> _DeferrableBQClient:
                return self.client

        monkeypatch.setattr(bq_hook_mod, 'BigQueryHook', _SpyHook)

        sensor_conn_loc = BigQuerySqlSensor(
            task_id='bq_conn_loc',
            conn_id='bigquery_conn',
            sql='SELECT COUNT(*) FROM ds.tbl WHERE dt = @dt AND n > @limit',
            parameters={'dt': '2026-01-15', 'limit': 5},
        )
        assert sensor_conn_loc.poke({}) is True
        assert 'location' not in hook_kwargs[-1]
        _, cfg, loc = shared_client.queries[-1]
        assert loc == 'EU'
        assert isinstance(cfg, bigquery.QueryJobConfig)
        assert cfg.use_legacy_sql is False
        assert {p.name: (p.type_, p.value) for p in cfg.query_parameters} == {
            'dt': ('STRING', '2026-01-15'),
            'limit': ('INT64', 5),
        }

        # Explicit location overrides hook.location and passes location to BigQueryHook
        sensor_exp_loc = BigQuerySqlSensor(
            task_id='bq_exp_loc',
            conn_id='bigquery_conn',
            sql='SELECT 1',
            location='asia-east1',
        )
        sensor_exp_loc._get_hook()
        assert hook_kwargs[-1]['location'] == 'asia-east1'

        # Fallback to 'us-central1' when both self.location and hook.location are None
        none_client = _DeferrableBQClient(project='conn-proj')
        none_client.default_rows = [(1,)]
        none_hook = FakeBigQueryHook(location=cast('str', None), client=none_client)
        sensor_fallback = BigQuerySqlSensor(
            task_id='bq_fallback',
            conn_id='bigquery_conn',
            sql='SELECT 1',
        )
        monkeypatch.setattr(sensor_fallback, '_get_hook', lambda: none_hook)
        assert sensor_fallback.poke({}) is True
        assert none_client.queries[-1][2] == 'us-central1'

        sensor_bad_params = BigQuerySqlSensor(
            task_id='bq_bad_params',
            conn_id='bigquery_conn',
            sql='SELECT 1 FROM t WHERE x = %s',
            parameters=('a',),
        )
        monkeypatch.setattr(sensor_bad_params, '_get_hook', lambda: none_hook)
        with pytest.raises(TypeError, match='mapping parameters'):
            sensor_bad_params.poke({})


class TestBigQueryTableExistenceSensor:
    """Verify BigQueryTableExistenceSensor argument parsing and package export."""

    def test_exported_from_sensors_package(self) -> None:
        assert 'BigQueryTableExistenceSensor' in sensors_pkg.__all__
        assert sensors_pkg.BigQueryTableExistenceSensor is BigQueryTableExistenceSensor

    def test_accepts_table_model_and_string_and_explicit_ids(self) -> None:
        tbl = Table(conn_id='bigquery_conn', table_name='p1.d1.t1')
        s_model = BigQueryTableExistenceSensor(
            task_id='s_model', table=tbl, deferrable=True
        )
        assert s_model.project_id == 'p1'
        assert s_model.dataset_id == 'd1'
        assert s_model.table_id == 't1'
        assert s_model.deferrable is True

        tbl_proj = Table(conn_id='bigquery_conn', table_name='d2.t2', project='p2')
        s_proj = BigQueryTableExistenceSensor(task_id='s_proj', table=tbl_proj)
        assert (s_proj.project_id, s_proj.dataset_id, s_proj.table_id) == (
            'p2',
            'd2',
            't2',
        )

        s_str = BigQueryTableExistenceSensor(
            task_id='s_str', table='p3.d3.t3', gcp_conn_id='custom_gcp'
        )
        assert (s_str.project_id, s_str.dataset_id, s_str.table_id) == (
            'p3',
            'd3',
            't3',
        )
        assert s_str.gcp_conn_id == 'custom_gcp'

        s_explicit = BigQueryTableExistenceSensor(
            task_id='s_explicit',
            project_id='p4',
            dataset_id='d4',
            table_id='t4',
            deferrable=True,
        )
        assert (
            s_explicit.project_id,
            s_explicit.dataset_id,
            s_explicit.table_id,
            s_explicit.deferrable,
        ) == ('p4', 'd4', 't4', True)

    def test_rejects_incomplete_table_reference(self) -> None:
        with pytest.raises(ValueError, match=r'project\.dataset\.table'):
            BigQueryTableExistenceSensor(task_id='bad1', table='ds.tbl')

        with pytest.raises(ValueError, match='project_id'):
            BigQueryTableExistenceSensor(task_id='bad2', project_id='p', dataset_id='d')

    def test_inherits_table_conn_id_unless_explicitly_overridden(self) -> None:
        tbl = Table(conn_id='bigquery_conn', table_name='p1.d1.t1')
        s_inherited = BigQueryTableExistenceSensor(task_id='s_inh', table=tbl)
        assert s_inherited.gcp_conn_id == 'bigquery_conn'

        s_overridden = BigQueryTableExistenceSensor(
            task_id='s_ovr', table=tbl, gcp_conn_id='custom_gcp'
        )
        assert s_overridden.gcp_conn_id == 'custom_gcp'


class TestPostgresSqlSensor:
    """Verify PostgresSqlSensor delegates to SqlSensor and skips after retries."""

    def test_poke_returns_true_when_super_passes(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setattr(SqlSensor, 'poke', lambda self, ctx: True)
        sensor = PostgresSqlSensor(
            task_id='pg_ok',
            conn_id='postgres_conn',
            sql='SELECT 1',
            retries=1,
        )
        assert sensor.poke({}) is True

    def test_poke_raises_real_airflow_skip_exception_after_retries(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setattr(SqlSensor, 'poke', lambda self, ctx: False)
        sensor = PostgresSqlSensor(
            task_id='pg_skip',
            conn_id='postgres_conn',
            sql='SELECT 1',
            retries=1,
        )

        assert sensor.poke({}) is False
        with pytest.raises(AirflowSkipException):
            sensor.poke({})

    def test_reschedule_xcom_persists_postgres_poke_count(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setattr(SqlSensor, 'poke', lambda self, ctx: False)
        ti = _FakeTI(task_id='pg_resched')
        s1 = PostgresSqlSensor(
            task_id='pg_resched',
            conn_id='postgres_conn',
            sql='SELECT 1',
            poke_retries=1,
        )
        assert s1.poke(_ti_ctx(ti)) is False
        assert ti.xcoms['_airsql_poke_count:pg_resched:try_1'] == 1

        s2 = PostgresSqlSensor(
            task_id='pg_resched',
            conn_id='postgres_conn',
            sql='SELECT 1',
            poke_retries=1,
        )
        with pytest.raises(AirflowSkipException):
            s2.poke(_ti_ctx(ti))
        assert ti.xcoms['_airsql_poke_count:pg_resched:try_1'] == 2
