"""Unit tests for PostgresSqlSensor and BigQuerySqlSensor using real Airflow 3 contracts."""

from __future__ import annotations

import pytest
from airflow.providers.common.sql.sensors.sql import SqlSensor
from airflow.sdk.exceptions import AirflowSkipException

from airsql.sensors.bigquery import BigQuerySqlSensor
from airsql.sensors.postgres import PostgresSqlSensor
from tests.conftest import FakeBigQueryHook


class TestBigQuerySqlSensor:
    """Verify BigQuerySqlSensor poke truthiness and retry-before-skip behavior."""

    def test_poke_returns_false_on_zero_and_true_on_positive(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        hook = FakeBigQueryHook()
        sensor = BigQuerySqlSensor(
            task_id='bq_check',
            conn_id='bigquery_conn',
            sql='SELECT COUNT(*) FROM ds.tbl',
            retries=1,
        )
        monkeypatch.setattr(sensor, '_get_hook', lambda: hook)

        hook.client.default_rows = [(0,)]
        assert sensor.poke({}) is False

        hook.client.default_rows = [(5,)]
        assert sensor.poke({}) is True

    def test_poke_raises_real_airflow_skip_exception_after_retries(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        hook = FakeBigQueryHook()
        hook.client.default_rows = [(0,)]
        sensor = BigQuerySqlSensor(
            task_id='bq_skip',
            conn_id='bigquery_conn',
            sql='SELECT COUNT(*) FROM ds.tbl',
            retries=1,
        )
        monkeypatch.setattr(sensor, '_get_hook', lambda: hook)

        assert sensor.poke({}) is False
        with pytest.raises(AirflowSkipException):
            sensor.poke({})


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
