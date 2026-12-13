"""AirSQL Sensors with shared retry/skip evaluation."""

from importlib import import_module
from typing import TYPE_CHECKING, Any

from airflow.providers.common.sql.sensors.sql import SqlSensor
from airflow.sdk.exceptions import AirflowSkipException

if TYPE_CHECKING:
    from airsql.sensors.bigquery import BigQuerySqlSensor
    from airsql.sensors.postgres import PostgresSqlSensor


class RetryingSqlSensor(SqlSensor):
    """Base SQL sensor adding bounded retry-before-skip semantics."""

    def __init__(self, *, retries: int = 1, **kwargs: Any) -> None:  # noqa: ANN401
        super().__init__(**kwargs)
        self.poke_count = 0
        self.retries = retries

    def _evaluate_poke(self, *, passed: bool) -> bool:
        retries = self.retries if isinstance(self.retries, int) else 0
        if not passed and self.poke_count > retries:
            raise AirflowSkipException('Skipping task because poke returned False.')
        return passed


def __getattr__(name: str) -> object:
    mod_name = {'BigQuerySqlSensor': 'bigquery', 'PostgresSqlSensor': 'postgres'}.get(
        name
    )
    if mod_name is not None:
        return getattr(import_module(f'airsql.sensors.{mod_name}'), name)
    raise AttributeError(f'module {__name__!r} has no attribute {name!r}')


__all__ = ['BigQuerySqlSensor', 'PostgresSqlSensor', 'RetryingSqlSensor']
