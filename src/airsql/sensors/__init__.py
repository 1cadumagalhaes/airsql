"""AirSQL Sensors with shared retry/skip evaluation."""

import inspect
from collections.abc import Callable, Mapping
from importlib import import_module
from typing import TYPE_CHECKING, Any

from airflow.providers.common.sql.sensors.sql import SqlSensor
from airflow.sdk.exceptions import AirflowSkipException

if TYPE_CHECKING:
    from airsql.sensors.bigquery import (
        BigQuerySqlSensor,
        BigQueryTableExistenceSensor,
    )
    from airsql.sensors.postgres import PostgresSqlSensor

_POKE_COUNT_XCOM_KEY = '_airsql_poke_count'


class RetryingSqlSensor(SqlSensor):
    """Base SQL sensor adding bounded retry-before-skip semantics."""

    def __init__(
        self,
        *,
        poke_retries: int | None = None,
        retries: int | None = None,
        **kwargs: Any,  # noqa: ANN401
    ) -> None:
        if retries is not None:
            kwargs['retries'] = retries
        super().__init__(**kwargs)
        self.poke_count = 0
        self.poke_retries = (
            poke_retries
            if poke_retries is not None
            else (retries if retries is not None else 1)
        )

    def _xcom_key(self, prefix: str, ti: object = None) -> str:
        raw_try = getattr(ti, 'try_number', 1) if ti is not None else 1
        try_num = (
            raw_try if isinstance(raw_try, int) and not isinstance(raw_try, bool) else 1
        )
        return f'{prefix}:{self.task_id}:try_{try_num}'

    def _poke_count_xcom_key(self, ti: object = None) -> str:
        return self._xcom_key(_POKE_COUNT_XCOM_KEY, ti)

    def _pull_xcom(
        self, ti: object, xcom_pull: Callable[..., object], key: str
    ) -> object:
        pull_kwargs: dict[str, object] = {'key': key}
        params = inspect.signature(xcom_pull).parameters
        accepts_var_kw = any(
            p.kind == inspect.Parameter.VAR_KEYWORD for p in params.values()
        )
        if accepts_var_kw or 'task_ids' in params:
            pull_kwargs['task_ids'] = getattr(ti, 'task_id', None) or self.task_id
        map_index = getattr(ti, 'map_index', None)
        if map_index is not None:
            if accepts_var_kw or 'map_indexes' in params:
                pull_kwargs['map_indexes'] = map_index
            elif 'map_index' in params:
                pull_kwargs['map_index'] = map_index
        return xcom_pull(**pull_kwargs)

    def _pull_poke_count(
        self,
        ti: object,
        xcom_pull: Callable[..., object],
        key: str | None = None,
    ) -> int:
        raw_prev = self._pull_xcom(ti, xcom_pull, key or self._poke_count_xcom_key(ti))
        if isinstance(raw_prev, int) and not isinstance(raw_prev, bool):
            return max(raw_prev, 0)
        return 0

    def _next_poke_count(self, context: Mapping[str, Any]) -> int:
        ti = context.get('ti') or context.get('task_instance')
        xcom_pull = getattr(ti, 'xcom_pull', None)
        xcom_push = getattr(ti, 'xcom_push', None)
        if callable(xcom_pull) and callable(xcom_push):
            key = self._poke_count_xcom_key(ti)
            attempt = self._pull_poke_count(ti, xcom_pull, key) + 1
            xcom_push(key=key, value=attempt)
            self.poke_count = attempt
            return attempt
        self.poke_count += 1
        return self.poke_count

    def _evaluate_poke(self, *, passed: bool, attempt: int | None = None) -> bool:
        count = attempt if attempt is not None else self.poke_count
        if not passed and count > self.poke_retries:
            raise AirflowSkipException('Skipping task because poke returned False.')
        return passed


def __getattr__(name: str) -> object:
    mod_name = {
        'BigQuerySqlSensor': 'bigquery',
        'BigQueryTableExistenceSensor': 'bigquery',
        'PostgresSqlSensor': 'postgres',
    }.get(name)
    if mod_name is not None:
        return getattr(import_module(f'airsql.sensors.{mod_name}'), name)
    raise AttributeError(f'module {__name__!r} has no attribute {name!r}')


__all__ = [
    'BigQuerySqlSensor',
    'BigQueryTableExistenceSensor',
    'PostgresSqlSensor',
    'RetryingSqlSensor',
]
