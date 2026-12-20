"""PostgreSQL SQL sensor with retry-before-skip semantics."""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

from airsql._extras import require_attr
from airsql.sensors import RetryingSqlSensor

if TYPE_CHECKING:
    from airflow.providers.postgres.hooks.postgres import PostgresHook
    from airflow.sdk import Context


class PostgresSqlSensor(RetryingSqlSensor):
    """PostgreSQL SQL sensor that skips after configured poke retries."""

    def __init__(
        self,
        *,
        poke_retries: int | None = None,
        retries: int | None = None,
        conn_id: str = 'postgres_default',
        **kwargs: Any,  # noqa: ANN401
    ) -> None:
        super().__init__(
            poke_retries=poke_retries,
            retries=retries,
            conn_id=conn_id,
            **kwargs,
        )

    def poke(self, context: Context) -> bool:
        """Execute the sensor check and skip once retries are exhausted."""
        attempt = self._next_poke_count(context)
        return self._evaluate_poke(passed=bool(super().poke(context)), attempt=attempt)

    def _get_hook(self) -> PostgresHook:
        hook_cls = require_attr(
            'airflow.providers.postgres.hooks.postgres',
            'PostgresHook',
            extra='postgres',
            package='apache-airflow-providers-postgres',
            feature='PostgresSqlSensor',
        )
        return hook_cls(postgres_conn_id=self.conn_id)
