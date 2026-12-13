"""BigQuery SQL sensor with retry-before-skip semantics."""

from typing import TYPE_CHECKING, Any

from airsql.sensors import RetryingSqlSensor

if TYPE_CHECKING:
    from airflow.providers.google.cloud.hooks.bigquery import BigQueryHook
    from airflow.sdk import Context


class BigQuerySqlSensor(RetryingSqlSensor):
    """BigQuery SQL sensor evaluating truthiness of the first returned cell."""

    def __init__(
        self,
        *,
        retries: int = 1,
        location: str = 'us-central1',
        **kwargs: Any,  # noqa: ANN401
    ) -> None:
        super().__init__(retries=retries, **kwargs)
        self.location = location

    def poke(self, context: 'Context') -> bool:
        """Execute the sensor query against BigQuery with bounded retries."""
        _ = context
        self.poke_count += 1
        hook = self._get_hook()
        job = hook.get_client().query(
            self.sql, location=hook.location, project=hook.project_id
        )
        rows = list(job.result(timeout=300))
        return self._evaluate_poke(passed=bool(rows and rows[0][0]))

    def _get_hook(self, location: str = 'us-central1') -> 'BigQueryHook':
        from airflow.providers.google.cloud.hooks.bigquery import BigQueryHook  # noqa: PLC0415

        return BigQueryHook(
            gcp_conn_id=self.conn_id,
            use_legacy_sql=False,
            location=self.location or location,
        )


__all__ = ['BigQuerySqlSensor']
