"""BigQuery SQL and table existence sensors with retry-before-skip semantics."""

from datetime import datetime, timedelta
from typing import TYPE_CHECKING, Any, NoReturn, cast

from airflow.providers.google.cloud.sensors.bigquery import (
    BigQueryTableExistenceSensor as BaseBigQueryTableExistenceSensor,
)
from airflow.providers.google.cloud.triggers.bigquery import BigQueryInsertJobTrigger
from airflow.providers.standard.triggers.temporal import TimeDeltaTrigger
from airflow.sdk import timezone
from airflow.sdk.exceptions import (
    AirflowException,
    AirflowSensorTimeout,
    AirflowSkipException,
)
from google.cloud import bigquery

from airsql.sensors import RetryingSqlSensor
from airsql.table import Table

if TYPE_CHECKING:
    from collections.abc import Iterable, Mapping

    from airflow.providers.google.cloud.hooks.bigquery import BigQueryHook
    from airflow.sdk import Context

_BQ_THREE_PART = 3
_DEADLINE_XCOM_KEY = '_airsql_sensor_deadline'


def _parse_bq_table_ref(
    table: Table | str | None,
    project_id: str | None,
    dataset_id: str | None,
    table_id: str | None,
) -> tuple[str, str, str]:
    if table is not None:
        ref = table.bigquery_table_id(project_id) if isinstance(table, Table) else table
        parts = ref.split('.')
        if len(parts) != _BQ_THREE_PART or not all(parts):
            raise ValueError(
                f"Invalid BigQuery table reference '{ref}': expected 'project.dataset.table'"
            )
        return parts[0], parts[1], parts[2]
    if project_id and dataset_id and table_id:
        return project_id, dataset_id, table_id
    raise ValueError(
        "Provide either a 3-part 'table' ('project.dataset.table' or Table) "
        "or explicit 'project_id', 'dataset_id', and 'table_id'"
    )


class BigQuerySqlSensor(RetryingSqlSensor):
    """BigQuery SQL sensor evaluating truthiness of the first returned cell."""

    def __init__(
        self,
        *,
        poke_retries: int | None = None,
        retries: int | None = None,
        location: str = 'us-central1',
        deferrable: bool = False,
        maximum_bytes_billed: int | None = None,
        **kwargs: Any,  # noqa: ANN401
    ) -> None:
        super().__init__(
            poke_retries=poke_retries,
            retries=retries,
            deferrable=deferrable,
            **kwargs,
        )
        self.location = location
        self.maximum_bytes_billed = maximum_bytes_billed
        self._deadline: datetime | None = None

    def _ensure_deadline(
        self, context: 'Mapping[str, Any]'
    ) -> tuple[datetime, datetime]:
        now = timezone.utcnow()
        ti = context.get('ti') or context.get('task_instance')
        xcom_pull = getattr(ti, 'xcom_pull', None)
        xcom_push = getattr(ti, 'xcom_push', None)
        if callable(xcom_pull) and callable(xcom_push):
            key = self._xcom_key(_DEADLINE_XCOM_KEY, ti)
            raw = self._pull_xcom(ti, xcom_pull, key)
            if isinstance(raw, str):
                return datetime.fromisoformat(raw), now
            deadline = now + timedelta(seconds=self.timeout)
            xcom_push(key=key, value=deadline.isoformat())
            return deadline, now
        if self._deadline is None:
            self._deadline = now + timedelta(seconds=self.timeout)
        return self._deadline, now

    def _remaining_timeout(self, context: 'Mapping[str, Any]') -> timedelta:
        deadline, now = self._ensure_deadline(context)
        remaining = deadline - now
        if remaining <= timedelta(0):
            if self.soft_fail:
                raise AirflowSkipException('Sensor timed out with soft_fail=True.')
            raise AirflowSensorTimeout(
                f'Sensor {self.task_id} timed out after {self.timeout} seconds.'
            )
        return remaining

    def _start_query_job(self, hook: 'BigQueryHook') -> bigquery.QueryJob:
        job_config = (
            bigquery.QueryJobConfig(maximum_bytes_billed=self.maximum_bytes_billed)
            if self.maximum_bytes_billed is not None
            else None
        )
        return hook.get_client().query(
            self.sql,
            job_config=job_config,
            location=hook.location,
            project=hook.project_id,
        )

    def _defer_query(self, context: 'Context') -> NoReturn:
        timeout = max(timedelta(seconds=1), self._remaining_timeout(context))
        hook = self._get_hook()
        job = self._start_query_job(hook)
        self.defer(
            trigger=BigQueryInsertJobTrigger(
                conn_id=self.conn_id,
                job_id=job.job_id,
                project_id=job.project or hook.project_id,
                location=job.location or self.location,
            ),
            method_name='execute_complete',
            timeout=timeout,
        )

    def _defer_retry_delay(self, context: 'Context') -> NoReturn:
        timeout = max(timedelta(seconds=1), self._remaining_timeout(context))
        self.defer(
            trigger=TimeDeltaTrigger(timedelta(seconds=self.poke_interval)),
            method_name='execute_retry_delay',
            timeout=timeout,
        )

    def execute_retry_delay(self, context: 'Context', event: object = None) -> NoReturn:
        """Re-launch the BigQuery SQL trigger after waiting poke_interval."""
        _ = event
        self._defer_query(context)

    def execute(self, context: 'Context') -> Any:  # noqa: ANN401
        """Run the sensor synchronously or defer to BigQueryInsertJobTrigger."""
        if not self.deferrable:
            return super().execute(context)
        return self._defer_query(context)

    def execute_complete(  # ty: ignore[incompatible-method-override]  # upstream SqlSensor.execute_complete stub returns None
        self, context: 'Context', event: dict[str, Any] | None = None
    ) -> bool:
        """Fetch completed BigQuery job results and evaluate retry/skip rules."""
        if not event:
            raise AirflowException('BigQuery trigger returned no event.')
        if event.get('status') == 'error':
            raise AirflowException(str(event.get('message', 'BigQuery trigger failed')))
        job_id = event.get('job_id')
        if not job_id:
            raise AirflowException('BigQuery trigger event is missing job_id.')
        self._remaining_timeout(context)
        hook = self._get_hook()
        client = hook.get_client()
        job = cast(
            'bigquery.QueryJob',
            client.get_job(
                job_id,
                project=event.get('project_id') or hook.project_id,
                location=event.get('location') or hook.location or self.location,
            ),
        )
        remaining = self._remaining_timeout(context).total_seconds()
        rows = list(
            cast(
                'Iterable[Any]',
                job.result(max_results=1, timeout=min(300.0, remaining)),
            )
        )
        self._remaining_timeout(context)
        attempt = self._next_poke_count(context)
        if self._evaluate_poke(passed=bool(rows and rows[0][0]), attempt=attempt):
            return True
        return self._defer_retry_delay(context)

    def poke(self, context: 'Context') -> bool:
        """Execute the sensor query against BigQuery with bounded retries."""
        attempt = self._next_poke_count(context)
        hook = self._get_hook()
        job = self._start_query_job(hook)
        rows = list(cast('Iterable[Any]', job.result(max_results=1, timeout=300)))
        return self._evaluate_poke(passed=bool(rows and rows[0][0]), attempt=attempt)

    def _get_hook(self, location: str = 'us-central1') -> 'BigQueryHook':
        from airflow.providers.google.cloud.hooks.bigquery import BigQueryHook  # noqa: PLC0415

        return BigQueryHook(
            gcp_conn_id=self.conn_id,
            use_legacy_sql=False,
            location=self.location or location,
        )


class BigQueryTableExistenceSensor(BaseBigQueryTableExistenceSensor):
    """BigQuery table existence sensor accepting Table or 3-part string references."""

    def __init__(
        self,
        table: Table | str | None = None,
        project_id: str | None = None,
        dataset_id: str | None = None,
        table_id: str | None = None,
        gcp_conn_id: str = 'google_cloud_default',
        *,
        deferrable: bool = False,
        **kwargs: Any,  # noqa: ANN401
    ) -> None:
        proj, ds, tbl = _parse_bq_table_ref(table, project_id, dataset_id, table_id)
        super().__init__(
            project_id=proj,
            dataset_id=ds,
            table_id=tbl,
            gcp_conn_id=gcp_conn_id,
            deferrable=deferrable,
            **kwargs,
        )


__all__ = ['BigQuerySqlSensor', 'BigQueryTableExistenceSensor']
