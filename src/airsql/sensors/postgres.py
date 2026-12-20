"""PostgreSQL SQL sensor with retry-before-skip semantics."""

from __future__ import annotations

from collections.abc import Mapping
from datetime import timedelta
from operator import itemgetter
from typing import TYPE_CHECKING, Any

from airflow.sdk import BaseSensorOperator
from airflow.sdk.exceptions import (
    AirflowException,
    AirflowSensorTimeout,
    AirflowSkipException,
)

from airsql._extras import require_attr, require_module
from airsql.sensors import RetryingSqlSensor

if TYPE_CHECKING:
    from airflow.providers.postgres.hooks.postgres import PostgresHook
    from airflow.sdk import Context


def _is_default_selector(selector: object) -> bool:
    if selector is None:
        return True
    return isinstance(selector, itemgetter) and (
        selector.__reduce__() == itemgetter(0).__reduce__()
    )


def _is_json_safe(value: object) -> bool:
    if value is None or isinstance(value, bool | int | float | str):
        return True
    if isinstance(value, Mapping):
        return all(
            isinstance(key, str) and _is_json_safe(item) for key, item in value.items()
        )
    if isinstance(value, list | tuple):
        return all(_is_json_safe(item) for item in value)
    return False


class PostgresSqlSensor(RetryingSqlSensor):
    """PostgreSQL SQL sensor that skips after configured poke retries.

    Supports Airflow's ``poke`` and ``reschedule`` modes, plus opt-in
    ``deferrable=True`` mode where polling runs on the triggerer with a
    non-blocking ``psycopg`` async connection instead of occupying a worker.
    Retries are bounded by ``poke_retries`` (defaulting to ``retries`` or 1).

    Connection credentials and extras are resolved at poll time and are never
    serialized into the trigger payload. Because each trigger poll opens a
    fresh short-lived connection and rolls it back, active transactions or
    sessions do not migrate between workers or triggerer polls.

    Deferral falls back to ``mode`` poking when the sensor is customized in
    ways the triggerer cannot reproduce: custom ``success``/``failure``/
    ``selector`` callables, subclass overrides of ``poke`` or ``_get_hook``,
    worker-only ``silent_fail``/``never_fail``/``exponential_backoff`` flags,
    or non-JSON-serializable ``parameters``/``hook_params``.
    """

    def __init__(
        self,
        *,
        poke_retries: int | None = None,
        retries: int | None = None,
        conn_id: str = 'postgres_default',
        deferrable: bool = False,
        **kwargs: Any,  # noqa: ANN401
    ) -> None:
        super().__init__(
            poke_retries=poke_retries,
            retries=retries,
            conn_id=conn_id,
            **kwargs,
        )
        self.deferrable = deferrable

    def _get_hook(self) -> PostgresHook:
        hook_cls = require_attr(
            'airflow.providers.postgres.hooks.postgres',
            'PostgresHook',
            extra='postgres',
            package='apache-airflow-providers-postgres',
            feature='PostgresSqlSensor',
        )
        extra_params = dict(self.hook_params) if self.hook_params else {}
        return hook_cls(postgres_conn_id=self.conn_id, **extra_params)

    def _reason_not_to_defer(self) -> str | None:
        if (
            getattr(self, 'success', None) is not None
            or getattr(self, 'failure', None) is not None
            or not _is_default_selector(getattr(self, 'selector', None))
        ):
            return (
                'success, failure, and custom selector callables only run on a worker'
            )
        if (
            type(self).poke is not PostgresSqlSensor.poke
            or type(self)._get_hook is not PostgresSqlSensor._get_hook
        ):
            return (
                f'{type(self).__name__} overrides poke or _get_hook, '
                'which the triggerer does not run'
            )
        if (
            getattr(self, 'silent_fail', False)
            or getattr(self, 'never_fail', False)
            or getattr(self, 'exponential_backoff', False)
        ):
            return (
                'silent_fail, never_fail, and exponential_backoff only apply '
                'when poking on a worker'
            )
        if not _is_json_safe(self.parameters) or not _is_json_safe(self.hook_params):
            return 'parameters or hook_params contain non-JSON-serializable values'
        return None

    def execute(self, context: Context) -> Any:  # noqa: ANN401
        """Poke synchronously or defer to the PostgreSQL async trigger."""
        if not self.deferrable:
            return super().execute(context)
        reason = self._reason_not_to_defer()
        if reason is not None:
            self.log.warning(
                'Cannot defer %s because %s; falling back to %s mode.',
                self.task_id,
                reason,
                self.mode,
            )
            return BaseSensorOperator.execute(self, context)
        require_module(
            'psycopg',
            extra='postgres',
            package='psycopg',
            feature='PostgresSqlSensor (deferrable)',
        )
        deadline, _ = self._ensure_deadline(context)
        remaining = self._remaining_timeout(context)
        prior = self._current_poke_count(context)
        remaining_checks = (self.poke_retries + 1) - prior
        if remaining_checks <= 0:
            raise AirflowSkipException('Skipping task because poke returned False.')
        from airsql.sensors._postgres_trigger import (  # noqa: PLC0415
            PostgresSqlSensorTrigger,
        )

        self.defer(
            trigger=PostgresSqlSensorTrigger(
                sql=self.sql,
                conn_id=self.conn_id,
                poke_interval=float(self.poke_interval),
                parameters=self.parameters,
                hook_params=(
                    dict(self.hook_params) if self.hook_params is not None else None
                ),
                fail_on_empty=bool(getattr(self, 'fail_on_empty', False)),
                deadline_iso=deadline.isoformat(),
                max_checks=remaining_checks,
            ),
            method_name='execute_complete',
            timeout=max(timedelta(seconds=1), remaining),
        )
        return None

    def execute_complete(  # ty: ignore[incompatible-method-override]
        self, context: Context, event: dict[str, Any] | None = None
    ) -> bool:
        """Apply trigger poll results to retry/skip/timeout semantics."""
        if not event or not isinstance(event, Mapping):
            raise AirflowException('PostgreSQL trigger returned no event.')
        raw_attempts = event.get('attempts', 0)
        attempts = (
            raw_attempts
            if isinstance(raw_attempts, int)
            and not isinstance(raw_attempts, bool)
            and raw_attempts >= 0
            else 0
        )
        total_attempts = self._advance_poke_count(context, attempts)
        status = event.get('status')
        if status == 'success':
            return True
        if status == 'exhausted':
            self._evaluate_poke(passed=False, attempt=total_attempts)
            raise AirflowSkipException('Skipping task because poke returned False.')
        if status == 'timeout':
            msg = str(
                event.get('message')
                or f'Sensor {self.task_id} timed out after {self.timeout} seconds.'
            )
            if self.soft_fail:
                raise AirflowSkipException(msg)
            raise AirflowSensorTimeout(msg)
        if status == 'error':
            raise AirflowException(
                str(event.get('message') or 'PostgreSQL trigger failed.')
            )
        raise AirflowException(
            f'Unexpected PostgreSQL trigger event status: {status!r}'
        )

    def poke(self, context: Context) -> bool:
        """Execute the sensor check and skip once retries are exhausted."""
        attempt = self._next_poke_count(context)
        return self._evaluate_poke(passed=bool(super().poke(context)), attempt=attempt)
