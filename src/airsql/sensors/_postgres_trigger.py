"""Async trigger for non-blocking PostgreSQL readiness polling."""

from __future__ import annotations

import asyncio
import contextlib
import time
from collections.abc import Mapping
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Any, LiteralString, cast

from airflow.sdk import timezone
from airflow.sdk.bases.hook import BaseHook
from airflow.triggers.base import BaseTrigger, TriggerEvent

from airsql._extras import require_attr, require_module

if TYPE_CHECKING:
    from collections.abc import AsyncIterator, Sequence

_NO_ROWS_MESSAGE = 'No rows returned, raising as per fail_on_empty flag'
_IGNORED_EXTRA_OPTIONS: frozenset[str] = frozenset({
    'sqlalchemy_query',
    'iam',
    'sqlalchemy_scheme',
    'azure_conn_id',
    'workgroup-name',
    'redshift',
    'aws_conn_id',
    'cluster-identifier',
    'cursor',
    'redshift-serverless',
    'autocommit',
    'row_factory',
    'cursor_factory',
    'context',
})
_CANCEL_TIMEOUT_SECONDS = 2.0


class _EmptyResultError(Exception):
    """Raised when fail_on_empty is set and the query returns no rows."""


def _redact_secrets(message: str, secrets: Sequence[str]) -> str:
    for secret in sorted(secrets, key=len, reverse=True):
        if secret:
            message = message.replace(secret, '***')
    return message


def _parse_deadline(deadline_iso: str | None) -> datetime | None:
    if deadline_iso is None:
        return None
    parsed = datetime.fromisoformat(deadline_iso)
    if parsed.tzinfo is None:
        return parsed.replace(tzinfo=UTC)
    return parsed


def _resolve_iam_credentials(conn_id: str, conn: Any) -> tuple[Any, Any, Any]:  # noqa: ANN401
    hook_cls = require_attr(
        'airflow.providers.postgres.hooks.postgres',
        'PostgresHook',
        extra='postgres',
        package='apache-airflow-providers-postgres',
        feature='PostgresSqlSensorTrigger (IAM)',
    )
    hook = hook_cls(postgres_conn_id=conn_id)
    return hook.get_iam_token(conn)


class PostgresSqlSensorTrigger(BaseTrigger):
    """Poll a PostgreSQL connection asynchronously until the query is truthy.

    Uses ``psycopg.AsyncConnection`` on the triggerer event loop so no worker
    slot is blocked while waiting. Each poll opens a short-lived connection,
    executes the query, rolls it back (never commits), and closes the
    connection immediately, so transactions and sessions never span polls.
    ``serialize()`` carries only query configuration identifiers and never
    passwords, URIs, DSNs, IAM tokens, or connection extras containing
    secrets.
    """

    def __init__(
        self,
        sql: str,
        conn_id: str,
        *,
        poke_interval: float = 60.0,
        parameters: Mapping[str, Any] | Sequence[Any] | None = None,
        hook_params: Mapping[str, Any] | None = None,
        fail_on_empty: bool = False,
        deadline_iso: str | None = None,
        max_checks: int | None = None,
    ) -> None:
        super().__init__()
        self.sql = sql
        self.conn_id = conn_id
        self.poke_interval = max(0.0, float(poke_interval))
        self.parameters = parameters
        self.hook_params = dict(hook_params) if hook_params is not None else None
        self.fail_on_empty = fail_on_empty
        self.deadline_iso = deadline_iso
        self.max_checks = max_checks

    def serialize(self) -> tuple[str, dict[str, Any]]:
        """Serialize the trigger without exposing any connection secrets."""
        parameters = self.parameters
        if isinstance(parameters, tuple):
            parameters = list(parameters)
        return (
            'airsql.sensors._postgres_trigger.PostgresSqlSensorTrigger',
            {
                'sql': self.sql,
                'conn_id': self.conn_id,
                'poke_interval': self.poke_interval,
                'parameters': parameters,
                'hook_params': self.hook_params,
                'fail_on_empty': self.fail_on_empty,
                'deadline_iso': self.deadline_iso,
                'max_checks': self.max_checks,
            },
        )

    async def _build_conn_args(self) -> tuple[dict[str, Any], tuple[str, ...]]:
        conn = await BaseHook.aget_connection(self.conn_id)
        raw_extra = conn.extra_dejson
        extra: Mapping[str, Any] = raw_extra if isinstance(raw_extra, Mapping) else {}
        user, password, port = conn.login, conn.password, conn.port
        if extra.get('iam', False):
            user, password, port = await asyncio.to_thread(
                _resolve_iam_credentials, self.conn_id, conn
            )
        dbname: Any = None
        if self.hook_params is not None:
            dbname = self.hook_params.get('database') or self.hook_params.get('schema')
        if not dbname:
            dbname = conn.schema
        conn_args: dict[str, Any] = {
            key: value
            for key, value in (
                ('host', conn.host),
                ('user', user),
                ('password', password),
                ('dbname', dbname),
                ('port', port),
            )
            if value is not None
        }
        if self.hook_params is not None and self.hook_params.get('options') is not None:
            conn_args['options'] = self.hook_params['options']
        conn_args.update({
            key: value
            for key, value in extra.items()
            if key not in _IGNORED_EXTRA_OPTIONS
        })
        secrets = tuple(
            dict.fromkeys(
                secret
                for secret in (
                    password,
                    conn_args.get('password'),
                    conn_args.get('sslpassword'),
                )
                if isinstance(secret, str) and secret
            )
        )
        return conn_args, secrets

    async def _run_query(self, conn: Any) -> Any:  # noqa: ANN401
        async with conn.cursor() as cur:
            query = cast('LiteralString', self.sql)
            if self.parameters is not None:
                await cur.execute(query, self.parameters)
            else:
                await cur.execute(query)
            row = await cur.fetchone() if cur.description else None
        await conn.rollback()
        return row

    async def _check_once(self, secret_box: list[str]) -> bool:
        conn_args, secrets = await self._build_conn_args()
        for secret in secrets:
            if secret not in secret_box:
                secret_box.append(secret)
        psycopg = require_module(
            'psycopg',
            extra='postgres',
            package='psycopg',
            feature='PostgresSqlSensorTrigger',
        )
        conn = await psycopg.AsyncConnection.connect(**conn_args, autocommit=False)
        try:
            row = await self._run_query(conn)
        except asyncio.CancelledError:
            with contextlib.suppress(Exception):
                await asyncio.wait_for(
                    conn.cancel_safe(timeout=_CANCEL_TIMEOUT_SECONDS),
                    timeout=_CANCEL_TIMEOUT_SECONDS + 0.5,
                )
            raise
        finally:
            if not conn.closed:
                with contextlib.suppress(Exception):
                    await asyncio.wait_for(
                        conn.close(), timeout=_CANCEL_TIMEOUT_SECONDS
                    )
        if row is None:
            if self.fail_on_empty:
                raise _EmptyResultError(_NO_ROWS_MESSAGE)
            return False
        return bool(row[0])

    def _timeout_event(self, attempts: int) -> TriggerEvent:
        return TriggerEvent({
            'status': 'timeout',
            'attempts': attempts,
            'message': (
                f'PostgreSQL sensor timed out after deadline {self.deadline_iso}.'
            ),
        })

    def _deadline_remaining(self, deadline: datetime | None) -> float | None:
        if deadline is None:
            return None
        return (deadline - timezone.utcnow()).total_seconds()

    def _sleep_seconds(self, deadline: datetime | None) -> float | None:
        if deadline is None:
            return self.poke_interval
        remaining = (deadline - timezone.utcnow()).total_seconds()
        if remaining <= 0:
            return None
        return min(self.poke_interval, remaining)

    async def _poll_loop(
        self,
        deadline: datetime | None,
        secret_box: list[str],
        attempts_box: list[int],
    ) -> TriggerEvent:
        while True:
            remaining = self._deadline_remaining(deadline)
            if remaining is not None and remaining <= 0:
                return self._timeout_event(attempts_box[0])
            attempts_box[0] += 1
            if remaining is None:
                passed = await self._check_once(secret_box)
            else:
                t0 = time.monotonic()
                try:
                    passed = await asyncio.wait_for(
                        self._check_once(secret_box), timeout=remaining
                    )
                except TimeoutError:
                    after_remaining = self._deadline_remaining(deadline)
                    if (after_remaining is not None and after_remaining <= 0) or (
                        time.monotonic() - t0 >= remaining - 0.05
                    ):
                        return self._timeout_event(attempts_box[0])
                    raise
            if passed:
                return TriggerEvent({'status': 'success', 'attempts': attempts_box[0]})
            if self.max_checks is not None and attempts_box[0] >= self.max_checks:
                return TriggerEvent({
                    'status': 'exhausted',
                    'attempts': attempts_box[0],
                })
            sleep_for = self._sleep_seconds(deadline)
            if sleep_for is None:
                return self._timeout_event(attempts_box[0])
            await asyncio.sleep(sleep_for)

    async def run(self) -> AsyncIterator[TriggerEvent]:
        """Yield success, exhaustion, timeout, or error events."""
        deadline = _parse_deadline(self.deadline_iso)
        attempts_box = [0]
        last_secret: list[str] = []
        try:
            yield await self._poll_loop(deadline, last_secret, attempts_box)
        except asyncio.CancelledError:
            raise
        except _EmptyResultError as exc:
            yield TriggerEvent({
                'status': 'error',
                'error_type': 'EmptyResult',
                'attempts': attempts_box[0],
                'message': str(exc),
            })
        except Exception as exc:  # noqa: BLE001
            safe_msg = _redact_secrets(str(exc), last_secret)
            self.log.error(  # noqa: TRY400 - no traceback: it may contain secrets
                'PostgreSQL sensor check failed on attempt %s: %s',
                attempts_box[0],
                safe_msg,
            )
            yield TriggerEvent({
                'status': 'error',
                'error_type': type(exc).__name__,
                'attempts': attempts_box[0],
                'message': safe_msg,
            })


__all__ = ['PostgresSqlSensorTrigger']
