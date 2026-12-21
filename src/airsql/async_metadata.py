"""Bounded async execution for independent metadata I/O operations.

Provides per-connection and global concurrency limits, non-blocking thread
offloading for synchronous hooks, secret-redacted error reporting, and clean
cancellation/timeout semantics without adding runtime dependencies or eagerly
importing optional SQL or backend packages.
"""

from __future__ import annotations

import asyncio
import concurrent.futures
import contextlib
import contextvars
import functools
import inspect
import math
import time
from collections.abc import Awaitable, Callable, Iterable, Mapping, Sequence
from dataclasses import dataclass, replace
from enum import StrEnum
from types import MappingProxyType
from typing import TYPE_CHECKING, Any, Literal, cast

from airsql._assets import redact_secret_text

if TYPE_CHECKING:
    from airsql.schema import SchemaSpec
    from airsql.table import Table

DEFAULT_MAX_CONCURRENCY_PER_CONN: int = 4
DEFAULT_MAX_THREAD_WORKERS: int = 32

type ErrorMode = Literal['collect', 'fail_fast']


class MetadataErrorMode(StrEnum):
    """Error handling policy for bounded metadata batches."""

    COLLECT = 'collect'
    FAIL_FAST = 'fail_fast'


class MetadataItemStatus(StrEnum):
    """Terminal status for one metadata task."""

    SUCCEEDED = 'succeeded'
    FAILED = 'failed'
    TIMED_OUT = 'timed_out'
    CANCELLED = 'cancelled'


type TableSchemaValue = dict[str, str] | SchemaSpec
type TableSchemaFetcher = Callable[
    [Table],
    Awaitable[Mapping[str, str] | SchemaSpec] | Mapping[str, str] | SchemaSpec,
]
type TableExistsChecker = Callable[[Table], Awaitable[bool] | bool]
type BackendResolver = Callable[[str], Any]

__all__ = [
    'DEFAULT_MAX_CONCURRENCY_PER_CONN',
    'DEFAULT_MAX_THREAD_WORKERS',
    'AsyncMetadataError',
    'BackendResolver',
    'BoundedAsyncConfig',
    'BoundedAsyncMetadataRunner',
    'ErrorMode',
    'MetadataBatchError',
    'MetadataBatchResult',
    'MetadataErrorMode',
    'MetadataItemResult',
    'MetadataItemStatus',
    'MetadataTask',
    'MetadataTimeoutError',
    'RunningEventLoopError',
    'TableExistsChecker',
    'TableSchemaFetcher',
    'TableSchemaValue',
    'check_tables_exist',
    'check_tables_exist_async',
    'is_async_callable',
    'lookup_table_schemas',
    'lookup_table_schemas_async',
    'run_bounded',
    'run_bounded_async',
]


class AsyncMetadataError(RuntimeError):
    """Base exception for bounded async metadata execution errors."""


class RunningEventLoopError(AsyncMetadataError):
    """Raised when a synchronous wrapper is called inside a running event loop."""


class MetadataBatchError(AsyncMetadataError):
    """Raised when one or more metadata tasks fail or do not complete."""

    def __init__(
        self,
        result: MetadataBatchResult[Any],
        first_error: Exception | None = None,
        message: str | None = None,
    ) -> None:
        self.result = result
        self.first_error = first_error
        if message is None:
            message = _format_batch_error_message(result, first_error)
        super().__init__(message)


class MetadataTimeoutError(MetadataBatchError, TimeoutError):
    """Raised in ``fail_fast`` mode when an item or overall timeout expires."""


def _format_batch_error_message(
    result: MetadataBatchResult[Any],
    first_error: Exception | None,
) -> str:
    summary = (
        f'Metadata batch incomplete: {len(result.failed)} failed, '
        f'{len(result.timed_out_items)} timed out, '
        f'{len(result.cancelled)} cancelled out of {len(result.items)} item(s).'
    )
    if first_error is None:
        return summary
    detail = redact_secret_text(str(first_error))
    error_type = type(first_error).__name__
    if detail:
        return f'{summary} First error: {error_type}: {detail}'
    return f'{summary} First error: {error_type}'


def _ensure_no_running_loop(sync_name: str, async_name: str) -> None:
    """Raise ``RunningEventLoopError`` if an asyncio event loop is running."""
    try:
        asyncio.get_running_loop()
    except RuntimeError:
        return
    raise RunningEventLoopError(
        f'{sync_name}() cannot be called from a running event loop; '
        f'await {async_name}() instead.'
    )


def _validate_positive_int(
    name: str,
    value: object,
    *,
    allow_none: bool = False,
) -> None:
    if value is None and allow_none:
        return
    if isinstance(value, bool) or not isinstance(value, int) or value < 1:
        raise ValueError(f'{name} must be an integer >= 1, got {value!r}')


def _validate_positive_timeout(name: str, value: object) -> None:
    if value is None:
        return
    if (
        isinstance(value, bool)
        or not isinstance(value, (int, float))
        or not math.isfinite(value)
        or value <= 0
    ):
        raise ValueError(f'{name} must be a finite number > 0, got {value!r}')


def _normalize_error_mode(mode: ErrorMode | MetadataErrorMode) -> MetadataErrorMode:
    if isinstance(mode, MetadataErrorMode):
        return mode
    if mode in ('collect', 'fail_fast'):
        return MetadataErrorMode(mode)
    raise ValueError(f"on_error must be 'collect' or 'fail_fast', got {mode!r}")


@dataclass(frozen=True, slots=True)
class BoundedAsyncConfig:
    """Concurrency, timeout, and error policy for bounded metadata execution."""

    max_concurrency_per_conn: int = DEFAULT_MAX_CONCURRENCY_PER_CONN
    max_total_concurrency: int | None = None
    per_item_timeout: float | None = None
    overall_timeout: float | None = None
    on_error: ErrorMode | MetadataErrorMode = MetadataErrorMode.COLLECT
    max_thread_workers: int | None = None

    def __post_init__(self) -> None:
        _validate_positive_int(
            'max_concurrency_per_conn',
            self.max_concurrency_per_conn,
        )
        _validate_positive_int(
            'max_total_concurrency',
            self.max_total_concurrency,
            allow_none=True,
        )
        _validate_positive_int(
            'max_thread_workers',
            self.max_thread_workers,
            allow_none=True,
        )
        _validate_positive_timeout('per_item_timeout', self.per_item_timeout)
        _validate_positive_timeout('overall_timeout', self.overall_timeout)
        object.__setattr__(self, 'on_error', _normalize_error_mode(self.on_error))

    def to_dict(self) -> dict[str, Any]:
        """Return a JSON-serializable representation."""
        return {
            'max_concurrency_per_conn': self.max_concurrency_per_conn,
            'max_total_concurrency': self.max_total_concurrency,
            'per_item_timeout': self.per_item_timeout,
            'overall_timeout': self.overall_timeout,
            'on_error': _normalize_error_mode(self.on_error).value,
            'max_thread_workers': self.max_thread_workers,
        }


@dataclass(frozen=True, slots=True)
class MetadataTask[T]:
    """One independent metadata operation scoped to a connection ID."""

    conn_id: str
    operation: Callable[[], Awaitable[T] | T]
    key: str | None = None

    def __post_init__(self) -> None:
        if not isinstance(self.conn_id, str) or not self.conn_id.strip():
            raise ValueError(
                f'conn_id must be a non-empty string, got {self.conn_id!r}'
            )
        if not callable(self.operation):
            raise TypeError('operation must be callable')


@dataclass(frozen=True, slots=True)
class MetadataItemResult[T]:
    """Outcome of a single metadata task."""

    index: int
    key: str
    conn_id: str
    status: MetadataItemStatus
    value: T | None = None
    error: Exception | None = None
    error_type: str | None = None
    error_message: str | None = None
    duration_ms: float = 0.0
    offloaded: bool = False

    @property
    def ok(self) -> bool:
        """Return True when the task succeeded."""
        return self.status is MetadataItemStatus.SUCCEEDED

    def to_dict(self) -> dict[str, Any]:
        """Return a JSON-serializable summary without raw exception objects."""
        return {
            'index': self.index,
            'key': self.key,
            'conn_id': self.conn_id,
            'status': self.status.value,
            'ok': self.ok,
            'has_value': self.value is not None,
            'error_type': self.error_type,
            'error_message': self.error_message,
            'duration_ms': self.duration_ms,
            'offloaded': self.offloaded,
        }


@dataclass(frozen=True, slots=True)
class MetadataBatchResult[T]:
    """Aggregated outcome of a bounded metadata batch in input order."""

    items: tuple[MetadataItemResult[T], ...]
    wall_ms: float
    peak_concurrency_by_conn: Mapping[str, int]
    peak_total_concurrency: int
    max_concurrency_per_conn: int
    max_total_concurrency: int | None
    thread_pool_workers: int = 0
    timed_out: bool = False

    def __post_init__(self) -> None:
        if not isinstance(self.peak_concurrency_by_conn, MappingProxyType):
            object.__setattr__(
                self,
                'peak_concurrency_by_conn',
                MappingProxyType(dict(self.peak_concurrency_by_conn)),
            )

    @property
    def all_succeeded(self) -> bool:
        """Return True when every item succeeded."""
        return all(item.ok for item in self.items)

    @property
    def succeeded(self) -> tuple[MetadataItemResult[T], ...]:
        """Return items that succeeded."""
        return tuple(item for item in self.items if item.ok)

    @property
    def failed(self) -> tuple[MetadataItemResult[T], ...]:
        """Return items that failed with an exception."""
        return tuple(
            item for item in self.items if item.status is MetadataItemStatus.FAILED
        )

    @property
    def timed_out_items(self) -> tuple[MetadataItemResult[T], ...]:
        """Return items that timed out."""
        return tuple(
            item for item in self.items if item.status is MetadataItemStatus.TIMED_OUT
        )

    @property
    def cancelled(self) -> tuple[MetadataItemResult[T], ...]:
        """Return items that were cancelled."""
        return tuple(
            item for item in self.items if item.status is MetadataItemStatus.CANCELLED
        )

    @property
    def errors(self) -> tuple[Exception, ...]:
        """Return non-None exceptions recorded on batch items."""
        return tuple(item.error for item in self.items if item.error is not None)

    def values(self) -> tuple[T, ...]:
        """Return item values in input order or raise ``MetadataBatchError``."""
        for item in self.items:
            if not item.ok:
                raise MetadataBatchError(self, first_error=item.error)
        return tuple(cast('T', item.value) for item in self.items)

    def to_dict(self) -> dict[str, Any]:
        """Return a JSON-serializable representation."""
        return {
            'items': [item.to_dict() for item in self.items],
            'wall_ms': self.wall_ms,
            'peak_concurrency_by_conn': dict(self.peak_concurrency_by_conn),
            'peak_total_concurrency': self.peak_total_concurrency,
            'max_concurrency_per_conn': self.max_concurrency_per_conn,
            'max_total_concurrency': self.max_total_concurrency,
            'thread_pool_workers': self.thread_pool_workers,
            'timed_out': self.timed_out,
            'all_succeeded': self.all_succeeded,
        }


def is_async_callable(fn: Callable[..., Any]) -> bool:
    """Return True when ``fn`` is a coroutine function or async callable object."""
    target: Any = fn
    while isinstance(target, functools.partial):
        target = target.func
    if inspect.iscoroutinefunction(target):
        return True
    if not callable(target):
        return False
    call_attr = getattr(target, '__call__', None)  # noqa: B004
    return inspect.iscoroutinefunction(call_attr)


def _resolve_config(
    *,
    max_concurrency_per_conn: int,
    max_total_concurrency: int | None,
    per_item_timeout: float | None,
    overall_timeout: float | None,
    on_error: ErrorMode | MetadataErrorMode,
    config: BoundedAsyncConfig | None,
) -> BoundedAsyncConfig:
    if config is not None:
        return config
    return BoundedAsyncConfig(
        max_concurrency_per_conn=max_concurrency_per_conn,
        max_total_concurrency=max_total_concurrency,
        per_item_timeout=per_item_timeout,
        overall_timeout=overall_timeout,
        on_error=on_error,
    )


def _compute_thread_workers(
    tasks: Sequence[MetadataTask[Any]],
    cfg: BoundedAsyncConfig,
) -> int:
    sync_counts: dict[str, int] = {}
    for task in tasks:
        if not is_async_callable(task.operation):
            sync_counts[task.conn_id] = sync_counts.get(task.conn_id, 0) + 1
    if not sync_counts:
        return 0
    per_conn_demand = sum(
        min(count, cfg.max_concurrency_per_conn) for count in sync_counts.values()
    )
    if cfg.max_total_concurrency is not None and cfg.max_thread_workers is not None:
        cap = min(cfg.max_total_concurrency, cfg.max_thread_workers)
    elif cfg.max_thread_workers is not None:
        cap = cfg.max_thread_workers
    elif cfg.max_total_concurrency is not None:
        cap = cfg.max_total_concurrency
    else:
        cap = DEFAULT_MAX_THREAD_WORKERS
    return max(1, min(per_conn_demand, cap))


class _ExecutionState[T]:
    """Mutable coordinator state confined to a single event loop."""

    def __init__(
        self,
        tasks: Sequence[MetadataTask[T]],
        cfg: BoundedAsyncConfig,
    ) -> None:
        self.cfg = cfg
        self.conn_semaphores: dict[str, asyncio.Semaphore] = {
            conn_id: asyncio.Semaphore(cfg.max_concurrency_per_conn)
            for conn_id in {task.conn_id for task in tasks}
        }
        self.global_sem: asyncio.Semaphore | None = (
            asyncio.Semaphore(cfg.max_total_concurrency)
            if cfg.max_total_concurrency is not None
            else None
        )
        self.active_by_conn: dict[str, int] = {}
        self.peak_by_conn: dict[str, int] = {}
        self.active_total = 0
        self.peak_total = 0
        self.results: list[MetadataItemResult[T] | None] = [None] * len(tasks)
        self.worker_tasks: list[asyncio.Task[None]] = []
        self.sync_futures: list[concurrent.futures.Future[Any]] = []
        self.abort_mode: str | None = None
        self.timed_out = False
        self.first_error: Exception | None = None

    def enter_active(self, conn_id: str) -> None:
        current_conn = self.active_by_conn.get(conn_id, 0) + 1
        self.active_by_conn[conn_id] = current_conn
        self.peak_by_conn[conn_id] = max(
            self.peak_by_conn.get(conn_id, 0), current_conn
        )
        self.active_total += 1
        self.peak_total = max(self.peak_total, self.active_total)

    def exit_active(self, conn_id: str) -> None:
        self.active_by_conn[conn_id] = max(0, self.active_by_conn.get(conn_id, 0) - 1)
        self.active_total = max(0, self.active_total - 1)

    def maybe_abort_on_error(
        self,
        exc: Exception,
        owner_task: asyncio.Task[None] | None,
    ) -> None:
        if self.cfg.on_error is not MetadataErrorMode.FAIL_FAST:
            return
        if self.first_error is None:
            self.first_error = exc
        if self.abort_mode is None:
            self.abort_mode = 'fail_fast'
        for sibling in self.worker_tasks:
            if sibling is not owner_task and not sibling.done():
                sibling.cancel()


def _close_if_coroutine_cf(fut: concurrent.futures.Future[Any]) -> None:
    if not fut.cancelled() and fut.exception() is None:
        maybe_coro = fut.result()
        if inspect.iscoroutine(maybe_coro):
            maybe_coro.close()


async def _invoke_operation[T](
    task: MetadataTask[T],
    state: _ExecutionState[T],
    executor: concurrent.futures.ThreadPoolExecutor | None,
) -> tuple[T, bool]:
    per_item_timeout = state.cfg.per_item_timeout
    if is_async_callable(task.operation):
        async with asyncio.timeout(per_item_timeout):
            result = await cast('Callable[[], Awaitable[T]]', task.operation)()
            return result, False
    if executor is None:
        raise AsyncMetadataError(
            'ThreadPoolExecutor was not initialized for synchronous task'
        )
    loop = asyncio.get_running_loop()
    deadline = loop.time() + per_item_timeout if per_item_timeout is not None else None
    ctx = contextvars.copy_context()
    cf_future = executor.submit(ctx.run, task.operation)
    state.sync_futures.append(cf_future)
    asyncio_future = asyncio.wrap_future(cf_future, loop=loop)
    try:
        async with asyncio.timeout_at(deadline):
            raw = await asyncio_future
    except BaseException:
        cf_future.add_done_callback(_close_if_coroutine_cf)
        raise
    if inspect.isawaitable(raw):
        try:
            async with asyncio.timeout_at(deadline):
                return await raw, True
        except BaseException:
            if inspect.iscoroutine(raw):
                raw.close()
            raise
    return cast('T', raw), True


def _record_cancelled_item[T](
    state: _ExecutionState[T],
    idx: int,
    task: MetadataTask[T],
    *,
    offloaded: bool,
    started_at: float | None,
) -> None:
    key = task.key if task.key is not None else f'{task.conn_id}:{idx}'
    elapsed_ms = (
        (time.perf_counter() - started_at) * 1000.0 if started_at is not None else 0.0
    )
    if state.abort_mode == 'overall_timeout':
        timeout_exc = TimeoutError(
            f'Overall metadata timeout exceeded after {state.cfg.overall_timeout}s'
        )
        state.results[idx] = MetadataItemResult(
            index=idx,
            key=key,
            conn_id=task.conn_id,
            status=MetadataItemStatus.TIMED_OUT,
            error=timeout_exc,
            error_type=type(timeout_exc).__name__,
            error_message=redact_secret_text(str(timeout_exc)),
            duration_ms=elapsed_ms,
            offloaded=offloaded,
        )
        return
    state.results[idx] = MetadataItemResult(
        index=idx,
        key=key,
        conn_id=task.conn_id,
        status=MetadataItemStatus.CANCELLED,
        duration_ms=elapsed_ms,
        offloaded=offloaded,
    )


def _record_error_item[T](
    state: _ExecutionState[T],
    idx: int,
    task: MetadataTask[T],
    status: MetadataItemStatus,
    exc: Exception,
    *,
    offloaded: bool,
    started_at: float | None,
) -> None:
    key = task.key if task.key is not None else f'{task.conn_id}:{idx}'
    elapsed_ms = (
        (time.perf_counter() - started_at) * 1000.0 if started_at is not None else 0.0
    )
    state.results[idx] = MetadataItemResult(
        index=idx,
        key=key,
        conn_id=task.conn_id,
        status=status,
        error=exc,
        error_type=type(exc).__name__,
        error_message=redact_secret_text(str(exc)),
        duration_ms=elapsed_ms,
        offloaded=offloaded,
    )
    state.maybe_abort_on_error(exc, asyncio.current_task())


async def _run_single_task[T](
    idx: int,
    task: MetadataTask[T],
    state: _ExecutionState[T],
    executor: concurrent.futures.ThreadPoolExecutor | None,
) -> None:
    key = task.key if task.key is not None else f'{task.conn_id}:{idx}'
    offloaded = not is_async_callable(task.operation)
    started_at: float | None = None
    try:
        async with contextlib.AsyncExitStack() as stack:
            await stack.enter_async_context(state.conn_semaphores[task.conn_id])
            if state.global_sem is not None:
                await stack.enter_async_context(state.global_sem)
            if state.abort_mode is not None:
                _record_cancelled_item(
                    state, idx, task, offloaded=offloaded, started_at=None
                )
                return
            state.enter_active(task.conn_id)
            started_at = time.perf_counter()
            try:
                value, offloaded = await _invoke_operation(task, state, executor)
            finally:
                state.exit_active(task.conn_id)
    except asyncio.CancelledError:
        _record_cancelled_item(
            state, idx, task, offloaded=offloaded, started_at=started_at
        )
    except TimeoutError as exc:
        _record_error_item(
            state,
            idx,
            task,
            MetadataItemStatus.TIMED_OUT,
            exc,
            offloaded=offloaded,
            started_at=started_at,
        )
    except Exception as exc:  # noqa: BLE001
        _record_error_item(
            state,
            idx,
            task,
            MetadataItemStatus.FAILED,
            exc,
            offloaded=offloaded,
            started_at=started_at,
        )
    else:
        elapsed_ms = (
            (time.perf_counter() - started_at) * 1000.0
            if started_at is not None
            else 0.0
        )
        state.results[idx] = MetadataItemResult(
            index=idx,
            key=key,
            conn_id=task.conn_id,
            status=MetadataItemStatus.SUCCEEDED,
            value=value,
            duration_ms=elapsed_ms,
            offloaded=offloaded,
        )


async def _cancel_and_drain(tasks: Iterable[asyncio.Task[Any]]) -> None:
    unfinished = [task for task in tasks if not task.done()]
    for task in unfinished:
        task.cancel()
    if unfinished:
        await asyncio.gather(*unfinished, return_exceptions=True)


def _finalize_items[T](
    tasks: Sequence[MetadataTask[T]],
    state: _ExecutionState[T],
) -> tuple[MetadataItemResult[T], ...]:
    finalized: list[MetadataItemResult[T]] = []
    for idx, task in enumerate(tasks):
        existing = state.results[idx]
        if existing is not None:
            finalized.append(existing)
            continue
        key = task.key if task.key is not None else f'{task.conn_id}:{idx}'
        offloaded = not is_async_callable(task.operation)
        if state.abort_mode == 'overall_timeout':
            timeout_exc = TimeoutError(
                f'Overall metadata timeout exceeded after {state.cfg.overall_timeout}s'
            )
            finalized.append(
                MetadataItemResult(
                    index=idx,
                    key=key,
                    conn_id=task.conn_id,
                    status=MetadataItemStatus.TIMED_OUT,
                    error=timeout_exc,
                    error_type=type(timeout_exc).__name__,
                    error_message=redact_secret_text(str(timeout_exc)),
                    offloaded=offloaded,
                )
            )
        else:
            finalized.append(
                MetadataItemResult(
                    index=idx,
                    key=key,
                    conn_id=task.conn_id,
                    status=MetadataItemStatus.CANCELLED,
                    offloaded=offloaded,
                )
            )
    return tuple(finalized)


def _maybe_raise_batch_error[T](
    batch_result: MetadataBatchResult[T],
    state: _ExecutionState[T],
) -> None:
    if state.abort_mode == 'fail_fast' and state.first_error is not None:
        if isinstance(state.first_error, TimeoutError):
            raise MetadataTimeoutError(
                batch_result,
                first_error=state.first_error,
            ) from state.first_error
        raise MetadataBatchError(
            batch_result,
            first_error=state.first_error,
        ) from state.first_error
    if state.timed_out and state.cfg.on_error is MetadataErrorMode.FAIL_FAST:
        first_timeout = state.first_error or next(
            (item.error for item in batch_result.items if item.error is not None),
            TimeoutError(
                f'Overall metadata timeout exceeded after {state.cfg.overall_timeout}s'
            ),
        )
        raise MetadataTimeoutError(
            batch_result,
            first_error=first_timeout,
        ) from first_timeout


async def _drain_after_wait(
    done: Iterable[asyncio.Task[Any]],
    pending: set[asyncio.Task[Any]],
    state: _ExecutionState[Any],
) -> None:
    for task_handle in done:
        if task_handle.cancelled():
            continue
        if (task_exc := task_handle.exception()) is not None:
            if state.abort_mode is None:
                state.abort_mode = 'external_cancel'
            await _cancel_and_drain(state.worker_tasks)
            raise task_exc
    if pending:
        state.timed_out = True
        if state.abort_mode is None:
            state.abort_mode = 'overall_timeout'
        await _cancel_and_drain(pending)


async def run_bounded_async[T](
    tasks: Sequence[MetadataTask[T]],
    *,
    max_concurrency_per_conn: int = DEFAULT_MAX_CONCURRENCY_PER_CONN,
    max_total_concurrency: int | None = None,
    per_item_timeout: float | None = None,
    overall_timeout: float | None = None,
    on_error: ErrorMode | MetadataErrorMode = MetadataErrorMode.COLLECT,
    config: BoundedAsyncConfig | None = None,
) -> MetadataBatchResult[T]:
    """Execute independent metadata tasks with bounded async concurrency."""
    cfg = _resolve_config(
        max_concurrency_per_conn=max_concurrency_per_conn,
        max_total_concurrency=max_total_concurrency,
        per_item_timeout=per_item_timeout,
        overall_timeout=overall_timeout,
        on_error=on_error,
        config=config,
    )
    task_list = list(tasks)
    if not task_list:
        return MetadataBatchResult(
            items=(),
            wall_ms=0.0,
            peak_concurrency_by_conn=MappingProxyType({}),
            peak_total_concurrency=0,
            max_concurrency_per_conn=cfg.max_concurrency_per_conn,
            max_total_concurrency=cfg.max_total_concurrency,
            thread_pool_workers=0,
            timed_out=False,
        )

    thread_workers = _compute_thread_workers(task_list, cfg)
    executor = (
        concurrent.futures.ThreadPoolExecutor(
            max_workers=thread_workers,
            thread_name_prefix='airsql-meta',
        )
        if thread_workers > 0
        else None
    )
    state = _ExecutionState(task_list, cfg)
    wall_start = time.perf_counter()
    try:
        for idx, task in enumerate(task_list):
            state.worker_tasks.append(
                asyncio.create_task(_run_single_task(idx, task, state, executor))
            )
        done, pending = await asyncio.wait(
            state.worker_tasks,
            timeout=cfg.overall_timeout,
            return_when=asyncio.FIRST_EXCEPTION,
        )
        await _drain_after_wait(done, pending, state)
    except asyncio.CancelledError:
        state.abort_mode = 'external_cancel'
        await _cancel_and_drain(state.worker_tasks)
        raise
    except BaseException:
        if state.abort_mode is None:
            state.abort_mode = 'external_cancel'
        await _cancel_and_drain(state.worker_tasks)
        raise
    finally:
        if executor is not None:
            has_stuck = any(not fut.done() for fut in state.sync_futures)
            executor.shutdown(wait=not has_stuck, cancel_futures=True)

    wall_ms = (time.perf_counter() - wall_start) * 1000.0
    batch_result = MetadataBatchResult(
        items=_finalize_items(task_list, state),
        wall_ms=wall_ms,
        peak_concurrency_by_conn=MappingProxyType(dict(state.peak_by_conn)),
        peak_total_concurrency=state.peak_total,
        max_concurrency_per_conn=cfg.max_concurrency_per_conn,
        max_total_concurrency=cfg.max_total_concurrency,
        thread_pool_workers=thread_workers,
        timed_out=state.timed_out,
    )
    _maybe_raise_batch_error(batch_result, state)
    return batch_result


def run_bounded[T](
    tasks: Sequence[MetadataTask[T]],
    *,
    max_concurrency_per_conn: int = DEFAULT_MAX_CONCURRENCY_PER_CONN,
    max_total_concurrency: int | None = None,
    per_item_timeout: float | None = None,
    overall_timeout: float | None = None,
    on_error: ErrorMode | MetadataErrorMode = MetadataErrorMode.COLLECT,
    config: BoundedAsyncConfig | None = None,
) -> MetadataBatchResult[T]:
    """Synchronously run independent metadata tasks with bounded concurrency."""
    _ensure_no_running_loop('run_bounded', 'run_bounded_async')
    return asyncio.run(
        run_bounded_async(
            tasks,
            max_concurrency_per_conn=max_concurrency_per_conn,
            max_total_concurrency=max_total_concurrency,
            per_item_timeout=per_item_timeout,
            overall_timeout=overall_timeout,
            on_error=on_error,
            config=config,
        )
    )


def _default_schema_lookup(
    table: Table,
    *,
    backend_resolver: BackendResolver | None,
    prefer_schema_spec: bool,
) -> TableSchemaValue:
    from airsql.backends import resolve_backend  # noqa: PLC0415

    backend = (
        backend_resolver(table.conn_id)
        if backend_resolver is not None
        else resolve_backend(table.conn_id, location=table.location)
    )
    spec_fn = (
        getattr(backend, 'get_table_schema_spec', None) if prefer_schema_spec else None
    )
    if callable(spec_fn):
        return cast('SchemaSpec', spec_fn(table))
    return dict(backend.get_table_schema(table))


def _normalize_schema_value(value: Mapping[str, str] | SchemaSpec) -> TableSchemaValue:
    if isinstance(value, Mapping) and not isinstance(value, dict):
        return dict(value)
    return cast('TableSchemaValue', value)


def _make_schema_operation(
    table: Table,
    *,
    fetcher: TableSchemaFetcher | None,
    backend_resolver: BackendResolver | None,
    prefer_schema_spec: bool,
) -> Callable[[], Awaitable[TableSchemaValue] | TableSchemaValue]:
    if fetcher is None:
        return functools.partial(
            _default_schema_lookup,
            table,
            backend_resolver=backend_resolver,
            prefer_schema_spec=prefer_schema_spec,
        )
    if is_async_callable(fetcher):

        async def _async_op() -> TableSchemaValue:
            raw = await cast(
                'Callable[[Table], Awaitable[Mapping[str, str] | SchemaSpec]]',
                fetcher,
            )(table)
            return _normalize_schema_value(raw)

        return _async_op

    def _sync_op() -> Awaitable[TableSchemaValue] | TableSchemaValue:
        raw = fetcher(table)
        if inspect.isawaitable(raw):
            return cast('Awaitable[TableSchemaValue]', raw)
        return _normalize_schema_value(raw)

    return _sync_op


def _normalize_schema_batch(
    result: MetadataBatchResult[TableSchemaValue],
) -> MetadataBatchResult[TableSchemaValue]:
    if not any(
        item.ok and isinstance(item.value, Mapping) and not isinstance(item.value, dict)
        for item in result.items
    ):
        return result
    items = tuple(
        replace(item, value=dict(item.value))
        if item.ok
        and isinstance(item.value, Mapping)
        and not isinstance(item.value, dict)
        else item
        for item in result.items
    )
    return replace(result, items=items)


def _default_exists_lookup(
    table: Table,
    *,
    backend_resolver: BackendResolver | None,
) -> bool:
    from airsql.backends import resolve_backend  # noqa: PLC0415

    backend = (
        backend_resolver(table.conn_id)
        if backend_resolver is not None
        else resolve_backend(table.conn_id, location=table.location)
    )
    return bool(backend.table_exists(table))


def _make_exists_operation(
    table: Table,
    *,
    checker: TableExistsChecker | None,
    backend_resolver: BackendResolver | None,
) -> Callable[[], Awaitable[bool] | bool]:
    if checker is None:
        return functools.partial(
            _default_exists_lookup,
            table,
            backend_resolver=backend_resolver,
        )
    if is_async_callable(checker):

        async def _async_op() -> bool:
            return bool(
                await cast('Callable[[Table], Awaitable[bool]]', checker)(table)
            )

        return _async_op

    def _sync_op() -> Awaitable[bool] | bool:
        raw = checker(table)
        if inspect.isawaitable(raw):
            return raw
        return bool(raw)

    return _sync_op


def _normalize_bool_batch(
    result: MetadataBatchResult[bool],
) -> MetadataBatchResult[bool]:
    if not any(item.ok and not isinstance(item.value, bool) for item in result.items):
        return result
    items = tuple(
        replace(item, value=bool(item.value))
        if item.ok and not isinstance(item.value, bool)
        else item
        for item in result.items
    )
    return replace(result, items=items)


async def lookup_table_schemas_async(
    tables: Sequence[Table],
    *,
    fetcher: TableSchemaFetcher | None = None,
    backend_resolver: BackendResolver | None = None,
    prefer_schema_spec: bool = False,
    max_concurrency_per_conn: int = DEFAULT_MAX_CONCURRENCY_PER_CONN,
    max_total_concurrency: int | None = None,
    config: BoundedAsyncConfig | None = None,
) -> MetadataBatchResult[TableSchemaValue]:
    """Fetch schemas for multiple tables concurrently within configured bounds."""
    tasks: list[MetadataTask[TableSchemaValue]] = [
        MetadataTask(
            conn_id=table.conn_id,
            operation=_make_schema_operation(
                table,
                fetcher=fetcher,
                backend_resolver=backend_resolver,
                prefer_schema_spec=prefer_schema_spec,
            ),
            key=f'{table.conn_id}:{table.table_name}',
        )
        for table in tables
    ]
    try:
        result = await run_bounded_async(
            tasks,
            max_concurrency_per_conn=max_concurrency_per_conn,
            max_total_concurrency=max_total_concurrency,
            config=config,
        )
    except MetadataBatchError as exc:
        exc.result = _normalize_schema_batch(exc.result)
        raise
    return _normalize_schema_batch(result)


def lookup_table_schemas(
    tables: Sequence[Table],
    *,
    fetcher: TableSchemaFetcher | None = None,
    backend_resolver: BackendResolver | None = None,
    prefer_schema_spec: bool = False,
    max_concurrency_per_conn: int = DEFAULT_MAX_CONCURRENCY_PER_CONN,
    max_total_concurrency: int | None = None,
    config: BoundedAsyncConfig | None = None,
) -> MetadataBatchResult[TableSchemaValue]:
    """Synchronously fetch schemas for multiple tables with bounded concurrency."""
    _ensure_no_running_loop('lookup_table_schemas', 'lookup_table_schemas_async')
    return asyncio.run(
        lookup_table_schemas_async(
            tables,
            fetcher=fetcher,
            backend_resolver=backend_resolver,
            prefer_schema_spec=prefer_schema_spec,
            max_concurrency_per_conn=max_concurrency_per_conn,
            max_total_concurrency=max_total_concurrency,
            config=config,
        )
    )


async def check_tables_exist_async(
    tables: Sequence[Table],
    *,
    checker: TableExistsChecker | None = None,
    backend_resolver: BackendResolver | None = None,
    max_concurrency_per_conn: int = DEFAULT_MAX_CONCURRENCY_PER_CONN,
    max_total_concurrency: int | None = None,
    config: BoundedAsyncConfig | None = None,
) -> MetadataBatchResult[bool]:
    """Check existence of multiple tables concurrently within configured bounds."""
    tasks: list[MetadataTask[bool]] = [
        MetadataTask(
            conn_id=table.conn_id,
            operation=_make_exists_operation(
                table,
                checker=checker,
                backend_resolver=backend_resolver,
            ),
            key=f'{table.conn_id}:{table.table_name}',
        )
        for table in tables
    ]
    try:
        result = await run_bounded_async(
            tasks,
            max_concurrency_per_conn=max_concurrency_per_conn,
            max_total_concurrency=max_total_concurrency,
            config=config,
        )
    except MetadataBatchError as exc:
        exc.result = _normalize_bool_batch(exc.result)
        raise
    return _normalize_bool_batch(result)


def check_tables_exist(
    tables: Sequence[Table],
    *,
    checker: TableExistsChecker | None = None,
    backend_resolver: BackendResolver | None = None,
    max_concurrency_per_conn: int = DEFAULT_MAX_CONCURRENCY_PER_CONN,
    max_total_concurrency: int | None = None,
    config: BoundedAsyncConfig | None = None,
) -> MetadataBatchResult[bool]:
    """Synchronously check existence of multiple tables with bounded concurrency."""
    _ensure_no_running_loop('check_tables_exist', 'check_tables_exist_async')
    return asyncio.run(
        check_tables_exist_async(
            tables,
            checker=checker,
            backend_resolver=backend_resolver,
            max_concurrency_per_conn=max_concurrency_per_conn,
            max_total_concurrency=max_total_concurrency,
            config=config,
        )
    )


class BoundedAsyncMetadataRunner:
    """Reusable runner binding a :class:`BoundedAsyncConfig` to metadata calls."""

    def __init__(self, config: BoundedAsyncConfig | None = None) -> None:
        self._config = config if config is not None else BoundedAsyncConfig()

    @property
    def config(self) -> BoundedAsyncConfig:
        """Return the runner's bound configuration."""
        return self._config

    async def run_async[T](
        self,
        tasks: Sequence[MetadataTask[T]],
    ) -> MetadataBatchResult[T]:
        """Run generic metadata tasks asynchronously using the bound config."""
        return await run_bounded_async(tasks, config=self._config)

    def run[T](self, tasks: Sequence[MetadataTask[T]]) -> MetadataBatchResult[T]:
        """Run generic metadata tasks synchronously using the bound config."""
        _ensure_no_running_loop(
            'BoundedAsyncMetadataRunner.run',
            'BoundedAsyncMetadataRunner.run_async',
        )
        return asyncio.run(self.run_async(tasks))

    async def lookup_table_schemas_async(
        self,
        tables: Sequence[Table],
        *,
        fetcher: TableSchemaFetcher | None = None,
        backend_resolver: BackendResolver | None = None,
        prefer_schema_spec: bool = False,
    ) -> MetadataBatchResult[TableSchemaValue]:
        """Fetch table schemas asynchronously using the bound config."""
        return await lookup_table_schemas_async(
            tables,
            fetcher=fetcher,
            backend_resolver=backend_resolver,
            prefer_schema_spec=prefer_schema_spec,
            config=self._config,
        )

    def lookup_table_schemas(
        self,
        tables: Sequence[Table],
        *,
        fetcher: TableSchemaFetcher | None = None,
        backend_resolver: BackendResolver | None = None,
        prefer_schema_spec: bool = False,
    ) -> MetadataBatchResult[TableSchemaValue]:
        """Fetch table schemas synchronously using the bound config."""
        _ensure_no_running_loop(
            'BoundedAsyncMetadataRunner.lookup_table_schemas',
            'BoundedAsyncMetadataRunner.lookup_table_schemas_async',
        )
        return asyncio.run(
            self.lookup_table_schemas_async(
                tables,
                fetcher=fetcher,
                backend_resolver=backend_resolver,
                prefer_schema_spec=prefer_schema_spec,
            )
        )

    async def check_tables_exist_async(
        self,
        tables: Sequence[Table],
        *,
        checker: TableExistsChecker | None = None,
        backend_resolver: BackendResolver | None = None,
    ) -> MetadataBatchResult[bool]:
        """Check table existence asynchronously using the bound config."""
        return await check_tables_exist_async(
            tables,
            checker=checker,
            backend_resolver=backend_resolver,
            config=self._config,
        )

    def check_tables_exist(
        self,
        tables: Sequence[Table],
        *,
        checker: TableExistsChecker | None = None,
        backend_resolver: BackendResolver | None = None,
    ) -> MetadataBatchResult[bool]:
        """Check table existence synchronously using the bound config."""
        _ensure_no_running_loop(
            'BoundedAsyncMetadataRunner.check_tables_exist',
            'BoundedAsyncMetadataRunner.check_tables_exist_async',
        )
        return asyncio.run(
            self.check_tables_exist_async(
                tables,
                checker=checker,
                backend_resolver=backend_resolver,
            )
        )
