"""Tests for bounded async metadata I/O execution (AirSQL #72)."""

from __future__ import annotations

import asyncio
import contextvars
import functools
import gc
import json
import subprocess
import sys
import threading
import time
import warnings
from collections.abc import Iterator, Mapping
from types import MappingProxyType

import pytest

from airsql.analysis import (
    NormalizedSchemaCatalog,
    UnsupportedDialectError,
    analyze_sql,
    resolve_schema_catalog,
    resolve_schema_catalog_async,
)
from airsql.async_metadata import (
    DEFAULT_MAX_THREAD_WORKERS,
    BoundedAsyncConfig,
    BoundedAsyncMetadataRunner,
    MetadataBatchError,
    MetadataErrorMode,
    MetadataItemStatus,
    MetadataTask,
    MetadataTimeoutError,
    RunningEventLoopError,
    check_tables_exist,
    check_tables_exist_async,
    is_async_callable,
    lookup_table_schemas,
    lookup_table_schemas_async,
    run_bounded,
    run_bounded_async,
)
from airsql.schema import CanonicalType, ColumnSpec, SchemaSpec
from airsql.table import Table
from benchmarks.async_metadata_benchmark import render_markdown_summary, run_benchmark


class _CustomFatalBaseException(BaseException):
    """Non-Exception BaseException used to verify clean propagation."""


class _CustomReadOnlyMapping(Mapping[str, str]):
    """Minimal Mapping subclass (not a dict) for normalization tests."""

    def __init__(self, data: dict[str, str]) -> None:
        self._data = dict(data)

    def __getitem__(self, key: str) -> str:
        return self._data[key]

    def __iter__(self) -> Iterator[str]:
        return iter(self._data)

    def __len__(self) -> int:
        return len(self._data)


class _AsyncCallableObject:
    """Callable instance with an async ``__call__`` method."""

    async def __call__(self) -> str:
        await asyncio.sleep(0)
        return 'async-obj'


class _SyncCallableObject:
    """Callable instance with a synchronous ``__call__`` method."""

    def __call__(self) -> str:
        return 'sync-obj'


def _schema_spec(name: str, raw_type: str = 'TEXT') -> SchemaSpec:
    return SchemaSpec(
        columns=(
            ColumnSpec(
                name=name,
                raw_type=raw_type,
                canonical_type=CanonicalType.STRING,
            ),
        ),
        dialect='postgres',
    )


# ---------------------------------------------------------------------------
# 1. Config & MetadataTask validation
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    ('field_name', 'bad_value'),
    [
        ('max_concurrency_per_conn', 0),
        ('max_concurrency_per_conn', -2),
        ('max_concurrency_per_conn', True),
        ('max_concurrency_per_conn', False),
        ('max_concurrency_per_conn', 1.5),
        ('max_concurrency_per_conn', '2'),
        ('max_total_concurrency', 0),
        ('max_total_concurrency', -1),
        ('max_total_concurrency', True),
        ('max_total_concurrency', False),
        ('max_total_concurrency', 2.0),
        ('max_thread_workers', 0),
        ('max_thread_workers', -3),
        ('max_thread_workers', True),
        ('max_thread_workers', 4.5),
    ],
)
def test_config_rejects_invalid_int_fields(field_name, bad_value):
    with pytest.raises(ValueError, match=field_name):
        BoundedAsyncConfig(**{field_name: bad_value})


@pytest.mark.parametrize('field_name', ['per_item_timeout', 'overall_timeout'])
@pytest.mark.parametrize(
    'bad_value',
    [0, 0.0, -0.5, True, False, float('nan'), float('inf'), float('-inf'), '1.0'],
)
def test_config_rejects_invalid_timeouts(field_name, bad_value):
    with pytest.raises(ValueError, match=field_name):
        BoundedAsyncConfig(**{field_name: bad_value})


@pytest.mark.parametrize('bad_mode', ['ignore', 'raise', '', 'COLLECT'])
def test_config_rejects_invalid_on_error(bad_mode):
    with pytest.raises(ValueError, match='on_error'):
        BoundedAsyncConfig(on_error=bad_mode)


def test_config_normalizes_error_mode_and_to_dict_json_safe():
    cfg_collect = BoundedAsyncConfig(on_error='collect')
    cfg_fail = BoundedAsyncConfig(
        max_concurrency_per_conn=2,
        max_total_concurrency=5,
        per_item_timeout=1.25,
        overall_timeout=5.0,
        on_error=MetadataErrorMode.FAIL_FAST,
        max_thread_workers=8,
    )
    assert cfg_collect.on_error is MetadataErrorMode.COLLECT
    assert cfg_fail.on_error is MetadataErrorMode.FAIL_FAST

    payload = cfg_fail.to_dict()
    encoded = json.dumps(payload)
    decoded = json.loads(encoded)
    assert decoded == {
        'max_concurrency_per_conn': 2,
        'max_total_concurrency': 5,
        'per_item_timeout': 1.25,
        'overall_timeout': 5.0,
        'on_error': 'fail_fast',
        'max_thread_workers': 8,
    }


@pytest.mark.parametrize('bad_conn_id', ['', '   ', '\t\n', 123, None])
def test_metadata_task_rejects_invalid_conn_id(bad_conn_id):
    with pytest.raises(ValueError, match='conn_id'):
        MetadataTask(conn_id=bad_conn_id, operation=lambda: 1)


@pytest.mark.parametrize('bad_op', [None, 42, 'not_callable', {}])
def test_metadata_task_rejects_non_callable_operation(bad_op):
    with pytest.raises(TypeError, match='callable'):
        MetadataTask(conn_id='pg_main', operation=bad_op)


# ---------------------------------------------------------------------------
# 2. Empty batch behavior
# ---------------------------------------------------------------------------


def test_empty_batches():
    async def _run():
        r_generic = await run_bounded_async([])
        r_schemas = await lookup_table_schemas_async([])
        return r_generic, r_schemas

    r_generic, r_schemas = asyncio.run(_run())
    r_sync_generic = run_bounded([])
    r_exists = check_tables_exist([])

    for res in (r_generic, r_schemas, r_sync_generic, r_exists):
        assert res.items == ()
        assert res.all_succeeded is True
        assert res.succeeded == ()
        assert res.failed == ()
        assert res.timed_out_items == ()
        assert res.cancelled == ()
        assert res.errors == ()
        assert res.values() == ()
        assert res.peak_total_concurrency == 0
        assert dict(res.peak_concurrency_by_conn) == {}
        assert res.thread_pool_workers == 0
        assert res.timed_out is False
        assert json.loads(json.dumps(res.to_dict()))['items'] == []


# ---------------------------------------------------------------------------
# 3. Strict input ordering under scrambled completion latencies
# ---------------------------------------------------------------------------


def test_input_order_preserved_native_async():
    delays = [0.05, 0.01, 0.04, 0.0, 0.03, 0.02]

    def _make_op(idx: int, delay: float):
        async def _op() -> int:
            await asyncio.sleep(delay)
            return idx

        return _op

    tasks = [
        MetadataTask(
            conn_id=f'conn_{idx % 2}',
            operation=_make_op(idx, delay),
            key=f'k{idx}',
        )
        for idx, delay in enumerate(delays)
    ]

    result = asyncio.run(run_bounded_async(tasks, max_concurrency_per_conn=3))
    assert result.all_succeeded is True
    assert [item.index for item in result.items] == list(range(len(delays)))
    assert [item.key for item in result.items] == [f'k{i}' for i in range(len(delays))]
    assert result.values() == tuple(range(len(delays)))


def test_input_order_preserved_offloaded_sync():
    delays = [0.05, 0.005, 0.035, 0.015, 0.045, 0.0]

    def _make_op(idx: int, delay: float):
        def _op() -> int:
            time.sleep(delay)
            return idx

        return _op

    tasks = [
        MetadataTask(
            conn_id=f'conn_{idx % 3}',
            operation=_make_op(idx, delay),
            key=f'sync_{idx}',
        )
        for idx, delay in enumerate(delays)
    ]

    result = asyncio.run(
        run_bounded_async(tasks, max_concurrency_per_conn=2, max_total_concurrency=4)
    )
    assert result.all_succeeded is True
    assert all(item.offloaded for item in result.items)
    assert [item.index for item in result.items] == list(range(len(delays)))
    assert [item.key for item in result.items] == [
        f'sync_{i}' for i in range(len(delays))
    ]
    assert result.values() == tuple(range(len(delays)))


# ---------------------------------------------------------------------------
# 4. Per-conn_id concurrency cap enforcement
# ---------------------------------------------------------------------------


def test_per_conn_cap_native_async():
    active: dict[str, int] = {}
    peaks: dict[str, int] = {}

    def _make_op(conn_id: str, idx: int):
        async def _op() -> int:
            cur = active.get(conn_id, 0) + 1
            active[conn_id] = cur
            peaks[conn_id] = max(peaks.get(conn_id, 0), cur)
            try:
                await asyncio.sleep(0.025)
                return idx
            finally:
                active[conn_id] -= 1

        return _op

    tasks = [
        MetadataTask(conn_id='pg_a', operation=_make_op('pg_a', i)) for i in range(6)
    ] + [
        MetadataTask(conn_id='pg_b', operation=_make_op('pg_b', 10 + i))
        for i in range(6)
    ]

    result = asyncio.run(run_bounded_async(tasks, max_concurrency_per_conn=2))
    assert result.all_succeeded is True
    assert peaks == {'pg_a': 2, 'pg_b': 2}
    assert dict(result.peak_concurrency_by_conn) == {'pg_a': 2, 'pg_b': 2}
    assert result.peak_total_concurrency == 4
    assert result.thread_pool_workers == 0


def test_per_conn_cap_offloaded_sync():
    lock = threading.Lock()
    active: dict[str, int] = {}
    peaks: dict[str, int] = {}

    def _make_op(conn_id: str, idx: int):
        def _op() -> int:
            with lock:
                cur = active.get(conn_id, 0) + 1
                active[conn_id] = cur
                peaks[conn_id] = max(peaks.get(conn_id, 0), cur)
            try:
                time.sleep(0.03)
                return idx
            finally:
                with lock:
                    active[conn_id] -= 1

        return _op

    tasks = [
        MetadataTask(conn_id='pg_a', operation=_make_op('pg_a', i)) for i in range(5)
    ] + [
        MetadataTask(conn_id='bq_b', operation=_make_op('bq_b', 10 + i))
        for i in range(5)
    ]

    result = asyncio.run(run_bounded_async(tasks, max_concurrency_per_conn=2))
    assert result.all_succeeded is True
    assert peaks == {'pg_a': 2, 'bq_b': 2}
    assert dict(result.peak_concurrency_by_conn) == {'pg_a': 2, 'bq_b': 2}
    assert result.peak_total_concurrency <= 4


# ---------------------------------------------------------------------------
# 5. Global concurrency cap & anti-starvation semaphore ordering
# ---------------------------------------------------------------------------


def test_global_concurrency_cap_async_and_sync():
    async_active = 0
    async_peak = 0

    def _make_async(idx: int):
        async def _op() -> int:
            nonlocal async_active, async_peak
            async_active += 1
            async_peak = max(async_peak, async_active)
            try:
                await asyncio.sleep(0.025)
                return idx
            finally:
                async_active -= 1

        return _op

    async_tasks = [
        MetadataTask(conn_id=f'c{i % 3}', operation=_make_async(i)) for i in range(9)
    ]
    res_async = asyncio.run(
        run_bounded_async(
            async_tasks, max_concurrency_per_conn=3, max_total_concurrency=2
        )
    )
    assert res_async.all_succeeded is True
    assert async_peak == 2
    assert res_async.peak_total_concurrency == 2

    lock = threading.Lock()
    sync_active = 0
    sync_peak = 0

    def _make_sync(idx: int):
        def _op() -> int:
            nonlocal sync_active, sync_peak
            with lock:
                sync_active += 1
                sync_peak = max(sync_peak, sync_active)
            try:
                time.sleep(0.025)
                return idx
            finally:
                with lock:
                    sync_active -= 1

        return _op

    sync_tasks = [
        MetadataTask(conn_id=f'c{i % 3}', operation=_make_sync(i)) for i in range(9)
    ]
    res_sync = asyncio.run(
        run_bounded_async(
            sync_tasks, max_concurrency_per_conn=3, max_total_concurrency=2
        )
    )
    assert res_sync.all_succeeded is True
    assert sync_peak == 2
    assert res_sync.peak_total_concurrency == 2
    assert res_sync.thread_pool_workers == 2


def test_anti_starvation_semaphore_ordering():
    """conn_b queued behind slow conn_a tasks must run concurrently with conn_a."""

    async def _run():
        conn_a_running = asyncio.Event()
        conn_b_overlapped = False
        active_conn_a = 0

        def _make_a(idx: int):
            async def _op() -> str:
                nonlocal active_conn_a
                active_conn_a += 1
                conn_a_running.set()
                try:
                    await asyncio.sleep(0.045)
                    return f'a{idx}'
                finally:
                    active_conn_a -= 1

            return _op

        def _make_b(idx: int):
            async def _op() -> str:
                nonlocal conn_b_overlapped
                if active_conn_a > 0:
                    conn_b_overlapped = True
                await asyncio.sleep(0.02)
                return f'b{idx}'

            return _op

        tasks = [
            MetadataTask(conn_id='conn_a', operation=_make_a(i)) for i in range(4)
        ] + [MetadataTask(conn_id='conn_b', operation=_make_b(i)) for i in range(2)]
        res = await run_bounded_async(
            tasks,
            max_concurrency_per_conn=1,
            max_total_concurrency=2,
        )
        return res, conn_a_running.is_set(), conn_b_overlapped

    res, a_ran, overlapped = asyncio.run(_run())
    assert res.all_succeeded is True
    assert a_ran is True
    assert overlapped is True
    assert res.peak_total_concurrency == 2
    assert dict(res.peak_concurrency_by_conn) == {'conn_a': 1, 'conn_b': 1}


# ---------------------------------------------------------------------------
# 6. Non-blocking event loop, async detection, mixed batch, ContextVar, workers
# ---------------------------------------------------------------------------


def test_blocking_sync_hooks_keep_event_loop_responsive():
    async def _run():
        stop = asyncio.Event()
        ticks = 0
        max_lag_ms = 0.0
        loop = asyncio.get_running_loop()

        async def _heartbeat():
            nonlocal ticks, max_lag_ms
            while not stop.is_set():
                expected = loop.time() + 0.005
                await asyncio.sleep(0.005)
                lag_ms = max(0.0, (loop.time() - expected) * 1000.0)
                ticks += 1
                max_lag_ms = max(max_lag_ms, lag_ms)

        def _slow_sync(val: int) -> int:
            time.sleep(0.06)
            return val

        tasks = [
            MetadataTask(conn_id=f'conn_{i % 2}', operation=lambda v=i: _slow_sync(v))
            for i in range(6)
        ]
        hb = asyncio.create_task(_heartbeat())
        try:
            res = await run_bounded_async(tasks, max_concurrency_per_conn=2)
        finally:
            stop.set()
            await hb
        return res, ticks, max_lag_ms

    res, ticks, max_lag_ms = asyncio.run(_run())
    assert res.all_succeeded is True
    assert all(item.offloaded for item in res.items)
    assert res.thread_pool_workers == 4
    assert ticks >= 5
    assert max_lag_ms < 45.0


def test_is_async_callable_and_mixed_batch():
    async def _async_fn(val: int) -> int:
        await asyncio.sleep(0)
        return val

    def _sync_fn(val: int) -> int:
        return val

    async_partial = functools.partial(_async_fn, 7)
    sync_partial = functools.partial(_sync_fn, 8)
    async_obj = _AsyncCallableObject()
    sync_obj = _SyncCallableObject()

    assert is_async_callable(_async_fn) is True
    assert is_async_callable(async_partial) is True
    assert is_async_callable(async_obj) is True
    assert is_async_callable(_sync_fn) is False
    assert is_async_callable(sync_partial) is False
    assert is_async_callable(sync_obj) is False
    assert is_async_callable(lambda: 1) is False

    def _sync_returning_coro():
        async def _inner() -> str:
            await asyncio.sleep(0)
            return 'from-coro-factory'

        return _inner()

    tasks = [
        MetadataTask(conn_id='c1', operation=async_partial, key='async_partial'),
        MetadataTask(conn_id='c1', operation=async_obj, key='async_obj'),
        MetadataTask(conn_id='c2', operation=sync_partial, key='sync_partial'),
        MetadataTask(conn_id='c2', operation=sync_obj, key='sync_obj'),
        MetadataTask(conn_id='c3', operation=_sync_returning_coro, key='coro_factory'),
    ]
    res = asyncio.run(run_bounded_async(tasks, max_concurrency_per_conn=2))
    assert res.all_succeeded is True
    assert res.values() == (7, 'async-obj', 8, 'sync-obj', 'from-coro-factory')
    offloaded_by_key = {item.key: item.offloaded for item in res.items}
    assert offloaded_by_key == {
        'async_partial': False,
        'async_obj': False,
        'sync_partial': True,
        'sync_obj': True,
        'coro_factory': True,
    }
    assert res.thread_pool_workers == 3


def test_explicit_max_thread_workers_above_default_honored():
    requested = DEFAULT_MAX_THREAD_WORKERS + 4
    tasks = [
        MetadataTask(conn_id=f'conn_{i}', operation=lambda v=i: v)
        for i in range(requested)
    ]
    cfg = BoundedAsyncConfig(
        max_concurrency_per_conn=1,
        max_total_concurrency=None,
        max_thread_workers=requested,
    )
    res = asyncio.run(run_bounded_async(tasks, config=cfg))
    assert res.all_succeeded is True
    assert res.thread_pool_workers == requested
    assert res.thread_pool_workers > DEFAULT_MAX_THREAD_WORKERS


def test_contextvars_propagate_to_offloaded_sync_hooks():
    request_id: contextvars.ContextVar[str] = contextvars.ContextVar(
        'request_id', default='unset'
    )

    def _read_ctx() -> str:
        return request_id.get()

    token = request_id.set('trace-abc-123')
    try:
        tasks = [
            MetadataTask(conn_id=f'c{i}', operation=_read_ctx, key=f'k{i}')
            for i in range(3)
        ]
        res = asyncio.run(run_bounded_async(tasks, max_concurrency_per_conn=2))
    finally:
        request_id.reset(token)

    assert res.all_succeeded is True
    assert all(item.offloaded for item in res.items)
    assert res.values() == ('trace-abc-123', 'trace-abc-123', 'trace-abc-123')


# ---------------------------------------------------------------------------
# 7. Partial failures: collect & fail_fast + secret redaction
# ---------------------------------------------------------------------------


def test_collect_mode_partial_failures_and_secret_redaction():
    err_pw = RuntimeError('db connect failed password=supersecret')
    err_tok = ValueError('auth rejected Bearer tok_secret')

    async def _ok(val: str) -> str:
        await asyncio.sleep(0.01)
        return val

    async def _fail(exc: Exception) -> str:
        await asyncio.sleep(0.005)
        raise exc

    tasks = [
        MetadataTask(conn_id='c1', operation=lambda: _ok('first'), key='k0'),
        MetadataTask(conn_id='c1', operation=lambda: _fail(err_pw), key='k1'),
        MetadataTask(conn_id='c2', operation=lambda: _ok('third'), key='k2'),
        MetadataTask(conn_id='c2', operation=lambda: _fail(err_tok), key='k3'),
    ]

    res = asyncio.run(run_bounded_async(tasks, on_error='collect'))
    assert res.all_succeeded is False
    assert [item.key for item in res.items] == ['k0', 'k1', 'k2', 'k3']
    assert [item.key for item in res.succeeded] == ['k0', 'k2']
    assert [item.key for item in res.failed] == ['k1', 'k3']
    assert isinstance(res.errors, tuple)
    assert res.errors == (err_pw, err_tok)

    with pytest.raises(MetadataBatchError) as exc_info:
        res.values()
    assert exc_info.value.result is res
    assert exc_info.value.first_error is err_pw
    assert 'supersecret' not in str(exc_info.value)
    assert 'tok_secret' not in str(exc_info.value)

    serialized = json.dumps(res.to_dict())
    assert 'supersecret' not in serialized
    assert 'tok_secret' not in serialized
    decoded = json.loads(serialized)
    assert decoded['all_succeeded'] is False
    assert decoded['items'][1]['status'] == MetadataItemStatus.FAILED.value


def test_fail_fast_cancels_siblings_and_leaves_no_dangling_tasks():
    boom = RuntimeError('boom-fail-fast')

    async def _run():
        started_slow = asyncio.Event()

        async def _fast_fail() -> str:
            await asyncio.sleep(0.01)
            raise boom

        async def _slow_ok() -> str:
            started_slow.set()
            await asyncio.sleep(1.0)
            return 'late'

        async def _queued_unstarted() -> str:
            await asyncio.sleep(0.5)
            return 'queued'

        tasks = [
            MetadataTask(conn_id='c1', operation=_slow_ok, key='slow'),
            MetadataTask(conn_id='c1', operation=_queued_unstarted, key='queued'),
            MetadataTask(conn_id='c2', operation=_fast_fail, key='boom'),
        ]
        caught: MetadataBatchError | None = None
        try:
            await run_bounded_async(
                tasks,
                max_concurrency_per_conn=1,
                on_error='fail_fast',
            )
        except MetadataBatchError as exc:
            caught = exc
        await asyncio.sleep(0)
        dangling = [t for t in asyncio.all_tasks() if t is not asyncio.current_task()]
        return caught, started_slow.is_set(), dangling

    caught, slow_started, dangling = asyncio.run(_run())
    assert caught is not None
    assert caught.__cause__ is boom
    assert caught.first_error is boom
    assert slow_started is True
    assert dangling == []
    by_key = {item.key: item for item in caught.result.items}
    assert by_key['boom'].status is MetadataItemStatus.FAILED
    assert by_key['slow'].status is MetadataItemStatus.CANCELLED
    assert by_key['queued'].status is MetadataItemStatus.CANCELLED
    assert by_key['queued'].duration_ms == 0.0


# ---------------------------------------------------------------------------
# 8. Timeouts: per-item, semaphore wait, overall, stuck thread, orphan coro
# ---------------------------------------------------------------------------


def test_per_item_timeout_collect_and_fail_fast():
    async def _fast() -> str:
        await asyncio.sleep(0.005)
        return 'ok'

    async def _slow() -> str:
        await asyncio.sleep(0.25)
        return 'too_late'

    tasks = [
        MetadataTask(conn_id='c1', operation=_fast, key='fast'),
        MetadataTask(conn_id='c2', operation=_slow, key='slow'),
    ]

    res = asyncio.run(
        run_bounded_async(tasks, per_item_timeout=0.05, on_error='collect')
    )
    assert res.all_succeeded is False
    assert [item.key for item in res.succeeded] == ['fast']
    assert [item.key for item in res.timed_out_items] == ['slow']
    with pytest.raises(MetadataBatchError):
        res.values()

    with pytest.raises(MetadataTimeoutError) as exc_info:
        asyncio.run(
            run_bounded_async(tasks, per_item_timeout=0.05, on_error='fail_fast')
        )
    assert isinstance(exc_info.value, TimeoutError)
    assert isinstance(exc_info.value, MetadataBatchError)


def test_queue_wait_does_not_trigger_per_item_timeout():
    async def _op(idx: int) -> int:
        await asyncio.sleep(0.045)
        return idx

    tasks = [
        MetadataTask(conn_id='same_conn', operation=lambda i=i: _op(i))
        for i in range(3)
    ]
    res = asyncio.run(
        run_bounded_async(
            tasks,
            max_concurrency_per_conn=1,
            per_item_timeout=0.09,
        )
    )
    assert res.all_succeeded is True
    assert res.values() == (0, 1, 2)
    assert res.wall_ms >= 120.0


def test_overall_timeout_collect_and_fail_fast():
    async def _slow(idx: int) -> int:
        await asyncio.sleep(0.5)
        return idx

    tasks = [
        MetadataTask(conn_id=f'c{i}', operation=lambda v=i: _slow(v), key=f'k{i}')
        for i in range(3)
    ]

    res = asyncio.run(
        run_bounded_async(tasks, overall_timeout=0.05, on_error='collect')
    )
    assert res.timed_out is True
    assert res.all_succeeded is False
    assert len(res.timed_out_items) == 3

    with pytest.raises(MetadataTimeoutError) as exc_info:
        asyncio.run(
            run_bounded_async(tasks, overall_timeout=0.05, on_error='fail_fast')
        )
    assert isinstance(exc_info.value, TimeoutError)
    assert isinstance(exc_info.value, MetadataBatchError)
    assert exc_info.value.result.timed_out is True


def test_stuck_sync_hook_returns_promptly_on_timeout():
    release = threading.Event()
    entered = threading.Event()

    def _stuck() -> str:
        entered.set()
        release.wait(timeout=5.0)
        return 'released'

    start = time.perf_counter()
    try:
        res = asyncio.run(
            run_bounded_async(
                [MetadataTask(conn_id='stuck_conn', operation=_stuck)],
                per_item_timeout=0.05,
                on_error='collect',
            )
        )
        elapsed = time.perf_counter() - start
    finally:
        release.set()

    assert entered.is_set() is True
    assert res.timed_out_items[0].status is MetadataItemStatus.TIMED_OUT
    assert elapsed < 1.0


def test_timed_out_sync_factory_returning_coroutine_closes_orphan_cleanly():
    release_factory = threading.Event()

    def _delayed_coro_factory():
        release_factory.wait(timeout=0.08)

        async def _orphan() -> str:
            await asyncio.sleep(0.01)
            return 'never-awaited'

        return _orphan()

    def _immediate_slow_coro_factory():
        async def _slow_coro() -> str:
            await asyncio.sleep(0.5)
            return 'slow-coro'

        return _slow_coro()

    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter('always', RuntimeWarning)
        res1 = asyncio.run(
            run_bounded_async(
                [MetadataTask(conn_id='c1', operation=_delayed_coro_factory)],
                per_item_timeout=0.02,
                on_error='collect',
            )
        )
        # Allow the background factory thread to finish and trigger done callback.
        time.sleep(0.15)
        res2 = asyncio.run(
            run_bounded_async(
                [MetadataTask(conn_id='c2', operation=_immediate_slow_coro_factory)],
                per_item_timeout=0.03,
                on_error='collect',
            )
        )
        gc.collect()

    assert len(res1.timed_out_items) == 1
    assert len(res2.timed_out_items) == 1
    coro_warnings = [
        w
        for w in caught
        if issubclass(w.category, RuntimeWarning)
        and 'was never awaited' in str(w.message)
    ]
    assert coro_warnings == []


# ---------------------------------------------------------------------------
# 9. External cancellation & non-Exception BaseException propagation
# ---------------------------------------------------------------------------


def test_external_cancellation_reraises_and_cleans_up():
    async def _run():
        started = asyncio.Event()
        cancelled_children = 0

        async def _child() -> str:
            nonlocal cancelled_children
            started.set()
            try:
                await asyncio.sleep(2.0)
            except asyncio.CancelledError:
                cancelled_children += 1
                raise
            else:
                return 'done'

        tasks = [
            MetadataTask(conn_id=f'c{i}', operation=_child, key=f'k{i}')
            for i in range(3)
        ]
        outer = asyncio.create_task(run_bounded_async(tasks))
        await started.wait()
        await asyncio.sleep(0.01)
        outer.cancel()
        with pytest.raises(asyncio.CancelledError):
            await outer
        await asyncio.sleep(0)
        dangling = [t for t in asyncio.all_tasks() if t is not asyncio.current_task()]
        return cancelled_children, dangling

    cancelled_children, dangling = asyncio.run(_run())
    assert cancelled_children == 3
    assert dangling == []


def test_custom_base_exception_propagates_and_cancels_siblings():
    async def _run():
        started_sibling = asyncio.Event()
        sibling_cancelled = False

        async def _sibling() -> str:
            nonlocal sibling_cancelled
            started_sibling.set()
            try:
                await asyncio.sleep(2.0)
            except asyncio.CancelledError:
                sibling_cancelled = True
                raise
            else:
                return 'done'

        async def _fatal() -> str:
            await started_sibling.wait()
            raise _CustomFatalBaseException('fatal-signal')

        tasks = [
            MetadataTask(conn_id='c1', operation=_sibling, key='sib'),
            MetadataTask(conn_id='c2', operation=_fatal, key='fatal'),
        ]
        with pytest.raises(_CustomFatalBaseException, match='fatal-signal'):
            await run_bounded_async(tasks)
        await asyncio.sleep(0)
        dangling = [t for t in asyncio.all_tasks() if t is not asyncio.current_task()]
        return sibling_cancelled, dangling

    sibling_cancelled, dangling = asyncio.run(_run())
    assert sibling_cancelled is True
    assert dangling == []


# ---------------------------------------------------------------------------
# 10. Sync wrappers outside & inside running event loops
# ---------------------------------------------------------------------------


def test_sync_wrappers_work_outside_loop():
    tables = [
        Table(conn_id='pg_a', table_name='public.orders'),
        Table(conn_id='pg_b', table_name='public.users'),
    ]
    runner = BoundedAsyncMetadataRunner(BoundedAsyncConfig(max_concurrency_per_conn=2))

    generic = runner.run([MetadataTask(conn_id='pg_a', operation=lambda: 'ok')])
    assert generic.values() == ('ok',)

    schemas_fn = lookup_table_schemas(tables, fetcher=lambda _t: {'id': 'INT'})
    schemas_runner = runner.lookup_table_schemas(
        tables, fetcher=lambda _t: {'id': 'INT'}
    )
    assert schemas_fn.values() == ({'id': 'INT'}, {'id': 'INT'})
    assert schemas_runner.values() == ({'id': 'INT'}, {'id': 'INT'})

    exists_fn = check_tables_exist(tables, checker=lambda _t: 1)  # ty: ignore[invalid-argument-type]
    exists_runner = runner.check_tables_exist(tables, checker=lambda _t: True)
    assert exists_fn.values() == (True, True)
    assert exists_runner.values() == (True, True)

    cat_from_tables = NormalizedSchemaCatalog.from_tables(
        tables, dialect='postgres', fetcher=lambda _t: {'id': 'INT'}
    )
    cat_resolved = resolve_schema_catalog(
        tables, dialect='postgres', fetcher=lambda _t: {'id': 'INT'}
    )
    assert len(cat_from_tables.catalog.tables) == 2
    assert len(cat_resolved.catalog.tables) == 2


def test_sync_wrappers_raise_inside_running_loop():
    tables = [Table(conn_id='pg_a', table_name='public.orders')]
    runner = BoundedAsyncMetadataRunner()
    cases = [
        (lambda: run_bounded([]), 'run_bounded_async'),
        (
            lambda: lookup_table_schemas(tables, fetcher=lambda _t: {}),
            'lookup_table_schemas_async',
        ),
        (
            lambda: check_tables_exist(tables, checker=lambda _t: True),
            'check_tables_exist_async',
        ),
        (lambda: runner.run([]), 'BoundedAsyncMetadataRunner.run_async'),
        (
            lambda: runner.lookup_table_schemas(tables, fetcher=lambda _t: {}),
            'BoundedAsyncMetadataRunner.lookup_table_schemas_async',
        ),
        (
            lambda: runner.check_tables_exist(tables, checker=lambda _t: True),
            'BoundedAsyncMetadataRunner.check_tables_exist_async',
        ),
        (
            lambda: NormalizedSchemaCatalog.from_tables(
                tables, dialect='postgres', fetcher=lambda _t: {}
            ),
            'NormalizedSchemaCatalog.from_tables_async',
        ),
        (
            lambda: resolve_schema_catalog(
                tables, dialect='postgres', fetcher=lambda _t: {}
            ),
            'NormalizedSchemaCatalog.from_tables_async',
        ),
    ]

    async def _run():
        for fn, expected_async in cases:
            with pytest.raises(RunningEventLoopError, match=expected_async):
                fn()

    asyncio.run(_run())


# ---------------------------------------------------------------------------
# 11. Multi-source Table lookups & backend_resolver
# ---------------------------------------------------------------------------


def test_table_lookups_mapping_normalization_and_backend_resolver():
    t1 = Table(conn_id='pg_main', table_name='public.orders')
    t2 = Table(conn_id='bq_main', table_name='proj.ds.events')

    async def _async_mapping_fetcher(table: Table):
        await asyncio.sleep(0)
        return _CustomReadOnlyMapping({'col_a': 'TEXT', 'tbl': table.table_name})

    res_async = asyncio.run(
        lookup_table_schemas_async([t1, t2], fetcher=_async_mapping_fetcher)
    )
    assert res_async.all_succeeded is True
    for item in res_async.items:
        assert type(item.value) is dict

    def _sync_mapping_fetcher(table: Table):
        if table is t2:
            raise RuntimeError('bq down')
        return MappingProxyType({'id': 'BIGINT'})

    with pytest.raises(MetadataBatchError) as exc_info:
        lookup_table_schemas(
            [t1, t2],
            fetcher=_sync_mapping_fetcher,
            config=BoundedAsyncConfig(on_error='fail_fast'),
        )
    assert type(exc_info.value.result.items[0].value) is dict

    class _BackendWithSpec:
        def get_table_schema_spec(self, table: Table) -> SchemaSpec:
            return _schema_spec(f'spec_{table.table_name.split(".")[-1]}')

        def get_table_schema(self, _table: Table) -> dict[str, str]:
            raise AssertionError('should prefer get_table_schema_spec')

        def table_exists(self, _table: Table) -> bool:
            return True

    class _BackendWithoutSpec:
        def get_table_schema(self, _table: Table) -> Mapping[str, str]:
            return MappingProxyType({'id': 'INT'})

        def table_exists(self, _table: Table) -> int:
            return 0

    backends = {'pg_main': _BackendWithSpec(), 'bq_main': _BackendWithoutSpec()}
    resolver = backends.__getitem__

    spec_res = lookup_table_schemas(
        [t1, t2], backend_resolver=resolver, prefer_schema_spec=True
    )
    assert isinstance(spec_res.items[0].value, SchemaSpec)
    assert spec_res.items[0].value.names == ('spec_orders',)
    assert type(spec_res.items[1].value) is dict
    assert spec_res.items[1].value == {'id': 'INT'}

    exists_res = asyncio.run(
        check_tables_exist_async([t1, t2], backend_resolver=resolver)
    )
    assert exists_res.values() == (True, False)
    assert all(type(item.value) is bool for item in exists_res.items)

    runner = BoundedAsyncMetadataRunner(BoundedAsyncConfig(max_concurrency_per_conn=2))
    runner_res = asyncio.run(
        runner.check_tables_exist_async([t1, t2], backend_resolver=resolver)
    )
    assert runner_res.values() == (True, False)


# ---------------------------------------------------------------------------
# 12. NormalizedSchemaCatalog.from_tables* & resolve_schema_catalog*
# ---------------------------------------------------------------------------


def test_resolve_schema_catalog_dialects_partial_empty_and_analyze_sql():
    t_orders = Table(conn_id='pg_wh', table_name='analytics.orders')
    t_customers = Table(conn_id='pg_wh', table_name='analytics.customers')
    t_empty = Table(conn_id='pg_wh', table_name='analytics.empty_tbl')
    t_empty_spec = Table(conn_id='pg_wh', table_name='analytics.empty_spec')
    t_broken = Table(conn_id='pg_err', table_name='analytics.broken')

    schemas: dict[str, object] = {
        'analytics.orders': {
            'order_id': 'BIGINT',
            'customer_id': 'BIGINT',
            'amount': 'NUMERIC',
        },
        'analytics.customers': {'customer_id': 'BIGINT', 'segment': 'TEXT'},
        'analytics.empty_tbl': {},
        'analytics.empty_spec': SchemaSpec(columns=(), dialect='postgres'),
    }

    async def _pg_fetch(table: Table):
        await asyncio.sleep(0.005)
        if table.table_name == 'analytics.broken':
            raise RuntimeError('permission denied')
        return schemas[table.table_name]

    pg_res = asyncio.run(
        resolve_schema_catalog_async(
            [t_orders, t_customers, t_empty, t_empty_spec, t_broken],
            dialect='postgres',
            fetcher=_pg_fetch,
        )
    )
    assert pg_res.all_succeeded is False
    assert pg_res.failed_tables == ('pg_err:analytics.broken',)
    batch_by_key = {item.key: item for item in pg_res.batch.items}
    assert batch_by_key['pg_wh:analytics.empty_tbl'].ok is True
    assert batch_by_key['pg_wh:analytics.empty_spec'].ok is True
    assert len(pg_res.catalog.tables) == 2
    assert json.loads(json.dumps(pg_res.to_dict()))['all_succeeded'] is False

    sql = (
        'SELECT o.order_id, c.segment, o.amount '
        'FROM analytics.orders o '
        'JOIN analytics.customers c ON o.customer_id = c.customer_id'
    )
    analysis = analyze_sql(
        sql,
        dialect='postgres',
        schema=pg_res.catalog.to_schema_input(),
        strict_columns=True,
    )
    assert [col.name for col in analysis.output_columns] == [
        'order_id',
        'segment',
        'amount',
    ]
    assert len(analysis.lineage_edges) == 3

    bq_orders = Table(conn_id='bq_main', table_name='my_proj.sales.orders')
    bq_res = NormalizedSchemaCatalog.from_tables(
        [bq_orders],
        dialect='bigquery',
        fetcher=lambda _t: {'orderId': 'INT64', 'Amount': 'NUMERIC'},
    )
    assert bq_res.all_succeeded is True
    bq_analysis = analyze_sql(
        'SELECT orderid, amount FROM `my_proj.sales.orders`',
        dialect='bigquery',
        schema=bq_res.catalog.to_schema_input(),
        strict_columns=True,
    )
    assert [col.name for col in bq_analysis.output_columns] == ['orderid', 'amount']


def test_unsupported_dialect_raises_before_fetcher_called():
    called = False

    def _fetcher(_table: Table) -> dict[str, str]:
        nonlocal called
        called = True
        return {'id': 'INT'}

    tables = [Table(conn_id='pg_wh', table_name='public.orders')]

    with pytest.raises(UnsupportedDialectError):
        NormalizedSchemaCatalog.from_tables(
            tables,
            dialect='oracle',  # type: ignore[arg-type]  # ty: ignore[invalid-argument-type]
            fetcher=_fetcher,
        )
    assert called is False

    with pytest.raises(UnsupportedDialectError):
        resolve_schema_catalog(
            tables,
            dialect='snowflake',  # type: ignore[arg-type]  # ty: ignore[invalid-argument-type]
            fetcher=_fetcher,
        )
    assert called is False

    with pytest.raises(UnsupportedDialectError):
        asyncio.run(
            NormalizedSchemaCatalog.from_tables_async(
                tables,
                dialect='mysql',  # type: ignore[arg-type]  # ty: ignore[invalid-argument-type]
                fetcher=_fetcher,
            )
        )
    assert called is False

    with pytest.raises(UnsupportedDialectError):
        asyncio.run(
            resolve_schema_catalog_async(
                tables,
                dialect='sqlite',  # type: ignore[arg-type]  # ty: ignore[invalid-argument-type]
                fetcher=_fetcher,
            )
        )
    assert called is False


# ---------------------------------------------------------------------------
# 13. Lazy-import subprocess check & benchmark smoke test
# ---------------------------------------------------------------------------


def test_lazy_imports_in_fresh_subprocess():
    forbidden = (
        'sqlglot',
        'psycopg',
        'google.cloud.bigquery',
        'duckdb',
        'trino',
        'datafusion',
    )
    script = (
        'import sys, airsql.async_metadata, airsql.analysis; '
        f'forbidden = {forbidden!r}; '
        'loaded = sorted(m for m in sys.modules '
        'if any(m == f or m.startswith(f + ".") for f in forbidden)); '
        'print(loaded)'
    )
    proc = subprocess.run(  # noqa: S603
        [sys.executable, '-c', script],
        check=True,
        capture_output=True,
        text=True,
    )
    assert proc.stdout.strip() == '[]', f'Unexpected eager imports: {proc.stdout}'


def test_benchmark_smoke_and_markdown_summary():
    report = run_benchmark(
        repeats=1,
        tables_per_conn=3,
        max_per_conn=2,
        max_total=3,
    )
    assert set(report['scenarios']) == {
        'async_sequential',
        'async_per_conn_bounded',
        'async_global_bounded',
        'sync_hook_sequential',
        'sync_hook_offloaded_bounded',
    }
    for scenario in report['scenarios'].values():
        assert scenario['order_preserved'] is True
        assert scenario['wall_ms_median'] > 0
    sync_bounded = report['scenarios']['sync_hook_offloaded_bounded']
    assert 'heartbeat_ticks' in sync_bounded
    assert 'max_heartbeat_lag_ms' in sync_bounded

    markdown = render_markdown_summary(report)
    assert 'AirSQL #72 Bounded Async Metadata Benchmark' in markdown
    assert 'sync_hook_offloaded_bounded' in markdown
