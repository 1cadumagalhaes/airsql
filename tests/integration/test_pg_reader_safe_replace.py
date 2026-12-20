"""PostgreSQL 16 integration tests for reader-safe snapshot replace (#77)."""

from __future__ import annotations

import io
import json
import threading
import time
from contextlib import contextmanager
from typing import TYPE_CHECKING, Any, cast

import psycopg
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from psycopg import sql as psql
from sqlalchemy import text

from airsql import ConcurrentSnapshotReplaceError
from airsql.transfers.gcs_postgres import GCSToPostgresOperator

if TYPE_CHECKING:
    from collections.abc import Callable, Generator

    from sqlalchemy import Engine

    from tests.integration.conftest import FakeGCSHook, FakeGCSStore

pytestmark = pytest.mark.integration

_SNAPSHOT_NS = 0x4153514C
_BARRIER_KEY = 9_876_543_210
_TEST_ROLE = 'airsql_rs_reader'
_FORBIDDEN_MODES = frozenset({
    'AccessExclusiveLock',
    'ExclusiveLock',
    'ShareRowExclusiveLock',
    'ShareLock',
})


def _patch_gcs(monkeypatch: pytest.MonkeyPatch, hook: object) -> None:
    monkeypatch.setattr(
        'airsql.transfers._pg_copy.GCSHook',
        lambda *args, **kwargs: hook,
    )


def _parquet_bytes(table: pa.Table) -> bytes:
    buf = io.BytesIO()
    pq.write_table(table, buf)
    return buf.getvalue()


def _exec_sql(pg_engine: Engine, *statements: str) -> None:
    with pg_engine.begin() as conn:
        for stmt in statements:
            conn.execute(text(stmt))


def _fetch_rows(pg_engine: Engine, sql: str) -> list[tuple[Any, ...]]:
    with pg_engine.connect() as conn:
        return [tuple(row) for row in conn.execute(text(sql)).fetchall()]


def _query_rows(
    conn_url: str,
    query: str,
    params: tuple[Any, ...] | None = None,
) -> list[tuple[Any, ...]]:
    with psycopg.connect(conn_url, autocommit=True) as conn, conn.cursor() as cur:
        cur.execute(cast('Any', query), params)
        return [tuple(row) for row in cur.fetchall()]


def _create_target(pg_engine: Engine) -> None:
    _exec_sql(
        pg_engine,
        'CREATE TABLE public.target (id INTEGER PRIMARY KEY, label TEXT NOT NULL)',
        "INSERT INTO public.target (id, label) VALUES (1, 'old1'), (2, 'old2')",
    )


def _target_rows(pg_engine: Engine) -> list[tuple[Any, ...]]:
    return _fetch_rows(pg_engine, 'SELECT id, label FROM public.target ORDER BY id')


def _reader_safe_op(
    object_name: str,
    *,
    target: str = 'public.target',
    **kwargs: Any,
) -> GCSToPostgresOperator:
    return GCSToPostgresOperator(
        task_id='reader_safe',
        target_table_name=target,
        bucket_name='bkt',
        object_name=object_name,
        postgres_conn_id='postgres_default',
        replace=True,
        replace_mode='reader_safe',
        emit_asset=False,
        **kwargs,
    )


def _legacy_replace_op(
    object_name: str,
    *,
    target: str = 'public.target',
) -> GCSToPostgresOperator:
    return GCSToPostgresOperator(
        task_id='legacy_replace',
        target_table_name=target,
        bucket_name='bkt',
        object_name=object_name,
        postgres_conn_id='postgres_default',
        replace=True,
        emit_asset=False,
    )


class _Loader:
    def __init__(self, op: GCSToPostgresOperator) -> None:
        self.op = op
        self.result: str | None = None
        self.error: BaseException | None = None
        self._done = threading.Event()
        self.thread = threading.Thread(target=self._run, daemon=True)
        self.thread.start()

    def _run(self) -> None:
        try:
            self.result = self.op.execute({})
        except BaseException as exc:  # noqa: BLE001
            self.error = exc
        finally:
            self._done.set()

    def wait(self, timeout: float = 20.0) -> str:
        if not self._done.wait(timeout):
            raise TimeoutError('loader thread did not finish')
        if self.error is not None:
            raise self.error
        assert self.result is not None
        return self.result

    def join(self, timeout: float = 20.0) -> None:
        self.thread.join(timeout)


def _wait_for_value(
    producer: Callable[[], Any],
    *,
    what: str,
    timeout: float = 10.0,
) -> Any:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        value = producer()
        if value is not None:
            return value
        time.sleep(0.005)
    raise AssertionError(f'Timed out waiting for {what}')


def _wait_until(
    predicate: Callable[[], bool],
    *,
    what: str,
    timeout: float = 10.0,
) -> None:
    _wait_for_value(
        lambda: True if predicate() else None,
        what=what,
        timeout=timeout,
    )


class _StreamController:
    def __init__(
        self,
        *,
        chunk_size: int = 64,
        error: Exception | None = None,
    ) -> None:
        self.chunk_size = chunk_size
        self.error = error
        self.entered = threading.Event()
        self.release = threading.Event()
        self._lock = threading.Lock()
        self._armed = False
        self._opens = 0

    def arm(self) -> None:
        with self._lock:
            self._armed = True
            self._opens = 0
            self.entered.clear()
            self.release.clear()

    def disarm(self) -> None:
        with self._lock:
            self._armed = False

    def register_open(self) -> bool:
        with self._lock:
            if not self._armed:
                return False
            self._opens += 1
            return self._opens >= 2


class _PausingStream(io.BytesIO):
    def __init__(self, data: bytes, ctl: _StreamController) -> None:
        super().__init__(data)
        self._ctl = ctl
        nl = data.find(b'\n')
        self._pause_after = (nl + 1 if nl != -1 else 0) + 1
        self._triggered = False

    def read(self, size: int | None = -1) -> bytes:
        if not self._triggered and self.tell() >= self._pause_after:
            self._triggered = True
            if self._ctl.error is not None:
                raise self._ctl.error
            self._ctl.disarm()
            self._ctl.entered.set()
            if not self._ctl.release.wait(timeout=20.0):
                raise TimeoutError('stream pause timed out')
        if size is None or size < 0:
            limit = self._ctl.chunk_size
        else:
            limit = min(size, self._ctl.chunk_size)
        return super().read(limit)


class _PausingBlob:
    def __init__(self, base: Any, ctl: _StreamController) -> None:
        self._base = base
        self._ctl = ctl

    @property
    def size(self) -> int:
        return int(self._base.size)

    def open(self, mode: str = 'rb', **kwargs: Any) -> Any:
        if mode != 'rb':
            return self._base.open(mode, **kwargs)
        data = self._base.open('rb').read()
        if self._ctl.register_open():
            return _PausingStream(data, self._ctl)
        return io.BytesIO(data)

    def __getattr__(self, name: str) -> Any:
        return getattr(self._base, name)


class _PausingBucket:
    def __init__(self, base: Any, ctl: _StreamController) -> None:
        self._base = base
        self._ctl = ctl

    def blob(self, obj: str) -> _PausingBlob:
        return _PausingBlob(self._base.blob(obj), self._ctl)

    def get_blob(self, obj: str) -> _PausingBlob | None:
        blob = self._base.get_blob(obj)
        return None if blob is None else _PausingBlob(blob, self._ctl)

    def __getattr__(self, name: str) -> Any:
        return getattr(self._base, name)


class _PausingClient:
    def __init__(self, base: Any, ctl: _StreamController) -> None:
        self._base = base
        self._ctl = ctl

    def bucket(self, name: str) -> _PausingBucket:
        return _PausingBucket(self._base.bucket(name), self._ctl)

    def __getattr__(self, name: str) -> Any:
        return getattr(self._base, name)


class _PausingHook:
    def __init__(self, base: Any, ctl: _StreamController) -> None:
        self._base = base
        self._ctl = ctl

    def get_conn(self) -> _PausingClient:
        return _PausingClient(self._base.get_conn(), self._ctl)

    def __getattr__(self, name: str) -> Any:
        return getattr(self._base, name)


def _table_oid(conn_url: str, table: str = 'public.target') -> int:
    schema, name = table.split('.', 1)
    rows = _query_rows(
        conn_url,
        'SELECT c.oid FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace '
        'WHERE n.nspname = %s AND c.relname = %s',
        (schema, name),
    )
    assert rows, f'table {table} missing'
    return int(rows[0][0])


def _relation_locks(conn_url: str, oid: int) -> list[tuple[int, str, bool]]:
    rows = _query_rows(
        conn_url,
        'SELECT pid, mode, granted FROM pg_locks '
        "WHERE locktype = 'relation' AND relation = %s",
        (oid,),
    )
    return [(int(row[0]), str(row[1]), bool(row[2])) for row in rows]


def _assert_lock_modes(
    conn_url: str,
    oid: int,
    *,
    allowed: frozenset[str],
    required: frozenset[str] = frozenset(),
) -> None:
    modes = {mode for _, mode, _ in _relation_locks(conn_url, oid)}
    assert modes <= allowed, f'unexpected relation locks: {sorted(modes)}'
    assert not (modes & _FORBIDDEN_MODES), f'blocking relation locks: {sorted(modes)}'
    assert required <= modes, f'missing relation locks: {sorted(required - modes)}'


def _snapshot_lock_pid(
    conn_url: str,
    oid: int,
    *,
    granted: bool = True,
) -> int | None:
    rows = _query_rows(
        conn_url,
        "SELECT pid FROM pg_locks WHERE locktype = 'advisory' "
        'AND classid = %s::oid AND objid = %s::oid AND objsubid = 1 '
        'AND granted = %s',
        (_SNAPSHOT_NS, oid & 0xFFFFFFFF, granted),
    )
    return int(rows[0][0]) if rows else None


def _wait_snapshot_lock_pid(conn_url: str, oid: int) -> int:
    pid = _wait_for_value(
        lambda: _snapshot_lock_pid(conn_url, oid),
        what='snapshot advisory lock holder',
    )
    return int(pid)


def _blocked_loader_pid(conn_url: str, oid: int, barrier_pid: int) -> int | None:
    rows = _query_rows(
        conn_url,
        'SELECT a.pid FROM pg_locks a '
        "WHERE a.locktype = 'advisory' AND a.classid = %s::oid "
        'AND a.objid = %s::oid AND a.objsubid = 1 AND a.granted '
        'AND %s::int = ANY(pg_blocking_pids(a.pid)) '
        'AND EXISTS (SELECT 1 FROM pg_locks w WHERE w.pid = a.pid '
        "AND w.locktype = 'advisory' AND NOT w.granted)",
        (_SNAPSHOT_NS, oid & 0xFFFFFFFF, barrier_pid),
    )
    return int(rows[0][0]) if rows else None


def _waiter_on_snapshot_lock(conn_url: str, oid: int, holder_pid: int) -> int | None:
    waiters = _query_rows(
        conn_url,
        "SELECT pid FROM pg_locks WHERE locktype = 'advisory' "
        'AND classid = %s::oid AND objid = %s::oid AND objsubid = 1 '
        'AND NOT granted',
        (_SNAPSHOT_NS, oid & 0xFFFFFFFF),
    )
    for row in waiters:
        pid = int(row[0])
        blocking = _query_rows(conn_url, 'SELECT pg_blocking_pids(%s)', (pid,))
        if blocking and holder_pid in (blocking[0][0] or []):
            return pid
    return None


def _install_barrier(
    conn_url: str,
    table: str,
    key: int,
    *,
    per_row: bool = False,
) -> None:
    schema, name = table.split('.', 1)
    kind = 'ROW' if per_row else 'STATEMENT'
    ret = 'NEW' if per_row else 'NULL'
    fn = 'CREATE OR REPLACE FUNCTION {}.{}() RETURNS trigger LANGUAGE plpgsql '
    fn += f'AS $fn$ BEGIN PERFORM pg_advisory_xact_lock(TG_ARGV[0]::bigint); RETURN {ret}; END $fn$'
    trigger = (
        'CREATE TRIGGER {} AFTER INSERT ON {}.{} FOR EACH {} EXECUTE FUNCTION {}.{}({})'
    )
    with psycopg.connect(conn_url, autocommit=True) as conn, conn.cursor() as cur:
        cur.execute(
            psql.SQL(fn).format(
                psql.Identifier(schema),
                psql.Identifier('_airsql_test_barrier'),
            )
        )
        cur.execute(
            psql.SQL(trigger).format(
                psql.Identifier('_airsql_test_barrier'),
                psql.Identifier(schema),
                psql.Identifier(name),
                psql.SQL(kind),
                psql.Identifier(schema),
                psql.Identifier('_airsql_test_barrier'),
                psql.Literal(str(key)),
            )
        )


def _drop_barrier(conn_url: str, table: str) -> None:
    schema, name = table.split('.', 1)
    with psycopg.connect(conn_url, autocommit=True) as conn, conn.cursor() as cur:
        cur.execute(
            psql.SQL('DROP TRIGGER IF EXISTS {} ON {}.{}').format(
                psql.Identifier('_airsql_test_barrier'),
                psql.Identifier(schema),
                psql.Identifier(name),
            )
        )
        cur.execute(
            psql.SQL('DROP FUNCTION IF EXISTS {}.{}() CASCADE').format(
                psql.Identifier(schema),
                psql.Identifier('_airsql_test_barrier'),
            )
        )


def _hold_barrier(
    conn_url: str,
    key: int,
) -> tuple[psycopg.Connection[Any], int]:
    conn = psycopg.connect(conn_url, autocommit=True)
    row = conn.execute('SELECT pg_backend_pid()').fetchone()
    assert row is not None
    pid = int(row[0])
    conn.execute('SELECT pg_advisory_lock(%s)', (key,))
    return conn, pid


def _release_barrier(conn: psycopg.Connection[Any], key: int) -> None:
    try:
        conn.execute('SELECT pg_advisory_unlock(%s)', (key,))
    finally:
        conn.close()


def _wait_blocked_on_barrier(
    conn_url: str,
    oid: int,
    barrier_pid: int,
) -> int:
    pid = _wait_for_value(
        lambda: _blocked_loader_pid(conn_url, oid, barrier_pid),
        what='loader blocked on barrier',
    )
    return int(pid)


@contextmanager
def _snapshot_reader(
    conn_url: str,
    query: str,
) -> Generator[tuple[psycopg.Connection[Any], list[tuple[Any, ...]]]]:
    conn = psycopg.connect(conn_url)
    try:
        conn.execute('BEGIN ISOLATION LEVEL REPEATABLE READ')
        cur = conn.execute(cast('Any', query))
        rows = [tuple(row) for row in cur.fetchall()]
        yield conn, rows
    finally:
        conn.rollback()
        conn.close()


def _select_with_lock_timeout(
    conn_url: str,
    query: str,
    lock_timeout: str = '200ms',
) -> list[tuple[Any, ...]]:
    with psycopg.connect(conn_url) as conn, conn.cursor() as cur:
        cur.execute("SELECT set_config('lock_timeout', %s, true)", (lock_timeout,))
        cur.execute(cast('Any', query))
        rows = [tuple(row) for row in cur.fetchall()]
        conn.rollback()
        return rows


def _assert_lock_timeout(conn_url: str, query: str) -> None:
    with pytest.raises(psycopg.errors.LockNotAvailable):
        _select_with_lock_timeout(conn_url, query)


def _cancel_backend(conn_url: str, pid: int) -> None:
    rows = _query_rows(conn_url, 'SELECT pg_cancel_backend(%s)', (pid,))
    assert rows
    assert rows[0][0] is True


def _dead_tuples(conn_url: str, table: str) -> int:
    with psycopg.connect(conn_url, autocommit=True) as conn, conn.cursor() as cur:
        cur.execute('SELECT pg_stat_force_next_flush()')
        cur.execute('SELECT pg_stat_get_dead_tuples(%s::regclass)', (table,))
        row = cur.fetchone()
    assert row is not None
    return int(row[0])


def _select_as_role(
    conn_url: str,
    role: str,
    query: str,
) -> list[tuple[Any, ...]]:
    with psycopg.connect(conn_url, autocommit=True) as conn, conn.cursor() as cur:
        cur.execute(psql.SQL('SET ROLE {}').format(psql.Identifier(role)))
        cur.execute(cast('Any', query))
        rows = [tuple(row) for row in cur.fetchall()]
        cur.execute('RESET ROLE')
        return rows


class _PollingReader:
    def __init__(self, conn_url: str, query: str) -> None:
        self._conn_url = conn_url
        self._query = query
        self._cond = threading.Condition()
        self._observations: list[tuple[Any, ...]] = []
        self._errors: list[BaseException] = []
        self._stop = threading.Event()
        self._thread = threading.Thread(target=self._run, daemon=True)
        self._thread.start()

    def _run(self) -> None:
        try:
            with (
                psycopg.connect(self._conn_url, autocommit=True) as conn,
                conn.cursor() as cur,
            ):
                while not self._stop.is_set():
                    cur.execute(cast('Any', self._query))
                    rows = tuple(cur.fetchall())
                    with self._cond:
                        self._observations.append(rows)
                        self._cond.notify_all()
                    if self._stop.wait(0.001):
                        break
        except BaseException as exc:  # noqa: BLE001
            with self._cond:
                self._errors.append(exc)
                self._cond.notify_all()

    def snapshot(self) -> tuple[list[tuple[Any, ...]], list[BaseException]]:
        with self._cond:
            return list(self._observations), list(self._errors)

    def wait_for(
        self,
        predicate: Callable[[list[tuple[Any, ...]]], bool],
        *,
        what: str,
        timeout: float = 10.0,
    ) -> None:
        deadline = time.monotonic() + timeout
        with self._cond:
            while not predicate(list(self._observations)):
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    raise AssertionError(
                        f'Timed out waiting for {what}; errors={self._errors!r}'
                    )
                self._cond.wait(timeout=min(remaining, 0.05))

    def stop(self) -> tuple[list[tuple[Any, ...]], list[BaseException]]:
        self._stop.set()
        self._thread.join(timeout=10)
        return self.snapshot()


def _staging_payload(
    prefix: str,
    start_id: int = 10,
    count: int = 8,
) -> tuple[bytes, list[tuple[int, str]]]:
    rows = [(start_id + i, f'{prefix}-{i:02d}-' + 'x' * 20) for i in range(count)]
    body = ''.join(f'{row_id},{label}\n' for row_id, label in rows)
    return b'id,label\n' + body.encode(), rows


def _pending_ael_pid(conn_url: str, oid: int) -> int | None:
    rows = _query_rows(
        conn_url,
        "SELECT pid FROM pg_locks WHERE locktype = 'relation' "
        "AND relation = %s AND mode = 'AccessExclusiveLock' AND NOT granted",
        (oid,),
    )
    return int(rows[0][0]) if rows else None


class TestConcurrentReadersAndLocks:
    def test_paused_staging_locks_and_snapshot(
        self,
        pg_engine: Engine,
        pg_conn_url: str,
        pg_reset: Callable[[], None],
        gcs_store: FakeGCSStore,
        fake_gcs_hook: FakeGCSHook,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        pg_reset()
        _create_target(pg_engine)
        payload, new_rows = _staging_payload('stage')
        gcs_store.put('bkt', 'snap.csv', payload)
        ctl = _StreamController()
        ctl.arm()
        _patch_gcs(monkeypatch, _PausingHook(fake_gcs_hook, ctl))
        oid = _table_oid(pg_conn_url)
        old = [(1, 'old1'), (2, 'old2')]
        loader = _Loader(_reader_safe_op('snap.csv'))
        try:
            assert ctl.entered.wait(timeout=10)
            pid = _wait_snapshot_lock_pid(pg_conn_url, oid)
            assert pid > 0
            query = 'SELECT id, label FROM public.target ORDER BY id'
            with _snapshot_reader(pg_conn_url, query) as (reader, rows):
                assert rows == old
                assert _select_with_lock_timeout(pg_conn_url, query) == old
                _assert_lock_modes(
                    pg_conn_url,
                    oid,
                    allowed=frozenset({'AccessShareLock'}),
                )
                assert _snapshot_lock_pid(pg_conn_url, oid) == pid
                ctl.release.set()
                assert loader.wait() == 'public.target'
                snapshot = [tuple(row) for row in reader.execute(query).fetchall()]
                assert snapshot == old
            assert _target_rows(pg_engine) == new_rows
        finally:
            ctl.release.set()
            loader.join()

    def test_paused_swap_locks_and_snapshot(
        self,
        pg_engine: Engine,
        pg_conn_url: str,
        pg_reset: Callable[[], None],
        gcs_store: FakeGCSStore,
        fake_gcs_hook: FakeGCSHook,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        pg_reset()
        _create_target(pg_engine)
        payload, new_rows = _staging_payload('swap')
        gcs_store.put('bkt', 'snap.csv', payload)
        _patch_gcs(monkeypatch, fake_gcs_hook)
        oid = _table_oid(pg_conn_url)
        old = [(1, 'old1'), (2, 'old2')]
        _install_barrier(pg_conn_url, 'public.target', _BARRIER_KEY)
        barrier_conn: psycopg.Connection[Any] | None
        barrier_conn, barrier_pid = _hold_barrier(pg_conn_url, _BARRIER_KEY)
        loader: _Loader | None = None
        query = 'SELECT id, label FROM public.target ORDER BY id'
        try:
            with _snapshot_reader(pg_conn_url, query) as (reader, rows):
                assert rows == old
                loader = _Loader(_reader_safe_op('snap.csv'))
                _wait_blocked_on_barrier(pg_conn_url, oid, barrier_pid)
                assert _select_with_lock_timeout(pg_conn_url, query) == old
                _assert_lock_modes(
                    pg_conn_url,
                    oid,
                    allowed=frozenset({'AccessShareLock', 'RowExclusiveLock'}),
                    required=frozenset({'RowExclusiveLock'}),
                )
                _release_barrier(barrier_conn, _BARRIER_KEY)
                barrier_conn = None
                assert loader.wait() == 'public.target'
                snapshot = [tuple(row) for row in reader.execute(query).fetchall()]
                assert snapshot == old
            assert _target_rows(pg_engine) == new_rows
        finally:
            if barrier_conn is not None:
                _release_barrier(barrier_conn, _BARRIER_KEY)
            if loader is not None:
                loader.join()
            _drop_barrier(pg_conn_url, 'public.target')

    def test_legacy_truncate_blocks_readers_with_access_exclusive(
        self,
        pg_engine: Engine,
        pg_conn_url: str,
        pg_reset: Callable[[], None],
        gcs_store: FakeGCSStore,
        fake_gcs_hook: FakeGCSHook,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        pg_reset()
        _create_target(pg_engine)
        payload, new_rows = _staging_payload('legacy')
        gcs_store.put('bkt', 'snap.csv', payload)
        _patch_gcs(monkeypatch, fake_gcs_hook)
        oid = _table_oid(pg_conn_url)
        old = [(1, 'old1'), (2, 'old2')]
        query = 'SELECT id, label FROM public.target ORDER BY id'
        reader_conn = psycopg.connect(pg_conn_url)
        loader: _Loader | None = None
        try:
            reader_conn.execute('BEGIN ISOLATION LEVEL REPEATABLE READ')
            rows = [tuple(row) for row in reader_conn.execute(query).fetchall()]
            assert rows == old
            loader = _Loader(_legacy_replace_op('snap.csv'))
            _wait_for_value(
                lambda: _pending_ael_pid(pg_conn_url, oid),
                what='TRUNCATE pending AccessExclusiveLock',
            )
            _assert_lock_timeout(pg_conn_url, query)
            reader_conn.rollback()
            assert loader.wait() == 'public.target'
        finally:
            reader_conn.close()
            if loader is not None:
                loader.join()
        assert _target_rows(pg_engine) == new_rows


class TestPreservedObjectsAndSnapshots:
    def test_reader_safe_preserves_objects_and_polling_reader(
        self,
        pg_engine: Engine,
        pg_conn_url: str,
        pg_reset: Callable[[], None],
        gcs_store: FakeGCSStore,
        fake_gcs_hook: FakeGCSHook,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        pg_reset()
        _patch_gcs(monkeypatch, fake_gcs_hook)
        _setup_preserved_objects(pg_engine)
        snapshot_a = ((1, 'alpha'), (2, 'beta'), (3, 'gamma'))
        snapshot_b = ((10, 'x'), (20, 'y'))
        gcs_store.put('bkt', 'obj.csv', b'id,val\n10,x\n20,y\n')
        poller = _PollingReader(
            pg_conn_url,
            'SELECT id, val FROM public.obj_target ORDER BY id',
        )
        barrier_conn: psycopg.Connection[Any] | None = None
        loader: _Loader | None = None
        try:
            oid = _table_oid(pg_conn_url, 'public.obj_target')
            ids_before = _preserved_object_ids(pg_engine)
            valid_before = _index_validity(pg_engine)
            poller.wait_for(lambda obs: len(obs) >= 1, what='initial poll')
            _install_barrier(pg_conn_url, 'public.obj_target', _BARRIER_KEY)
            barrier_conn, barrier_pid = _hold_barrier(pg_conn_url, _BARRIER_KEY)
            loader = _Loader(_reader_safe_op('obj.csv', target='public.obj_target'))
            _wait_blocked_on_barrier(pg_conn_url, oid, barrier_pid)
            during = len(poller.snapshot()[0])
            poller.wait_for(
                lambda obs: len(obs) > during,
                what='polling during blocked swap',
            )
            assert set(poller.snapshot()[0]) == {snapshot_a}
            _release_barrier(barrier_conn, _BARRIER_KEY)
            barrier_conn = None
            assert loader.wait() == 'public.obj_target'
            poller.wait_for(
                lambda obs: snapshot_b in obs,
                what='poll sees committed snapshot',
            )
            observations, errors = poller.stop()
            assert not errors
            assert all(item in {snapshot_a, snapshot_b} for item in observations)
            assert snapshot_b in observations
            _assert_preserved_objects(
                pg_engine,
                pg_conn_url,
                oid,
                ids_before,
                valid_before,
                snapshot_b,
            )

        finally:
            if barrier_conn is not None:
                _release_barrier(barrier_conn, _BARRIER_KEY)
            if loader is not None:
                loader.join()
            _drop_barrier(pg_conn_url, 'public.obj_target')
            poller.stop()
            with pg_engine.begin() as conn:
                conn.execute(text('DROP OWNED BY airsql_rs_reader'))
                conn.execute(text('DROP ROLE IF EXISTS airsql_rs_reader'))


def _setup_preserved_objects(pg_engine: Engine) -> None:
    _exec_sql(
        pg_engine,
        'CREATE TABLE public.obj_target (id INTEGER PRIMARY KEY, val TEXT)',
        "INSERT INTO public.obj_target (id, val) VALUES (1, 'alpha'), (2, 'beta'), (3, 'gamma')",
        'CREATE VIEW public.obj_view AS SELECT id, val FROM public.obj_target WHERE id > 0',
        'CREATE INDEX obj_idx ON public.obj_target (val)',
        'DROP ROLE IF EXISTS airsql_rs_reader',
        'CREATE ROLE airsql_rs_reader NOLOGIN',
        'GRANT SELECT ON public.obj_target TO airsql_rs_reader',
    )


def _preserved_object_ids(pg_engine: Engine) -> list[tuple[Any, ...]]:
    return _fetch_rows(
        pg_engine,
        "SELECT 'public.obj_target'::regclass::oid, "
        "'public.obj_view'::regclass::oid, "
        "'public.obj_idx'::regclass::oid",
    )


def _index_validity(pg_engine: Engine) -> list[tuple[Any, ...]]:
    return _fetch_rows(
        pg_engine,
        "SELECT indisvalid FROM pg_index WHERE indexrelid = 'public.obj_idx'::regclass",
    )


def _assert_preserved_objects(
    pg_engine: Engine,
    pg_conn_url: str,
    oid: int,
    ids_before: list[tuple[Any, ...]],
    valid_before: list[tuple[Any, ...]],
    snapshot_b: tuple[tuple[Any, ...], ...],
) -> None:
    assert _preserved_object_ids(pg_engine) == ids_before
    valid_after = _index_validity(pg_engine)
    assert valid_after == valid_before
    assert valid_after == [(True,)]
    assert _table_oid(pg_conn_url, 'public.obj_target') == oid
    view_rows = _fetch_rows(
        pg_engine,
        'SELECT id, val FROM public.obj_view ORDER BY id',
    )
    assert view_rows == list(snapshot_b)
    role_rows = _select_as_role(
        pg_conn_url,
        _TEST_ROLE,
        'SELECT id, val FROM public.obj_target ORDER BY id',
    )
    assert role_rows == list(snapshot_b)


def _empty_target(pg_engine: Engine) -> None:
    _exec_sql(
        pg_engine,
        'CREATE TABLE public.empty_target (id INTEGER, label TEXT, amount BIGINT)',
        "INSERT INTO public.empty_target VALUES (1, 'one', 10), (2, 'two', 20)",
    )


class TestEmptySnapshotsAndInvalidInputs:
    def test_valid_empty_parquet_replaces_with_zero_rows(
        self,
        pg_engine: Engine,
        pg_conn_url: str,
        pg_reset: Callable[[], None],
        gcs_store: FakeGCSStore,
        fake_gcs_hook: FakeGCSHook,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        pg_reset()
        _patch_gcs(monkeypatch, fake_gcs_hook)
        _empty_target(pg_engine)
        oid = _table_oid(pg_conn_url, 'public.empty_target')
        schema = pa.schema([
            ('id', pa.int32()),
            ('label', pa.string()),
            ('amount', pa.int64()),
        ])
        table = pa.Table.from_pylist([], schema=schema)
        gcs_store.put('bkt', 'empty.parquet', _parquet_bytes(table))
        _reader_safe_op('empty.parquet', target='public.empty_target').execute({})
        assert _fetch_rows(pg_engine, 'SELECT count(*) FROM public.empty_target') == [
            (0,)
        ]
        assert _table_oid(pg_conn_url, 'public.empty_target') == oid

    def test_valid_empty_csv_header_only_replaces_with_zero_rows(
        self,
        pg_engine: Engine,
        pg_conn_url: str,
        pg_reset: Callable[[], None],
        gcs_store: FakeGCSStore,
        fake_gcs_hook: FakeGCSHook,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        pg_reset()
        _patch_gcs(monkeypatch, fake_gcs_hook)
        _empty_target(pg_engine)
        oid = _table_oid(pg_conn_url, 'public.empty_target')
        gcs_store.put('bkt', 'empty.csv', b'id,label,amount\n')
        _reader_safe_op('empty.csv', target='public.empty_target').execute({})
        assert _fetch_rows(pg_engine, 'SELECT count(*) FROM public.empty_target') == [
            (0,)
        ]
        assert _table_oid(pg_conn_url, 'public.empty_target') == oid

    def test_valid_empty_jsonl_with_source_schema_replaces_with_zero_rows(
        self,
        pg_engine: Engine,
        pg_conn_url: str,
        pg_reset: Callable[[], None],
        gcs_store: FakeGCSStore,
        fake_gcs_hook: FakeGCSHook,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        pg_reset()
        _patch_gcs(monkeypatch, fake_gcs_hook)
        _empty_target(pg_engine)
        oid = _table_oid(pg_conn_url, 'public.empty_target')
        gcs_store.put('bkt', 'empty.jsonl', b'')
        op = _reader_safe_op(
            'empty.jsonl',
            target='public.empty_target',
            source_schema={'id': 'INT64', 'label': 'STRING', 'amount': 'INT64'},
        )
        op.execute({})
        assert _fetch_rows(pg_engine, 'SELECT count(*) FROM public.empty_target') == [
            (0,)
        ]
        assert _table_oid(pg_conn_url, 'public.empty_target') == oid

    def test_missing_object_and_unmatched_wildcard_fail_closed(
        self,
        pg_engine: Engine,
        pg_reset: Callable[[], None],
        gcs_store: FakeGCSStore,
        fake_gcs_hook: FakeGCSHook,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        pg_reset()
        _patch_gcs(monkeypatch, fake_gcs_hook)
        _empty_target(pg_engine)
        before = _fetch_rows(pg_engine, 'SELECT * FROM public.empty_target ORDER BY id')
        with pytest.raises(FileNotFoundError):
            _reader_safe_op('missing.csv', target='public.empty_target').execute({})
        with pytest.raises(FileNotFoundError):
            _reader_safe_op('none/*.csv', target='public.empty_target').execute({})
        after = _fetch_rows(pg_engine, 'SELECT * FROM public.empty_target ORDER BY id')
        assert after == before

    @pytest.mark.parametrize(
        ('object_name', 'payload', 'kwargs'),
        [
            (
                'zero.csv',
                b'',
                {
                    'source_schema': {
                        'id': 'INT64',
                        'label': 'STRING',
                        'amount': 'INT64',
                    }
                },
            ),
            ('zero.jsonl', b'', {}),
        ],
        ids=['zero_byte_csv_with_schema', 'zero_byte_jsonl_no_schema'],
    )
    def test_zero_byte_csv_and_jsonl_without_schema_fail_closed(
        self,
        object_name: str,
        payload: bytes,
        kwargs: dict[str, Any],
        pg_engine: Engine,
        pg_reset: Callable[[], None],
        gcs_store: FakeGCSStore,
        fake_gcs_hook: FakeGCSHook,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        pg_reset()
        _patch_gcs(monkeypatch, fake_gcs_hook)
        _empty_target(pg_engine)
        before = _fetch_rows(pg_engine, 'SELECT * FROM public.empty_target ORDER BY id')
        gcs_store.put('bkt', object_name, payload)
        op = _reader_safe_op(
            object_name,
            target='public.empty_target',
            **kwargs,
        )
        with pytest.raises(ValueError):
            op.execute({})
        after = _fetch_rows(pg_engine, 'SELECT * FROM public.empty_target ORDER BY id')
        assert after == before

    @pytest.mark.parametrize(
        'columns',
        [
            {'other': pa.array([], type=pa.int32())},
            {
                'id': pa.array([], type=pa.binary()),
                'label': pa.array([], type=pa.string()),
                'amount': pa.array([], type=pa.int64()),
            },
        ],
        ids=['unknown_column', 'incompatible_binary_id'],
    )
    def test_mismatched_empty_parquet_schema_fails_closed(
        self,
        columns: dict[str, pa.Array[Any]],
        pg_engine: Engine,
        pg_reset: Callable[[], None],
        gcs_store: FakeGCSStore,
        fake_gcs_hook: FakeGCSHook,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        pg_reset()
        _patch_gcs(monkeypatch, fake_gcs_hook)
        _empty_target(pg_engine)
        before = _fetch_rows(pg_engine, 'SELECT * FROM public.empty_target ORDER BY id')
        table = pa.table(columns)
        gcs_store.put('bkt', 'bad.parquet', _parquet_bytes(table))
        op = _reader_safe_op('bad.parquet', target='public.empty_target')
        with pytest.raises(ValueError):
            op.execute({})
        after = _fetch_rows(pg_engine, 'SELECT * FROM public.empty_target ORDER BY id')
        assert after == before

    def test_allow_empty_snapshot_false_fails_closed(
        self,
        pg_engine: Engine,
        pg_reset: Callable[[], None],
        gcs_store: FakeGCSStore,
        fake_gcs_hook: FakeGCSHook,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        pg_reset()
        _patch_gcs(monkeypatch, fake_gcs_hook)
        _empty_target(pg_engine)
        before = _fetch_rows(pg_engine, 'SELECT * FROM public.empty_target ORDER BY id')
        gcs_store.put('bkt', 'empty.csv', b'id,label,amount\n')
        op = _reader_safe_op(
            'empty.csv',
            target='public.empty_target',
            allow_empty_snapshot=False,
        )
        with pytest.raises(ValueError, match='allow_empty_snapshot'):
            op.execute({})
        after = _fetch_rows(pg_engine, 'SELECT * FROM public.empty_target ORDER BY id')
        assert after == before


class TestCopyFailuresAndCancellation:
    def test_bad_row_mid_copy_rolls_back_without_dead_tuples(
        self,
        pg_engine: Engine,
        pg_conn_url: str,
        pg_reset: Callable[[], None],
        gcs_store: FakeGCSStore,
        fake_gcs_hook: FakeGCSHook,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        pg_reset()
        _create_target(pg_engine)
        _patch_gcs(monkeypatch, fake_gcs_hook)
        payload = (
            b'id,label\n10,'
            + b'x' * 40
            + b'\nnot-an-int,bad\n'
            + b'11,'
            + b'y' * 40
            + b'\n'
        )
        gcs_store.put('bkt', 'bad.csv', payload)
        old = _target_rows(pg_engine)
        with pytest.raises(psycopg.errors.DataError):
            _reader_safe_op('bad.csv').execute({})
        assert _target_rows(pg_engine) == old
        assert _dead_tuples(pg_conn_url, 'public.target') == 0

    def test_stream_error_rolls_back_and_releases_advisory_lock(
        self,
        pg_engine: Engine,
        pg_conn_url: str,
        pg_reset: Callable[[], None],
        gcs_store: FakeGCSStore,
        fake_gcs_hook: FakeGCSHook,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        pg_reset()
        _create_target(pg_engine)
        payload, _ = _staging_payload('err')
        gcs_store.put('bkt', 'snap.csv', payload)
        oid = _table_oid(pg_conn_url)
        ctl = _StreamController(error=RuntimeError('boom stream'))
        ctl.arm()
        _patch_gcs(monkeypatch, _PausingHook(fake_gcs_hook, ctl))
        old = _target_rows(pg_engine)
        with pytest.raises(RuntimeError, match='boom stream'):
            _reader_safe_op('snap.csv').execute({})
        assert _target_rows(pg_engine) == old
        _wait_until(
            lambda: _snapshot_lock_pid(pg_conn_url, oid) is None,
            what='advisory lock release after stream error',
        )

    def test_cancel_mid_staging_rolls_back_and_retry_succeeds(
        self,
        pg_engine: Engine,
        pg_conn_url: str,
        pg_reset: Callable[[], None],
        gcs_store: FakeGCSStore,
        fake_gcs_hook: FakeGCSHook,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        pg_reset()
        _create_target(pg_engine)
        payload, _ = _staging_payload('cancel')
        gcs_store.put('bkt', 'snap.csv', payload)
        oid = _table_oid(pg_conn_url)
        ctl = _StreamController()
        ctl.arm()
        _patch_gcs(monkeypatch, _PausingHook(fake_gcs_hook, ctl))
        old = _target_rows(pg_engine)
        loader = _Loader(_reader_safe_op('snap.csv'))
        try:
            assert ctl.entered.wait(timeout=10)
            pid = _wait_snapshot_lock_pid(pg_conn_url, oid)
            _cancel_backend(pg_conn_url, pid)
            ctl.release.set()
            loader.thread.join(timeout=15)
            assert not loader.thread.is_alive()
            assert isinstance(loader.error, psycopg.errors.QueryCanceled)
            assert _target_rows(pg_engine) == old
            _wait_until(
                lambda: _snapshot_lock_pid(pg_conn_url, oid) is None,
                what='advisory lock released after cancel',
            )
            retry_payload, retry_rows = _staging_payload('retry', start_id=30)
            gcs_store.put('bkt', 'snap.csv', retry_payload)
            _reader_safe_op('snap.csv').execute({})
            assert _target_rows(pg_engine) == retry_rows
        finally:
            ctl.release.set()
            loader.join()

    def test_cancel_mid_swap_rolls_back_and_retry_succeeds(
        self,
        pg_engine: Engine,
        pg_conn_url: str,
        pg_reset: Callable[[], None],
        gcs_store: FakeGCSStore,
        fake_gcs_hook: FakeGCSHook,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        pg_reset()
        _create_target(pg_engine)
        payload, _ = _staging_payload('cancel')
        gcs_store.put('bkt', 'snap.csv', payload)
        _patch_gcs(monkeypatch, fake_gcs_hook)
        oid = _table_oid(pg_conn_url)
        old = _target_rows(pg_engine)
        _install_barrier(pg_conn_url, 'public.target', _BARRIER_KEY)
        barrier_conn: psycopg.Connection[Any] | None = None
        loader: _Loader | None = None
        try:
            barrier_conn, barrier_pid = _hold_barrier(pg_conn_url, _BARRIER_KEY)
            loader = _Loader(_reader_safe_op('snap.csv'))
            pid = _wait_blocked_on_barrier(pg_conn_url, oid, barrier_pid)
            _cancel_backend(pg_conn_url, pid)
            loader.join()
            assert isinstance(loader.error, psycopg.errors.QueryCanceled)
            assert _target_rows(pg_engine) == old
            _wait_until(
                lambda: _snapshot_lock_pid(pg_conn_url, oid) is None,
                what='advisory lock released after swap cancel',
            )
            _release_barrier(barrier_conn, _BARRIER_KEY)
            barrier_conn = None
            _drop_barrier(pg_conn_url, 'public.target')
            retry_payload, retry_rows = _staging_payload('retry', start_id=30)
            gcs_store.put('bkt', 'snap.csv', retry_payload)
            _reader_safe_op('snap.csv').execute({})
            assert _target_rows(pg_engine) == retry_rows
        finally:
            if barrier_conn is not None:
                _release_barrier(barrier_conn, _BARRIER_KEY)
            if loader is not None:
                loader.join()
            _drop_barrier(pg_conn_url, 'public.target')


class TestConcurrentWriters:
    def test_serialize_writer_lock_and_lock_timeout(
        self,
        pg_engine: Engine,
        pg_conn_url: str,
        pg_reset: Callable[[], None],
        gcs_store: FakeGCSStore,
        fake_gcs_hook: FakeGCSHook,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        pg_reset()
        _create_target(pg_engine)
        w1_payload, _ = _staging_payload('w1', start_id=10)
        w2_payload, w2_rows = _staging_payload('w2', start_id=20)
        gcs_store.put('bkt', 'w1.csv', w1_payload)
        gcs_store.put('bkt', 'w2.csv', w2_payload)
        oid = _table_oid(pg_conn_url)
        ctl = _StreamController()
        ctl.arm()
        _patch_gcs(monkeypatch, _PausingHook(fake_gcs_hook, ctl))
        old = _target_rows(pg_engine)
        loader1: _Loader | None = None
        loader2: _Loader | None = None
        try:
            loader1 = _Loader(_reader_safe_op('w1.csv'))
            assert ctl.entered.wait(timeout=10)
            holder = _wait_snapshot_lock_pid(pg_conn_url, oid)
            loader2 = _Loader(_reader_safe_op('w2.csv'))
            _wait_for_value(
                lambda: _waiter_on_snapshot_lock(pg_conn_url, oid, holder),
                what='writer2 waiting on advisory lock',
            )
            with pytest.raises(psycopg.errors.LockNotAvailable):
                _reader_safe_op('w2.csv', lock_timeout='150ms').execute({})
            assert _target_rows(pg_engine) == old
            ctl.release.set()
            assert loader1.wait() == 'public.target'
            assert loader2.wait() == 'public.target'
            assert _target_rows(pg_engine) == w2_rows
        finally:
            ctl.release.set()
            if loader1 is not None:
                loader1.join()
            if loader2 is not None:
                loader2.join()

    def test_fail_fast_writer_lock_rejects_concurrent_writer(
        self,
        pg_engine: Engine,
        pg_conn_url: str,
        pg_reset: Callable[[], None],
        gcs_store: FakeGCSStore,
        fake_gcs_hook: FakeGCSHook,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        pg_reset()
        _create_target(pg_engine)
        w1_payload, w1_rows = _staging_payload('w1', start_id=10)
        w2_payload, _ = _staging_payload('w2', start_id=20)
        gcs_store.put('bkt', 'w1.csv', w1_payload)
        gcs_store.put('bkt', 'w2.csv', w2_payload)
        oid = _table_oid(pg_conn_url)
        ctl = _StreamController()
        ctl.arm()
        _patch_gcs(monkeypatch, _PausingHook(fake_gcs_hook, ctl))
        old = _target_rows(pg_engine)
        loader1: _Loader | None = None
        try:
            loader1 = _Loader(_reader_safe_op('w1.csv'))
            assert ctl.entered.wait(timeout=10)
            _wait_snapshot_lock_pid(pg_conn_url, oid)
            op2 = _reader_safe_op('w2.csv', replace_writer_lock='fail_fast')
            with pytest.raises(ConcurrentSnapshotReplaceError):
                op2.execute({})
            assert _target_rows(pg_engine) == old
            assert loader1.thread.is_alive()
            ctl.release.set()
            assert loader1.wait() == 'public.target'
            assert _target_rows(pg_engine) == w1_rows
        finally:
            ctl.release.set()
            if loader1 is not None:
                loader1.join()


class TestForeignKeys:
    def test_fk_child_target_valid_and_dangling_parent(
        self,
        pg_engine: Engine,
        pg_reset: Callable[[], None],
        gcs_store: FakeGCSStore,
        fake_gcs_hook: FakeGCSHook,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        pg_reset()
        _patch_gcs(monkeypatch, fake_gcs_hook)
        _exec_sql(
            pg_engine,
            'CREATE TABLE public.fk_parent (id INTEGER PRIMARY KEY)',
            'INSERT INTO public.fk_parent VALUES (1), (2)',
            'CREATE TABLE public.fk_child_target '
            '(id INTEGER PRIMARY KEY, parent_id INTEGER NOT NULL '
            'REFERENCES public.fk_parent(id))',
            'INSERT INTO public.fk_child_target VALUES (10, 1)',
        )
        gcs_store.put('bkt', 'valid.csv', b'id,parent_id\n20,2\n')
        _reader_safe_op('valid.csv', target='public.fk_child_target').execute({})
        query = 'SELECT id, parent_id FROM public.fk_child_target ORDER BY id'
        assert _fetch_rows(pg_engine, query) == [(20, 2)]
        gcs_store.put('bkt', 'bad.csv', b'id,parent_id\n30,99\n')
        with pytest.raises(psycopg.errors.ForeignKeyViolation):
            _reader_safe_op('bad.csv', target='public.fk_child_target').execute({})
        assert _fetch_rows(pg_engine, query) == [(20, 2)]

    def test_fk_parent_target_no_action_blocks_delete(
        self,
        pg_engine: Engine,
        pg_reset: Callable[[], None],
        gcs_store: FakeGCSStore,
        fake_gcs_hook: FakeGCSHook,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        pg_reset()
        _patch_gcs(monkeypatch, fake_gcs_hook)
        _exec_sql(
            pg_engine,
            'CREATE TABLE public.fk_parent_target '
            '(id INTEGER PRIMARY KEY, label TEXT NOT NULL)',
            "INSERT INTO public.fk_parent_target VALUES (1, 'a'), (2, 'b')",
            'CREATE TABLE public.fk_no_action '
            '(parent_id INTEGER NOT NULL REFERENCES public.fk_parent_target(id))',
            'INSERT INTO public.fk_no_action VALUES (1)',
        )
        contract = (
            'SELECT p.id, p.label FROM public.fk_parent_target p '
            'JOIN public.fk_no_action c ON c.parent_id = p.id ORDER BY p.id'
        )
        gcs_store.put('bkt', 'parent.csv', b'id,label\n1,updated\n3,new\n')
        with pytest.raises(psycopg.errors.ForeignKeyViolation):
            _reader_safe_op('parent.csv', target='public.fk_parent_target').execute({})
        assert _fetch_rows(pg_engine, contract) == [(1, 'a')]
        all_rows = _fetch_rows(
            pg_engine,
            'SELECT id, label FROM public.fk_parent_target ORDER BY id',
        )
        assert all_rows == [(1, 'a'), (2, 'b')]

    def test_fk_parent_target_deferred_check_passes_and_fails(
        self,
        pg_engine: Engine,
        pg_reset: Callable[[], None],
        gcs_store: FakeGCSStore,
        fake_gcs_hook: FakeGCSHook,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        pg_reset()
        _patch_gcs(monkeypatch, fake_gcs_hook)
        _exec_sql(
            pg_engine,
            'CREATE TABLE public.fk_def_parent_target '
            '(id INTEGER PRIMARY KEY, label TEXT NOT NULL)',
            "INSERT INTO public.fk_def_parent_target VALUES (1, 'a'), (2, 'b')",
            'CREATE TABLE public.fk_deferred '
            '(parent_id INTEGER NOT NULL REFERENCES public.fk_def_parent_target(id) '
            'DEFERRABLE INITIALLY DEFERRED)',
            'INSERT INTO public.fk_deferred VALUES (1)',
        )
        query = 'SELECT id, label FROM public.fk_def_parent_target ORDER BY id'
        gcs_store.put('bkt', 'keep.csv', b'id,label\n1,a2\n3,new\n')
        _reader_safe_op('keep.csv', target='public.fk_def_parent_target').execute({})
        assert _fetch_rows(pg_engine, query) == [(1, 'a2'), (3, 'new')]
        assert _fetch_rows(
            pg_engine,
            'SELECT parent_id FROM public.fk_deferred ORDER BY parent_id',
        ) == [(1,)]
        gcs_store.put('bkt', 'drop.csv', b'id,label\n2,b2\n3,new\n')
        with pytest.raises(psycopg.errors.ForeignKeyViolation):
            _reader_safe_op(
                'drop.csv', target='public.fk_def_parent_target'
            ).execute({})
        assert _fetch_rows(pg_engine, query) == [(1, 'a2'), (3, 'new')]

    def test_fk_parent_target_on_delete_cascade(
        self,
        pg_engine: Engine,
        pg_reset: Callable[[], None],
        gcs_store: FakeGCSStore,
        fake_gcs_hook: FakeGCSHook,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        pg_reset()
        _patch_gcs(monkeypatch, fake_gcs_hook)
        _exec_sql(
            pg_engine,
            'CREATE TABLE public.fk_cascade_parent_target '
            '(id INTEGER PRIMARY KEY, label TEXT NOT NULL)',
            "INSERT INTO public.fk_cascade_parent_target VALUES (1, 'a'), (2, 'b')",
            'CREATE TABLE public.fk_cascade_child '
            '(parent_id INTEGER NOT NULL '
            'REFERENCES public.fk_cascade_parent_target(id) ON DELETE CASCADE)',
            'INSERT INTO public.fk_cascade_child VALUES (1)',
        )
        gcs_store.put('bkt', 'cascade.csv', b'id,label\n1,a2\n3,new\n')
        _reader_safe_op(
            'cascade.csv', target='public.fk_cascade_parent_target'
        ).execute({})
        parent_rows = _fetch_rows(
            pg_engine,
            'SELECT id, label FROM public.fk_cascade_parent_target ORDER BY id',
        )
        assert parent_rows == [(1, 'a2'), (3, 'new')]
        # Transactional DELETE fans out ON DELETE CASCADE and is not undone by
        # reinserting the same parent key, so referencing child rows are removed.
        assert (
            _fetch_rows(pg_engine, 'SELECT parent_id FROM public.fk_cascade_child')
            == []
        )


class TestTriggers:
    def test_row_triggers_fire_on_target_and_not_truncate(
        self,
        pg_engine: Engine,
        pg_reset: Callable[[], None],
        gcs_store: FakeGCSStore,
        fake_gcs_hook: FakeGCSHook,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        pg_reset()
        _patch_gcs(monkeypatch, fake_gcs_hook)
        row_fn = (
            'CREATE FUNCTION public._trig_log_row() RETURNS trigger '
            'LANGUAGE plpgsql AS $fn$ BEGIN '
            "IF TG_OP = 'DELETE' THEN "
            'INSERT INTO public.trig_log (evt, row_id, val) '
            "VALUES (TG_WHEN || '_DELETE', OLD.id, OLD.val); RETURN OLD; END IF; "
            'INSERT INTO public.trig_log (evt, row_id, val) '
            "VALUES (TG_WHEN || '_INSERT', NEW.id, NEW.val); RETURN NEW; END $fn$"
        )
        trunc_fn = (
            'CREATE FUNCTION public._trig_log_truncate() RETURNS trigger '
            'LANGUAGE plpgsql AS $fn$ BEGIN '
            'INSERT INTO public.trig_log (evt, row_id, val) '
            "VALUES (TG_WHEN || '_TRUNCATE', NULL, TG_OP); RETURN NULL; END $fn$"
        )
        _exec_sql(
            pg_engine,
            'CREATE TABLE public.trig_target '
            '(id INTEGER PRIMARY KEY, val TEXT NOT NULL)',
            "INSERT INTO public.trig_target VALUES (1, 'old1'), (2, 'old2')",
            'CREATE TABLE public.trig_log '
            '(seq SERIAL PRIMARY KEY, evt TEXT NOT NULL, row_id INTEGER, val TEXT)',
            row_fn,
            trunc_fn,
            'CREATE TRIGGER trg_bd BEFORE DELETE ON public.trig_target '
            'FOR EACH ROW EXECUTE FUNCTION public._trig_log_row()',
            'CREATE TRIGGER trg_ad AFTER DELETE ON public.trig_target '
            'FOR EACH ROW EXECUTE FUNCTION public._trig_log_row()',
            'CREATE TRIGGER trg_bi BEFORE INSERT ON public.trig_target '
            'FOR EACH ROW EXECUTE FUNCTION public._trig_log_row()',
            'CREATE TRIGGER trg_ai AFTER INSERT ON public.trig_target '
            'FOR EACH ROW EXECUTE FUNCTION public._trig_log_row()',
            'CREATE TRIGGER trg_bt BEFORE TRUNCATE ON public.trig_target '
            'FOR EACH STATEMENT EXECUTE FUNCTION public._trig_log_truncate()',
            'CREATE TRIGGER trg_at AFTER TRUNCATE ON public.trig_target '
            'FOR EACH STATEMENT EXECUTE FUNCTION public._trig_log_truncate()',
        )
        gcs_store.put('bkt', 'trig.csv', b'id,val\n3,new1\n4,new2\n')
        _reader_safe_op('trig.csv', target='public.trig_target').execute({})
        rows = _fetch_rows(
            pg_engine,
            'SELECT evt, row_id, val FROM public.trig_log ORDER BY seq',
        )
        expected = sorted([
            ('BEFORE_DELETE', 1, 'old1'),
            ('AFTER_DELETE', 1, 'old1'),
            ('BEFORE_DELETE', 2, 'old2'),
            ('AFTER_DELETE', 2, 'old2'),
            ('BEFORE_INSERT', 3, 'new1'),
            ('AFTER_INSERT', 3, 'new1'),
            ('BEFORE_INSERT', 4, 'new2'),
            ('AFTER_INSERT', 4, 'new2'),
        ])
        assert sorted(rows) == expected
        assert len(rows) == 8
        assert not any('TRUNCATE' in str(row[0]) for row in rows)

    def test_suppressing_before_insert_trigger_aborts_and_rolls_back(
        self,
        pg_engine: Engine,
        pg_reset: Callable[[], None],
        gcs_store: FakeGCSStore,
        fake_gcs_hook: FakeGCSHook,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        pg_reset()
        _create_target(pg_engine)
        _patch_gcs(monkeypatch, fake_gcs_hook)
        _exec_sql(
            pg_engine,
            'CREATE FUNCTION public._suppress_insert() RETURNS trigger '
            'LANGUAGE plpgsql AS $fn$ BEGIN RETURN NULL; END $fn$',
            'CREATE TRIGGER trg_suppress BEFORE INSERT ON public.target '
            'FOR EACH ROW EXECUTE FUNCTION public._suppress_insert()',
        )
        gcs_store.put('bkt', 'snap.csv', b'id,label\n30,new1\n31,new2\n')
        old = _target_rows(pg_engine)
        with pytest.raises(ValueError, match='0 rows were inserted'):
            _reader_safe_op('snap.csv').execute({})
        assert _target_rows(pg_engine) == old


class TestSequences:
    def test_serial_sequence_and_explicit_ids(
        self,
        pg_engine: Engine,
        pg_reset: Callable[[], None],
        gcs_store: FakeGCSStore,
        fake_gcs_hook: FakeGCSHook,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        pg_reset()
        _patch_gcs(monkeypatch, fake_gcs_hook)
        _exec_sql(
            pg_engine,
            'CREATE TABLE public.seq_target '
            '(id SERIAL PRIMARY KEY, label TEXT NOT NULL)',
            "INSERT INTO public.seq_target (label) VALUES ('init1'), ('init2'), ('init3')",
        )
        gcs_store.put('bkt', 'labels.csv', b'label\nnew1\nnew2\n')
        _reader_safe_op('labels.csv', target='public.seq_target').execute({})
        rows = _fetch_rows(
            pg_engine,
            'SELECT id, label FROM public.seq_target ORDER BY id',
        )
        assert rows == [(4, 'new1'), (5, 'new2')]
        assert _fetch_rows(
            pg_engine,
            'SELECT last_value FROM public.seq_target_id_seq',
        ) == [(5,)]
        gcs_store.put('bkt', 'explicit.csv', b'id,label\n100,x\n101,y\n')
        _reader_safe_op('explicit.csv', target='public.seq_target').execute({})
        rows = _fetch_rows(
            pg_engine,
            'SELECT id, label FROM public.seq_target ORDER BY id',
        )
        assert rows == [(100, 'x'), (101, 'y')]
        assert _fetch_rows(
            pg_engine,
            'SELECT last_value FROM public.seq_target_id_seq',
        ) == [(5,)]

    def test_identity_sequence_advances_by_exactly_n(
        self,
        pg_engine: Engine,
        pg_reset: Callable[[], None],
        gcs_store: FakeGCSStore,
        fake_gcs_hook: FakeGCSHook,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        pg_reset()
        _patch_gcs(monkeypatch, fake_gcs_hook)
        _exec_sql(
            pg_engine,
            'CREATE TABLE public.identity_target '
            '(id INTEGER GENERATED BY DEFAULT AS IDENTITY PRIMARY KEY, '
            'label TEXT NOT NULL)',
            "INSERT INTO public.identity_target (label) VALUES ('a'), ('b'), ('c')",
        )
        gcs_store.put('bkt', 'labels.csv', b'label\nd\ne\n')
        _reader_safe_op('labels.csv', target='public.identity_target').execute({})
        assert _fetch_rows(
            pg_engine,
            'SELECT id, label FROM public.identity_target ORDER BY id',
        ) == [(4, 'd'), (5, 'e')]
        assert _fetch_rows(
            pg_engine,
            'SELECT last_value FROM public.identity_target_id_seq',
        ) == [(5,)]


class TestPartitionedAndMissingTarget:
    def test_partitioned_target_replaces_rows_without_partition_ddl(
        self,
        pg_engine: Engine,
        pg_conn_url: str,
        pg_reset: Callable[[], None],
        gcs_store: FakeGCSStore,
        fake_gcs_hook: FakeGCSHook,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        pg_reset()
        _patch_gcs(monkeypatch, fake_gcs_hook)
        _exec_sql(
            pg_engine,
            'CREATE TABLE public.part_target '
            '(id INTEGER NOT NULL, region TEXT NOT NULL) PARTITION BY RANGE (id)',
            'CREATE TABLE public.part_target_p1 PARTITION OF public.part_target '
            'FOR VALUES FROM (0) TO (100)',
            'CREATE TABLE public.part_target_p2 PARTITION OF public.part_target '
            'FOR VALUES FROM (100) TO (200)',
            "INSERT INTO public.part_target VALUES (1, 'old-a'), (101, 'old-b')",
        )
        oids = [
            _table_oid(pg_conn_url, table)
            for table in (
                'public.part_target',
                'public.part_target_p1',
                'public.part_target_p2',
            )
        ]
        gcs_store.put(
            'bkt',
            'part.csv',
            b'id,region\n10,new-a\n20,new-b\n110,new-c\n',
        )
        _install_barrier(
            pg_conn_url,
            'public.part_target',
            _BARRIER_KEY,
            per_row=True,
        )
        barrier_conn: psycopg.Connection[Any] | None = None
        loader: _Loader | None = None
        try:
            barrier_conn, barrier_pid = _hold_barrier(pg_conn_url, _BARRIER_KEY)
            loader = _Loader(_reader_safe_op('part.csv', target='public.part_target'))
            _wait_blocked_on_barrier(pg_conn_url, oids[0], barrier_pid)
            modes: set[str] = set()
            for oid in oids:
                locks = _relation_locks(pg_conn_url, oid)
                modes |= {mode for _, mode, _ in locks}
            assert not (modes & _FORBIDDEN_MODES)
            assert 'RowExclusiveLock' in modes
            _release_barrier(barrier_conn, _BARRIER_KEY)
            barrier_conn = None
            assert loader.wait() == 'public.part_target'
            after_oids = [
                _table_oid(pg_conn_url, table)
                for table in (
                    'public.part_target',
                    'public.part_target_p1',
                    'public.part_target_p2',
                )
            ]
            assert after_oids == oids
            assert _fetch_rows(
                pg_engine,
                'SELECT id, region FROM public.part_target ORDER BY id',
            ) == [(10, 'new-a'), (20, 'new-b'), (110, 'new-c')]
            assert _fetch_rows(
                pg_engine,
                'SELECT id FROM public.part_target '
                "WHERE tableoid = 'public.part_target_p1'::regclass ORDER BY id",
            ) == [(10,), (20,)]
            assert _fetch_rows(
                pg_engine,
                'SELECT id FROM public.part_target '
                "WHERE tableoid = 'public.part_target_p2'::regclass ORDER BY id",
            ) == [(110,)]
        finally:
            if barrier_conn is not None:
                _release_barrier(barrier_conn, _BARRIER_KEY)
            if loader is not None:
                loader.join()
            _drop_barrier(pg_conn_url, 'public.part_target')

    def test_missing_target_raises_without_creating_table(
        self,
        pg_engine: Engine,
        pg_reset: Callable[[], None],
        gcs_store: FakeGCSStore,
        fake_gcs_hook: FakeGCSHook,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        pg_reset()
        _patch_gcs(monkeypatch, fake_gcs_hook)
        gcs_store.put('bkt', 'snap.csv', b'id,label\n1,new\n')
        op = _reader_safe_op('snap.csv', target='public.absent_target')
        with pytest.raises(ValueError, match='missing'):
            op.execute({})
        assert _fetch_rows(
            pg_engine,
            "SELECT to_regclass('public.absent_target')",
        ) == [(None,)]


class _BenchReader:
    def __init__(self, conn_url: str, query: str) -> None:
        self._conn_url = conn_url
        self._query = query
        self._stop = threading.Event()
        self.ready = threading.Event()
        self.first_done = threading.Event()
        self._lock = threading.Lock()
        self.latencies: list[float] = []
        self.values: list[tuple[Any, ...]] = []
        self.errors: list[BaseException] = []
        self._thread = threading.Thread(target=self._run, daemon=True)
        self._thread.start()

    def _run(self) -> None:
        try:
            with (
                psycopg.connect(self._conn_url, autocommit=True) as conn,
                conn.cursor() as cur,
            ):
                self.ready.set()
                while not self._stop.is_set():
                    t0 = time.perf_counter()
                    try:
                        cur.execute(cast('Any', self._query))
                        row = cur.fetchone()
                    except BaseException as exc:  # noqa: BLE001
                        with self._lock:
                            self.errors.append(exc)
                        break
                    elapsed = time.perf_counter() - t0
                    with self._lock:
                        self.latencies.append(elapsed)
                        self.values.append(tuple(row) if row else ())
                    self.first_done.set()
        except BaseException as exc:  # noqa: BLE001
            with self._lock:
                self.errors.append(exc)

    def stop(self) -> tuple[list[float], list[tuple[Any, ...]], list[BaseException]]:
        self._stop.set()
        self._thread.join(timeout=15)
        with self._lock:
            return list(self.latencies), list(self.values), list(self.errors)


class _AELWatcher:
    def __init__(self, conn_url: str, oid: int) -> None:
        self._conn_url = conn_url
        self._oid = oid
        self._stop = threading.Event()
        self.ready = threading.Event()
        self._lock = threading.Lock()
        self.sightings = 0
        self.first: float | None = None
        self.last: float | None = None
        self.error: BaseException | None = None
        self._thread = threading.Thread(target=self._run, daemon=True)
        self._thread.start()

    def _run(self) -> None:
        try:
            with (
                psycopg.connect(self._conn_url, autocommit=True) as conn,
                conn.cursor() as cur,
            ):
                self.ready.set()
                while not self._stop.is_set():
                    cur.execute(
                        "SELECT 1 FROM pg_locks WHERE locktype = 'relation' "
                        "AND relation = %s AND mode = 'AccessExclusiveLock' LIMIT 1",
                        (self._oid,),
                    )
                    if cur.fetchone() is not None:
                        now = time.perf_counter()
                        with self._lock:
                            self.sightings += 1
                            if self.first is None:
                                self.first = now
                            self.last = now
                    self._stop.wait(0.0005)
        except BaseException as exc:  # noqa: BLE001
            self.error = exc

    def stop(self) -> tuple[int, float, BaseException | None]:
        self._stop.set()
        self._thread.join(timeout=10)
        with self._lock:
            if self.sightings == 0 or self.first is None or self.last is None:
                return 0, 0.0, self.error
            elapsed_ms = max((self.last - self.first) * 1000.0, 0.5)
            return self.sightings, round(elapsed_ms, 3), self.error


def _bench_reset(pg_engine: Engine) -> None:
    _exec_sql(
        pg_engine,
        'DROP TABLE IF EXISTS public.bench_target',
        'CREATE TABLE public.bench_target '
        '(id INTEGER PRIMARY KEY, grp TEXT NOT NULL, '
        'amount BIGINT NOT NULL, payload TEXT NOT NULL)',
        'CREATE INDEX bench_target_grp_idx ON public.bench_target (grp)',
        'INSERT INTO public.bench_target (id, grp, amount, payload) '
        "SELECT g, CASE WHEN mod(g, 2) = 0 THEN 'even' ELSE 'odd' END, "
        "g, repeat('p', 40) FROM generate_series(1, 20000) AS g",
    )


def _bench_csv() -> bytes:
    lines = ['id,grp,amount,payload\n']
    for row_id in range(10001, 30001):
        grp = 'even' if row_id % 2 == 0 else 'odd'
        amount = row_id + 100000
        lines.append(f'{row_id},{grp},{amount},{"p" * 40}\n')
    return ''.join(lines).encode('utf-8')


def _bench_load(
    pg_engine: Engine,
    pg_conn_url: str,
    *,
    reader_safe: bool,
    old_pair: tuple[int, int],
    new_pair: tuple[int, int],
) -> dict[str, Any]:
    _bench_reset(pg_engine)
    oid = _table_oid(pg_conn_url, 'public.bench_target')
    query = 'SELECT count(*)::bigint, sum(amount)::bigint FROM public.bench_target'
    reader = _BenchReader(pg_conn_url, query)
    watcher = _AELWatcher(pg_conn_url, oid)
    lsn_before = ''
    lsn_after = ''
    elapsed_ms = 0.0
    try:
        assert reader.ready.wait(timeout=10)
        assert reader.first_done.wait(timeout=10)
        assert watcher.ready.wait(timeout=10)
        lsn_rows = _query_rows(pg_conn_url, 'SELECT pg_current_wal_lsn()::text')
        lsn_before = str(lsn_rows[0][0])
        op = (
            _reader_safe_op('bench.csv', target='public.bench_target')
            if reader_safe
            else _legacy_replace_op('bench.csv', target='public.bench_target')
        )
        t0 = time.perf_counter()
        op.execute({})
        elapsed_ms = (time.perf_counter() - t0) * 1000.0
        lsn_rows = _query_rows(pg_conn_url, 'SELECT pg_current_wal_lsn()::text')
        lsn_after = str(lsn_rows[0][0])
    finally:
        latencies, values, reader_errors = reader.stop()
        sightings, ael_ms, watcher_error = watcher.stop()
    assert watcher_error is None
    wal_rows = _query_rows(
        pg_conn_url,
        'SELECT pg_wal_lsn_diff(%s::pg_lsn, %s::pg_lsn)',
        (lsn_after, lsn_before),
    )
    wal_bytes = int(wal_rows[0][0])
    dead = _dead_tuples(pg_conn_url, 'public.bench_target')
    final = _fetch_rows(
        pg_engine,
        'SELECT count(*), sum(amount), min(id), max(id) FROM public.bench_target',
    )[0]
    assert final == (20000, new_pair[1], 10001, 30000)
    assert latencies
    assert not reader_errors
    assert set(values) <= {old_pair, new_pair}
    ordered = sorted(latencies)
    p95 = ordered[min(len(ordered) - 1, int(len(ordered) * 0.95))]
    return {
        'reader_p95_ms': round(p95 * 1000.0, 3),
        'reader_max_ms': round(ordered[-1] * 1000.0, 3),
        'reader_queries': len(latencies),
        'reader_errors': len(reader_errors),
        'access_exclusive_ms': ael_ms,
        'access_exclusive_sightings': sightings,
        'wal_bytes': wal_bytes,
        'dead_tuples': dead,
        'elapsed_ms': round(elapsed_ms, 3),
    }


class TestBenchmark:
    def test_reader_safe_vs_truncate_benchmark_20k(
        self,
        pg_engine: Engine,
        pg_conn_url: str,
        pg_reset: Callable[[], None],
        gcs_store: FakeGCSStore,
        fake_gcs_hook: FakeGCSHook,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        pg_reset()
        _patch_gcs(monkeypatch, fake_gcs_hook)
        gcs_store.put('bkt', 'bench.csv', _bench_csv())
        old_sum = sum(range(1, 20001))
        new_sum = sum(row_id + 100000 for row_id in range(10001, 30001))
        old_pair, new_pair = (20000, old_sum), (20000, new_sum)
        safe = _bench_load(
            pg_engine,
            pg_conn_url,
            reader_safe=True,
            old_pair=old_pair,
            new_pair=new_pair,
        )
        legacy = _bench_load(
            pg_engine,
            pg_conn_url,
            reader_safe=False,
            old_pair=old_pair,
            new_pair=new_pair,
        )
        result = {
            'rows': 20000,
            'reader_safe': safe,
            'legacy_truncate': legacy,
        }
        print(  # noqa: T201
            'BENCHMARK_RESULT:' + json.dumps(result, sort_keys=True),
            flush=True,
        )
        assert safe['access_exclusive_sightings'] == 0
        assert legacy['access_exclusive_sightings'] > 0
        assert safe['reader_errors'] == 0
        assert legacy['reader_errors'] == 0
        assert safe['reader_queries'] > 0
        assert legacy['reader_queries'] > 0
        assert safe['dead_tuples'] >= 19000
        assert legacy['dead_tuples'] <= 100
        assert safe['wal_bytes'] > 0
        assert legacy['wal_bytes'] > 0
