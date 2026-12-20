"""PostgreSQL 16 integration tests for MultiTransferOperator (#24)."""

from __future__ import annotations

import copy
import threading
import types
from typing import TYPE_CHECKING, Any, cast

import psycopg
import pytest
from sqlalchemy import text

from airsql import _recovery as recovery
from airsql.transfers import _common as cmn
from airsql.transfers import gcs_postgres
from airsql.transfers.multi import MultiTransferOperator

if TYPE_CHECKING:
    from collections.abc import Callable

    from airflow.sdk import Context
    from sqlalchemy import Engine

    from tests.integration.conftest import FakeGCSHook, FakeGCSStore

pytestmark = pytest.mark.integration

_THIRTY_TABLES = 30
_ROWS_PER_BENCH_TABLE = 600
_CONCURRENT_FF_TABLES = 8


class _InMemoryTaskStateStore:
    """Thread-safe in-memory stand-in for Airflow's task_state_store."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self.data: dict[str, Any] = {}

    def get(self, key: str) -> Any:
        with self._lock:
            val = self.data.get(key)
            return copy.deepcopy(val) if val is not None else None

    def set(self, key: str, value: Any, retention: Any = None) -> None:
        _ = retention
        with self._lock:
            self.data[key] = copy.deepcopy(value)

    def delete(self, key: str) -> None:
        with self._lock:
            self.data.pop(key, None)


class _TrackedConnection:
    """Thin proxy ensuring connection slot release on close or context exit."""

    __slots__ = ('_conn', '_released', '_tracker')

    def __init__(self, conn: Any, tracker: _ConnectionTracker) -> None:
        self._conn = conn
        self._tracker = tracker
        self._released = False

    def __enter__(self) -> _TrackedConnection:
        self._conn.__enter__()
        return self

    def __exit__(self, exc_type: Any, exc_val: Any, exc_tb: Any) -> Any:
        try:
            return self._conn.__exit__(exc_type, exc_val, exc_tb)
        finally:
            self._tracker.release(self)

    def close(self) -> None:
        try:
            self._conn.close()
        finally:
            self._tracker.release(self)

    def __getattr__(self, name: str) -> Any:
        return getattr(self._conn, name)


class _ConnectionTracker:
    """Track active, peak, and total PostgreSQL connections opened via PostgresHook."""

    def __init__(self, overlap_barrier: threading.Barrier | None = None) -> None:
        self._lock = threading.Lock()
        self.active = 0
        self.peak = 0
        self.total = 0
        self._barrier = overlap_barrier
        self._barrier_entered = 0

    def record_open(self, conn: Any) -> _TrackedConnection:
        should_wait = False
        with self._lock:
            self.active += 1
            self.total += 1
            self.peak = max(self.peak, self.active)
            if (
                self._barrier is not None
                and self._barrier_entered < self._barrier.parties
            ):
                self._barrier_entered += 1
                should_wait = True
        tracked = _TrackedConnection(conn, self)
        if should_wait and self._barrier is not None:
            try:
                self._barrier.wait()
            except BaseException:
                tracked.close()
                raise
        return tracked

    def release(self, tracked: _TrackedConnection) -> None:
        with self._lock:
            if tracked._released:
                return
            tracked._released = True
            self.active -= 1

    def install(self, monkeypatch: pytest.MonkeyPatch) -> None:
        hook_cls: Any = cmn.get_postgres_hook_cls()
        orig_get_conn = hook_cls.get_conn

        def _wrapped_get_conn(hook_self: Any) -> _TrackedConnection:
            conn = orig_get_conn(hook_self)
            return self.record_open(conn)

        monkeypatch.setattr(hook_cls, 'get_conn', _wrapped_get_conn)


def _patch_gcs(monkeypatch: pytest.MonkeyPatch, fake_gcs_hook: FakeGCSHook) -> None:
    monkeypatch.setattr(
        'airsql.transfers._pg_copy.GCSHook',
        lambda *args, **kwargs: fake_gcs_hook,
    )


def _make_ti_context(
    store: _InMemoryTaskStateStore,
    *,
    dag_id: str,
    run_id: str,
    task_id: str,
    try_number: int,
    map_index: int = -1,
) -> Context:
    ti = types.SimpleNamespace(
        dag_id=dag_id,
        run_id=run_id,
        task_id=task_id,
        map_index=map_index,
        try_number=try_number,
    )
    return cast('Context', {'ti': ti, 'task_state_store': store})


def _record_load_calls(
    monkeypatch: pytest.MonkeyPatch,
    *,
    before: Callable[[str], None] | None = None,
    after: Callable[[str, BaseException | None], None] | None = None,
) -> list[str]:
    real_load = gcs_postgres.load_gcs_to_postgres
    lock = threading.Lock()
    calls: list[str] = []

    def _wrapped(*args: Any, **kwargs: Any) -> Any:
        target = str(args[2] if len(args) > 2 else kwargs['target_table'])
        with lock:
            calls.append(target)
        if before is not None:
            before(target)
        err: BaseException | None = None
        try:
            return real_load(*args, **kwargs)
        except BaseException as exc:
            err = exc
            raise
        finally:
            if after is not None:
                after(target, err)

    monkeypatch.setattr(gcs_postgres, 'load_gcs_to_postgres', _wrapped)
    return calls


def _build_csv_payload(table_idx: int, num_rows: int) -> bytes:
    lines = ['id,name,val']
    base = table_idx * 1000
    lines.extend(
        f'{row_id},t{table_idx:02d}_r{row_id},{base + row_id}'
        for row_id in range(1, num_rows + 1)
    )
    return ('\n'.join(lines) + '\n').encode('utf-8')


def _expected_table_stats(table_idx: int, num_rows: int) -> tuple[int, int, int, int]:
    base = table_idx * 1000
    expected_sum = num_rows * base + (num_rows * (num_rows + 1)) // 2
    return (num_rows, 1, num_rows, expected_sum)


def _create_thirty_tables_and_csvs(
    pg_engine: Engine,
    gcs_store: FakeGCSStore,
    num_tables: int,
    num_rows: int,
) -> list[dict[str, Any]]:
    ddl = [
        f'CREATE TABLE public.mt_30_{idx:02d} ('
        'id INTEGER PRIMARY KEY, name TEXT NOT NULL, val INTEGER NOT NULL);'
        for idx in range(num_tables)
    ]
    with pg_engine.begin() as conn:
        conn.execute(text('\n'.join(ddl)))

    transfers: list[dict[str, Any]] = []
    for idx in range(num_tables):
        obj_name = f'mt_30_{idx:02d}.csv'
        table_name = f'public.mt_30_{idx:02d}'
        gcs_store.put('bkt', obj_name, _build_csv_payload(idx, num_rows))
        transfers.append({
            'direction': 'gcs_to_postgres',
            'target_table_name': table_name,
            'object_name': obj_name,
            'replace': True,
        })
    return transfers


def _assert_thirty_tables_state(
    pg_engine: Engine,
    results: list[dict[str, Any]],
    num_tables: int,
    num_rows: int,
) -> None:
    assert [r['index'] for r in results] == list(range(num_tables))
    assert all(r['status'] == 'success' for r in results)
    assert all(r['rows_loaded'] == num_rows for r in results)

    with pg_engine.connect() as conn:
        for idx in range(num_tables):
            stats = conn.execute(
                text(
                    f'SELECT COUNT(*), MIN(id), MAX(id), SUM(val) '  # noqa: S608
                    f'FROM public.mt_30_{idx:02d}'
                )
            ).one()
            assert tuple(stats) == _expected_table_stats(idx, num_rows)
            sample = conn.execute(
                text(
                    f'SELECT id, name, val FROM public.mt_30_{idx:02d} '  # noqa: S608
                    'WHERE id IN (1, :last_id) ORDER BY id'
                ),
                {'last_id': num_rows},
            ).fetchall()
            base = idx * 1000
            assert sample == [
                (1, f't{idx:02d}_r1', base + 1),
                (num_rows, f't{idx:02d}_r{num_rows}', base + num_rows),
            ]


def _create_fail_fast_tables(
    pg_engine: Engine, gcs_store: FakeGCSStore
) -> list[dict[str, Any]]:
    ddl: list[str] = []
    transfers: list[dict[str, Any]] = []
    for idx in range(_CONCURRENT_FF_TABLES):
        tbl = f'public.mt_ff_{idx}'
        obj = f'mt_ff_{idx}.csv'
        if idx == 1:
            ddl.append(
                f'CREATE TABLE {tbl} ('
                'id INTEGER PRIMARY KEY, score INTEGER NOT NULL CHECK (score > 0));'
            )
            gcs_store.put('bkt', obj, b'id,score\n1,10\n2,-5\n')
        else:
            ddl.append(
                f'CREATE TABLE {tbl} (id INTEGER PRIMARY KEY, name TEXT NOT NULL);'
            )
            gcs_store.put(
                'bkt',
                obj,
                f'id,name\n1,t{idx}_a\n2,t{idx}_b\n'.encode(),
            )
        transfers.append({
            'direction': 'gcs_to_postgres',
            'target_table_name': tbl,
            'object_name': obj,
            'replace': True,
        })
    with pg_engine.begin() as conn:
        conn.execute(text('\n'.join(ddl)))
    return transfers


def _read_ff_counts(pg_engine: Engine) -> dict[str, int]:
    with pg_engine.connect() as conn:
        return {
            f'public.mt_ff_{idx}': int(
                conn.execute(
                    text(f'SELECT COUNT(*) FROM public.mt_ff_{idx}')  # noqa: S608
                ).scalar_one()
            )
            for idx in range(_CONCURRENT_FF_TABLES)
        }


def _assert_ff_final_rows(pg_engine: Engine) -> None:
    with pg_engine.connect() as conn:
        for idx in range(_CONCURRENT_FF_TABLES):
            if idx == 1:
                assert conn.execute(
                    text('SELECT id, score FROM public.mt_ff_1 ORDER BY id')
                ).fetchall() == [(1, 10), (2, 20)]
            else:
                assert conn.execute(
                    text(
                        f'SELECT id, name FROM public.mt_ff_{idx} ORDER BY id'  # noqa: S608
                    )
                ).fetchall() == [(1, f't{idx}_a'), (2, f't{idx}_b')]


class TestMultiTransferPostgres:
    """#24: MultiTransferOperator failure modes against real PostgreSQL 16."""

    def test_continue_on_item_failure_commits_valid_items_and_raises(
        self,
        pg_engine: Engine,
        pg_reset: Callable[[], None],
        gcs_store: FakeGCSStore,
        fake_gcs_hook: FakeGCSHook,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        pg_reset()
        _patch_gcs(monkeypatch, fake_gcs_hook)

        with pg_engine.begin() as conn:
            conn.execute(
                text("""
                CREATE TABLE public.mt_valid_0 (
                    id INTEGER PRIMARY KEY,
                    name TEXT NOT NULL
                );
                CREATE TABLE public.mt_fail_1 (
                    id INTEGER PRIMARY KEY,
                    score INTEGER NOT NULL CHECK (score > 0)
                );
                INSERT INTO public.mt_fail_1 (id, score) VALUES (99, 100);
                CREATE TABLE public.mt_valid_2 (
                    id INTEGER PRIMARY KEY,
                    name TEXT NOT NULL
                );
            """)
            )

        gcs_store.put('bkt', 'item0.csv', b'id,name\n1,alpha\n2,beta\n')
        gcs_store.put('bkt', 'item1_bad.csv', b'id,score\n1,10\n2,-5\n')
        gcs_store.put('bkt', 'item2.csv', b'id,name\n10,gamma\n')

        op = MultiTransferOperator(
            task_id='mt_continue',
            on_item_failure='continue',
            postgres_conn_id='postgres_default',
            bucket_name='bkt',
            transfers=[
                {
                    'direction': 'gcs_to_postgres',
                    'target_table_name': 'public.mt_valid_0',
                    'object_name': 'item0.csv',
                },
                {
                    'direction': 'gcs_to_postgres',
                    'target_table_name': 'public.mt_fail_1',
                    'object_name': 'item1_bad.csv',
                },
                {
                    'direction': 'gcs_to_postgres',
                    'target_table_name': 'public.mt_valid_2',
                    'object_name': 'item2.csv',
                },
            ],
        )

        with pytest.raises(
            RuntimeError,
            match=r'1/3 transfer\(s\) failed: item 1 \(public\.mt_fail_1\):',
        ):
            op.execute({})

        assert [r['status'] for r in op.last_results] == [
            'success',
            'failed',
            'success',
        ]

        with pg_engine.connect() as conn:
            rows_0 = conn.execute(
                text('SELECT id, name FROM public.mt_valid_0 ORDER BY id')
            ).fetchall()
            rows_1 = conn.execute(
                text('SELECT id, score FROM public.mt_fail_1 ORDER BY id')
            ).fetchall()
            rows_2 = conn.execute(
                text('SELECT id, name FROM public.mt_valid_2 ORDER BY id')
            ).fetchall()

        assert rows_0 == [(1, 'alpha'), (2, 'beta')]
        assert rows_1 == [(99, 100)]
        assert rows_2 == [(10, 'gamma')]

    def test_fail_fast_stops_immediately_before_later_items(
        self,
        pg_engine: Engine,
        pg_reset: Callable[[], None],
        gcs_store: FakeGCSStore,
        fake_gcs_hook: FakeGCSHook,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        pg_reset()
        _patch_gcs(monkeypatch, fake_gcs_hook)

        with pg_engine.begin() as conn:
            conn.execute(
                text("""
                CREATE TABLE public.ff_0 (
                    id INTEGER PRIMARY KEY,
                    name TEXT NOT NULL
                );
                CREATE TABLE public.ff_1 (
                    id INTEGER PRIMARY KEY,
                    score INTEGER NOT NULL CHECK (score > 0)
                );
                CREATE TABLE public.ff_2 (
                    id INTEGER PRIMARY KEY,
                    name TEXT NOT NULL
                );
            """)
            )

        gcs_store.put('bkt', 'ff0.csv', b'id,name\n1,first\n')
        gcs_store.put('bkt', 'ff1_bad.csv', b'id,score\n1,-1\n')
        gcs_store.put('bkt', 'ff2.csv', b'id,name\n2,should_not_run\n')

        op = MultiTransferOperator(
            task_id='mt_fail_fast',
            on_item_failure='fail_fast',
            postgres_conn_id='postgres_default',
            bucket_name='bkt',
            transfers=[
                {
                    'direction': 'gcs_to_postgres',
                    'target_table_name': 'public.ff_0',
                    'object_name': 'ff0.csv',
                },
                {
                    'direction': 'gcs_to_postgres',
                    'target_table_name': 'public.ff_1',
                    'object_name': 'ff1_bad.csv',
                },
                {
                    'direction': 'gcs_to_postgres',
                    'target_table_name': 'public.ff_2',
                    'object_name': 'ff2.csv',
                },
            ],
        )

        with pytest.raises(psycopg.errors.CheckViolation):
            op.execute({})

        assert len(op.last_results) == 1
        assert op.last_results[0]['status'] == 'success'

        with pg_engine.connect() as conn:
            rows_0 = conn.execute(text('SELECT id, name FROM public.ff_0')).fetchall()
            rows_1 = conn.execute(text('SELECT id, score FROM public.ff_1')).fetchall()
            rows_2 = conn.execute(text('SELECT id, name FROM public.ff_2')).fetchall()

        assert rows_0 == [(1, 'first')]
        assert rows_1 == []
        assert rows_2 == []

    def test_checkpoint_crash_and_resume_on_postgres(
        self,
        pg_engine: Engine,
        pg_reset: Callable[[], None],
        gcs_store: FakeGCSStore,
        fake_gcs_hook: FakeGCSHook,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        pg_reset()
        _patch_gcs(monkeypatch, fake_gcs_hook)
        monkeypatch.setattr(recovery, '_read_airflow_version', lambda: '3.4.1')

        with pg_engine.begin() as conn:
            conn.execute(
                text("""
                CREATE TABLE public.mt_ckpt_0 (
                    id INTEGER PRIMARY KEY, name TEXT NOT NULL
                );
                CREATE TABLE public.mt_ckpt_1 (
                    id INTEGER PRIMARY KEY, name TEXT NOT NULL
                );
                CREATE TABLE public.mt_ckpt_2 (
                    id INTEGER PRIMARY KEY,
                    score INTEGER NOT NULL CHECK (score > 0)
                );
                CREATE TABLE public.mt_ckpt_3 (
                    id INTEGER PRIMARY KEY, name TEXT NOT NULL
                );
            """)
            )

        gcs_store.put('bkt', 'ckpt_0.csv', b'id,name\n1,a\n2,b\n')
        gcs_store.put('bkt', 'ckpt_1.csv', b'id,name\n1,c\n2,d\n3,e\n')
        gcs_store.put('bkt', 'ckpt_2.csv', b'id,score\n1,10\n2,-5\n')
        gcs_store.put('bkt', 'ckpt_3.csv', b'id,name\n1,final\n')

        transfers = [
            {
                'direction': 'gcs_to_postgres',
                'target_table_name': 'public.mt_ckpt_0',
                'object_name': 'ckpt_0.csv',
                'replace': True,
            },
            {
                'direction': 'gcs_to_postgres',
                'target_table_name': 'public.mt_ckpt_1',
                'object_name': 'ckpt_1.csv',
                'replace': True,
            },
            {
                'direction': 'gcs_to_postgres',
                'target_table_name': 'public.mt_ckpt_2',
                'object_name': 'ckpt_2.csv',
                'replace': True,
            },
            {
                'direction': 'gcs_to_postgres',
                'target_table_name': 'public.mt_ckpt_3',
                'object_name': 'ckpt_3.csv',
                'replace': True,
            },
        ]

        store = _InMemoryTaskStateStore()
        attempt_1_calls = _record_load_calls(monkeypatch)
        op1 = MultiTransferOperator(
            task_id='mt_ckpt_resume',
            on_item_failure='fail_fast',
            postgres_conn_id='postgres_default',
            bucket_name='bkt',
            transfers=transfers,
        )
        ctx1 = _make_ti_context(
            store,
            dag_id='dag_ckpt_pg',
            run_id='run_1',
            task_id='mt_ckpt_resume',
            try_number=1,
        )
        with pytest.raises(psycopg.errors.CheckViolation):
            op1.execute(ctx1)

        assert attempt_1_calls == [
            'public.mt_ckpt_0',
            'public.mt_ckpt_1',
            'public.mt_ckpt_2',
        ]
        with pg_engine.connect() as conn:
            assert conn.execute(
                text('SELECT id, name FROM public.mt_ckpt_0 ORDER BY id')
            ).fetchall() == [(1, 'a'), (2, 'b')]
            assert conn.execute(
                text('SELECT id, name FROM public.mt_ckpt_1 ORDER BY id')
            ).fetchall() == [(1, 'c'), (2, 'd'), (3, 'e')]
            assert (
                conn.execute(text('SELECT id, score FROM public.mt_ckpt_2')).fetchall()
                == []
            )
            assert (
                conn.execute(text('SELECT id, name FROM public.mt_ckpt_3')).fetchall()
                == []
            )

        gcs_store.put('bkt', 'ckpt_2.csv', b'id,score\n1,10\n2,20\n3,30\n')
        monkeypatch.undo()
        _patch_gcs(monkeypatch, fake_gcs_hook)
        monkeypatch.setattr(recovery, '_read_airflow_version', lambda: '3.4.1')
        attempt_2_calls = _record_load_calls(monkeypatch)

        op2 = MultiTransferOperator(
            task_id='mt_ckpt_resume',
            on_item_failure='fail_fast',
            postgres_conn_id='postgres_default',
            bucket_name='bkt',
            transfers=transfers,
        )
        ctx2 = _make_ti_context(
            store,
            dag_id='dag_ckpt_pg',
            run_id='run_1',
            task_id='mt_ckpt_resume',
            try_number=2,
        )
        results = op2.execute(ctx2)

        assert attempt_2_calls == ['public.mt_ckpt_2', 'public.mt_ckpt_3']
        assert [r['index'] for r in results] == [0, 1, 2, 3]
        assert [r['status'] for r in results] == [
            'success',
            'success',
            'success',
            'success',
        ]
        assert [r['rows_loaded'] for r in results] == [2, 3, 3, 1]
        assert op2.last_results == results

        with pg_engine.connect() as conn:
            assert conn.execute(
                text('SELECT id, name FROM public.mt_ckpt_0 ORDER BY id')
            ).fetchall() == [(1, 'a'), (2, 'b')]
            assert conn.execute(
                text('SELECT id, name FROM public.mt_ckpt_1 ORDER BY id')
            ).fetchall() == [(1, 'c'), (2, 'd'), (3, 'e')]
            assert conn.execute(
                text('SELECT id, score FROM public.mt_ckpt_2 ORDER BY id')
            ).fetchall() == [(1, 10), (2, 20), (3, 30)]
            assert conn.execute(
                text('SELECT id, name FROM public.mt_ckpt_3 ORDER BY id')
            ).fetchall() == [(1, 'final')]

    def test_thirty_independent_tables_serial_and_concurrent(
        self,
        pg_engine: Engine,
        pg_reset: Callable[[], None],
        gcs_store: FakeGCSStore,
        fake_gcs_hook: FakeGCSHook,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        pg_reset()
        _patch_gcs(monkeypatch, fake_gcs_hook)
        transfers = _create_thirty_tables_and_csvs(
            pg_engine, gcs_store, _THIRTY_TABLES, _ROWS_PER_BENCH_TABLE
        )

        tracker_1 = _ConnectionTracker()
        tracker_1.install(monkeypatch)
        op_serial = MultiTransferOperator(
            task_id='mt_30_serial',
            max_workers=1,
            postgres_conn_id='postgres_default',
            bucket_name='bkt',
            transfers=transfers,
        )
        results_1 = op_serial.execute({})

        assert tracker_1.peak == 1
        assert tracker_1.active == 0
        assert tracker_1.total == _THIRTY_TABLES
        _assert_thirty_tables_state(
            pg_engine, results_1, _THIRTY_TABLES, _ROWS_PER_BENCH_TABLE
        )

        trunc_sql = ', '.join(
            f'public.mt_30_{idx:02d}' for idx in range(_THIRTY_TABLES)
        )
        with pg_engine.begin() as conn:
            conn.execute(text(f'TRUNCATE TABLE {trunc_sql}'))

        monkeypatch.undo()
        _patch_gcs(monkeypatch, fake_gcs_hook)
        tracker_4 = _ConnectionTracker(
            overlap_barrier=threading.Barrier(2, timeout=5.0)
        )
        tracker_4.install(monkeypatch)
        op_conc = MultiTransferOperator(
            task_id='mt_30_concurrent',
            max_workers=4,
            postgres_conn_id='postgres_default',
            bucket_name='bkt',
            transfers=transfers,
        )
        results_4 = op_conc.execute({})

        assert 1 < tracker_4.peak <= 4
        assert tracker_4.active == 0
        assert tracker_4.total == _THIRTY_TABLES
        _assert_thirty_tables_state(
            pg_engine, results_4, _THIRTY_TABLES, _ROWS_PER_BENCH_TABLE
        )

    def test_concurrent_fail_fast_drains_and_recovers_from_checkpoint(
        self,
        pg_engine: Engine,
        pg_reset: Callable[[], None],
        gcs_store: FakeGCSStore,
        fake_gcs_hook: FakeGCSHook,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        pg_reset()
        _patch_gcs(monkeypatch, fake_gcs_hook)
        monkeypatch.setattr(recovery, '_read_airflow_version', lambda: '3.4.1')
        transfers = _create_fail_fast_tables(pg_engine, gcs_store)

        dr2_entered = threading.Event()
        dr1_failed = threading.Event()

        def _before(target: str) -> None:
            if target == 'public.mt_ff_1':
                dr2_entered.wait(timeout=5.0)
            elif target in {'public.mt_ff_0', 'public.mt_ff_2', 'public.mt_ff_3'}:
                if target == 'public.mt_ff_2':
                    dr2_entered.set()
                dr1_failed.wait(timeout=5.0)

        def _after(target: str, err: BaseException | None) -> None:
            _ = err
            if target == 'public.mt_ff_1':
                dr1_failed.set()

        _record_load_calls(monkeypatch, before=_before, after=_after)
        store = _InMemoryTaskStateStore()
        op1 = MultiTransferOperator(
            task_id='mt_conc_ff',
            max_workers=4,
            on_item_failure='fail_fast',
            postgres_conn_id='postgres_default',
            bucket_name='bkt',
            transfers=transfers,
        )
        ctx1 = _make_ti_context(
            store,
            dag_id='dag_conc_ff',
            run_id='run_1',
            task_id='mt_conc_ff',
            try_number=1,
        )
        with pytest.raises(psycopg.errors.CheckViolation):
            op1.execute(ctx1)

        counts_after_1 = _read_ff_counts(pg_engine)
        assert counts_after_1['public.mt_ff_1'] == 0
        committed_1 = {tbl for tbl, cnt in counts_after_1.items() if cnt == 2}
        assert {'public.mt_ff_0', 'public.mt_ff_2', 'public.mt_ff_3'} <= committed_1

        gcs_store.put('bkt', 'mt_ff_1.csv', b'id,score\n1,10\n2,20\n')
        monkeypatch.undo()
        _patch_gcs(monkeypatch, fake_gcs_hook)
        monkeypatch.setattr(recovery, '_read_airflow_version', lambda: '3.4.1')
        attempt_2_calls = _record_load_calls(monkeypatch)

        op2 = MultiTransferOperator(
            task_id='mt_conc_ff',
            max_workers=4,
            on_item_failure='fail_fast',
            postgres_conn_id='postgres_default',
            bucket_name='bkt',
            transfers=transfers,
        )
        ctx2 = _make_ti_context(
            store,
            dag_id='dag_conc_ff',
            run_id='run_1',
            task_id='mt_conc_ff',
            try_number=2,
        )
        results = op2.execute(ctx2)

        all_tables = {f'public.mt_ff_{idx}' for idx in range(_CONCURRENT_FF_TABLES)}
        assert committed_1.isdisjoint(attempt_2_calls)
        assert set(attempt_2_calls) == all_tables - committed_1
        assert 'public.mt_ff_1' in attempt_2_calls
        assert [r['index'] for r in results] == list(range(_CONCURRENT_FF_TABLES))
        assert all(r['status'] == 'success' for r in results)
        assert all(r['rows_loaded'] == 2 for r in results)
        _assert_ff_final_rows(pg_engine)
