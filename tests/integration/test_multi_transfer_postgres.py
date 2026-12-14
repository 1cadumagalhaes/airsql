"""PostgreSQL 16 integration tests for MultiTransferOperator (#24)."""

from __future__ import annotations

from typing import TYPE_CHECKING

import psycopg
import pytest
from sqlalchemy import text

from airsql.transfers.multi import MultiTransferOperator

if TYPE_CHECKING:
    from collections.abc import Callable

    from sqlalchemy import Engine

    from tests.integration.conftest import FakeGCSHook, FakeGCSStore

pytestmark = pytest.mark.integration


def _patch_gcs(monkeypatch: pytest.MonkeyPatch, fake_gcs_hook: FakeGCSHook) -> None:
    monkeypatch.setattr(
        'airsql.transfers._pg_copy.GCSHook',
        lambda *args, **kwargs: fake_gcs_hook,
    )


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
