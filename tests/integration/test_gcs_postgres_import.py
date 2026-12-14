"""PostgreSQL 16 integration tests for GCS-to-PostgreSQL imports."""

from __future__ import annotations

import datetime
import io
import json
from decimal import Decimal
from typing import TYPE_CHECKING

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from sqlalchemy import text

from airsql.transfers.gcs_postgres import GCSToPostgresOperator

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


def _parquet_bytes(table: pa.Table) -> bytes:
    buf = io.BytesIO()
    pq.write_table(table, buf)
    return buf.getvalue()


class TestCSVCopyModes:
    """CSV direct byte-stream COPY for append, replace, delete-insert, and types."""

    def test_csv_append_replace_and_delete_insert(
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
                CREATE TABLE public.orders (
                    id INTEGER PRIMARY KEY,
                    region TEXT NOT NULL,
                    amount DOUBLE PRECISION,
                    active BOOLEAN,
                    order_date DATE
                )
            """)
            )

        gcs_store.put(
            'bkt',
            'init.csv',
            b'id,region,amount,active,order_date\n1,US,10.5,true,2026-01-01\n2,EU,20.0,false,2026-01-02\n',
        )
        op_append = GCSToPostgresOperator(
            task_id='load_init',
            target_table_name='public.orders',
            bucket_name='bkt',
            object_name='init.csv',
            postgres_conn_id='postgres_default',
        )
        op_append.execute({})
        assert op_append.last_summary is not None
        assert op_append.last_summary.rows_loaded == 2

        # Append a third row
        gcs_store.put(
            'bkt',
            'more.csv',
            b'id,region,amount,active,order_date\n3,US,30.25,true,2026-01-03\n',
        )
        GCSToPostgresOperator(
            task_id='load_more',
            target_table_name='public.orders',
            bucket_name='bkt',
            object_name='more.csv',
            postgres_conn_id='postgres_default',
        ).execute({})

        with pg_engine.connect() as conn:
            rows = conn.execute(
                text(
                    'SELECT id, region, amount, active, order_date FROM public.orders ORDER BY id'
                )
            ).fetchall()
        assert [(r[0], r[1], r[2], r[3], r[4]) for r in rows] == [
            (1, 'US', 10.5, True, datetime.date(2026, 1, 1)),
            (2, 'EU', 20.0, False, datetime.date(2026, 1, 2)),
            (3, 'US', 30.25, True, datetime.date(2026, 1, 3)),
        ]

        # Delete-insert for region = 'US'
        gcs_store.put(
            'bkt',
            'us_refresh.csv',
            b'id,region,amount,active,order_date\n4,US,99.0,true,2026-01-04\n',
        )
        GCSToPostgresOperator(
            task_id='load_delete_insert',
            target_table_name='public.orders',
            bucket_name='bkt',
            object_name='us_refresh.csv',
            postgres_conn_id='postgres_default',
            delete_where="region = 'US'",
        ).execute({})

        with pg_engine.connect() as conn:
            rows = conn.execute(
                text('SELECT id, region FROM public.orders ORDER BY id')
            ).fetchall()
        assert rows == [(2, 'EU'), (4, 'US')]

        # Replace truncates existing rows and loads new ones
        gcs_store.put(
            'bkt',
            'replace.csv',
            b'id,region,amount,active,order_date\n10,APAC,5.0,false,2026-02-01\n',
        )
        GCSToPostgresOperator(
            task_id='load_replace',
            target_table_name='public.orders',
            bucket_name='bkt',
            object_name='replace.csv',
            postgres_conn_id='postgres_default',
            replace=True,
        ).execute({})

        with pg_engine.connect() as conn:
            rows = conn.execute(text('SELECT id, region FROM public.orders')).fetchall()
        assert rows == [(10, 'APAC')]


class TestParquetAndJsonlStreaming:
    """Parquet and JSONL Arrow RecordBatch -> COPY streaming loads."""

    def test_parquet_streaming_load(
        self,
        pg_engine: Engine,
        pg_reset: Callable[[], None],
        gcs_store: FakeGCSStore,
        fake_gcs_hook: FakeGCSHook,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        pg_reset()
        _patch_gcs(monkeypatch, fake_gcs_hook)

        arrow_tbl = pa.table({
            'id': pa.array([1, 2, 3], type=pa.int64()),
            'label': pa.array(['alpha', 'beta', 'gamma'], type=pa.string()),
            'score': pa.array([1.5, 2.5, None], type=pa.float64()),
            'meta': pa.array([{'k': 'v1'}, {'k': 'v2'}, None]),
        })
        gcs_store.put('bkt', 'events.parquet', _parquet_bytes(arrow_tbl))

        op = GCSToPostgresOperator(
            task_id='parquet_load',
            target_table_name='public.parquet_events',
            bucket_name='bkt',
            object_name='events.parquet',
            postgres_conn_id='postgres_default',
            create_if_missing=True,
            primary_key=['id'],
            batch_size=2,
        )
        op.execute({})
        assert op.last_summary is not None
        assert op.last_summary.rows_loaded == 3

        with pg_engine.connect() as conn:
            rows = conn.execute(
                text(
                    'SELECT id, label, score, meta FROM public.parquet_events ORDER BY id'
                )
            ).fetchall()
        assert rows == [
            (1, 'alpha', 1.5, {'k': 'v1'}),
            (2, 'beta', 2.5, {'k': 'v2'}),
            (3, 'gamma', None, None),
        ]

    def test_jsonl_nested_jsonb_load(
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
                CREATE TABLE public.jsonl_docs (
                    id INTEGER PRIMARY KEY,
                    payload JSONB,
                    tags JSONB
                )
            """)
            )

        lines = [
            json.dumps({'id': 1, 'payload': {'nested': {'a': 1}}, 'tags': ['x', 'y']}),
            json.dumps({'id': 2, 'payload': {'nested': {'b': 2}}, 'tags': []}),
        ]
        gcs_store.put('bkt', 'docs.jsonl', ('\n'.join(lines) + '\n').encode('utf-8'))

        op = GCSToPostgresOperator(
            task_id='jsonl_load',
            target_table_name='public.jsonl_docs',
            bucket_name='bkt',
            object_name='docs.jsonl',
            postgres_conn_id='postgres_default',
            batch_size=1,
        )
        op.execute({})

        with pg_engine.connect() as conn:
            rows = conn.execute(
                text('SELECT id, payload, tags FROM public.jsonl_docs ORDER BY id')
            ).fetchall()
        assert rows == [
            (1, {'nested': {'a': 1}}, ['x', 'y']),
            (2, {'nested': {'b': 2}}, []),
        ]


class TestLoadUpsert:
    """Upsert deduplication, audit exclusion, DO NOTHING, and update_where."""

    def test_upsert_batch_dedup_and_audit_exclude(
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
                CREATE TABLE public.users (
                    id INTEGER PRIMARY KEY,
                    name TEXT NOT NULL,
                    created_at TEXT NOT NULL,
                    updated_at TEXT NOT NULL
                );
                INSERT INTO public.users (id, name, created_at, updated_at)
                VALUES (1, 'old-name', '2026-01-01', '2026-01-01');
            """)
            )

        # 4 rows across batch_size=2; id=1 appears twice (last row wins via _airsql_seq)
        csv_data = (
            b'id,name,created_at,updated_at\n'
            b'1,mid-name,2026-02-01,2026-02-01\n'
            b'2,bob,2026-02-01,2026-02-01\n'
            b'1,final-name,2026-03-01,2026-03-01\n'
            b'3,carol,2026-03-01,2026-03-01\n'
        )
        gcs_store.put('bkt', 'users.csv', csv_data)

        GCSToPostgresOperator(
            task_id='upsert_users',
            target_table_name='public.users',
            bucket_name='bkt',
            object_name='users.csv',
            postgres_conn_id='postgres_default',
            conflict_columns=['id'],
            batch_size=2,
        ).execute({})

        with pg_engine.connect() as conn:
            rows = conn.execute(
                text(
                    'SELECT id, name, created_at, updated_at FROM public.users ORDER BY id'
                )
            ).fetchall()

        # id=1 updated to 'final-name' (last-row-wins), audit cols preserved from original row
        assert rows == [
            (1, 'final-name', '2026-01-01', '2026-01-01'),
            (2, 'bob', '2026-02-01', '2026-02-01'),
            (3, 'carol', '2026-03-01', '2026-03-01'),
        ]

    def test_upsert_do_nothing_when_no_updatable_columns(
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
                CREATE TABLE public.id_only (
                    id INTEGER PRIMARY KEY,
                    created_at TEXT NOT NULL
                );
                INSERT INTO public.id_only (id, created_at) VALUES (1, 'orig');
            """)
            )

        gcs_store.put('bkt', 'ids.csv', b'id,created_at\n1,new\n2,new\n')
        GCSToPostgresOperator(
            task_id='upsert_nothing',
            target_table_name='public.id_only',
            bucket_name='bkt',
            object_name='ids.csv',
            postgres_conn_id='postgres_default',
            conflict_columns=['id'],
        ).execute({})

        with pg_engine.connect() as conn:
            rows = conn.execute(
                text('SELECT id, created_at FROM public.id_only ORDER BY id')
            ).fetchall()
        assert rows == [(1, 'orig'), (2, 'new')]

    def test_upsert_conditional_update_where(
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
                CREATE TABLE public.versioned (
                    id INTEGER PRIMARY KEY,
                    version INTEGER NOT NULL,
                    val TEXT NOT NULL
                );
                INSERT INTO public.versioned (id, version, val) VALUES
                    (1, 5, 'v5'),
                    (2, 2, 'v2');
            """)
            )

        gcs_store.put(
            'bkt',
            'ver.csv',
            b'id,version,val\n1,3,stale\n2,4,newer\n3,1,fresh\n',
        )
        GCSToPostgresOperator(
            task_id='upsert_where',
            target_table_name='public.versioned',
            bucket_name='bkt',
            object_name='ver.csv',
            postgres_conn_id='postgres_default',
            conflict_columns=['id'],
            update_where='EXCLUDED.version > target.version',
        ).execute({})

        with pg_engine.connect() as conn:
            rows = conn.execute(
                text('SELECT id, version, val FROM public.versioned ORDER BY id')
            ).fetchall()
        assert rows == [(1, 5, 'v5'), (2, 4, 'newer'), (3, 1, 'fresh')]


class TestPartitionSwap:
    """LoadPartitionSwap via unattached ATTACH PARTITION swap."""

    def test_partition_swap_date_replaces_existing_partition(
        self,
        pg_engine: Engine,
        pg_reset: Callable[[], None],
        gcs_store: FakeGCSStore,
        fake_gcs_hook: FakeGCSHook,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        pg_reset()
        _patch_gcs(monkeypatch, fake_gcs_hook)

        gcs_store.put(
            'bkt',
            'p1.csv',
            b'id,dt,val\n1,2026-05-01,a\n2,2026-05-02,b\n',
        )
        GCSToPostgresOperator(
            task_id='part_init',
            target_table_name='public.daily_metrics',
            bucket_name='bkt',
            object_name='p1.csv',
            postgres_conn_id='postgres_default',
            partition_column='dt',
            create_if_missing=True,
            source_schema={'id': 'INT64', 'dt': 'DATE', 'val': 'STRING'},
        ).execute({})

        # Swap in new data for 2026-05-01 while leaving 2026-05-02 intact
        gcs_store.put(
            'bkt',
            'p2.csv',
            b'id,dt,val\n10,2026-05-01,replaced\n',
        )
        GCSToPostgresOperator(
            task_id='part_swap',
            target_table_name='public.daily_metrics',
            bucket_name='bkt',
            object_name='p2.csv',
            postgres_conn_id='postgres_default',
            partition_column='dt',
            source_schema={'id': 'INT64', 'dt': 'DATE', 'val': 'STRING'},
        ).execute({})

        with pg_engine.connect() as conn:
            rows = conn.execute(
                text('SELECT id, dt, val FROM public.daily_metrics ORDER BY id')
            ).fetchall()
        assert rows == [
            (2, datetime.date(2026, 5, 2), 'b'),
            (10, datetime.date(2026, 5, 1), 'replaced'),
        ]

    def test_partition_swap_timestamptz_and_int(
        self,
        pg_engine: Engine,
        pg_reset: Callable[[], None],
        gcs_store: FakeGCSStore,
        fake_gcs_hook: FakeGCSHook,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        pg_reset()
        _patch_gcs(monkeypatch, fake_gcs_hook)

        # TIMESTAMPTZ partition
        with pg_engine.begin() as conn:
            conn.execute(
                text("""
                CREATE TABLE public.ts_events (
                    id INTEGER,
                    ts TIMESTAMPTZ NOT NULL
                ) PARTITION BY RANGE (ts)
            """)
            )
        gcs_store.put('bkt', 'ts.csv', b'id,ts\n1,2026-06-01T00:00:00+00:00\n')
        GCSToPostgresOperator(
            task_id='part_ts',
            target_table_name='public.ts_events',
            bucket_name='bkt',
            object_name='ts.csv',
            postgres_conn_id='postgres_default',
            partition_column='ts',
            source_schema={'ts': 'TIMESTAMP'},
        ).execute({})

        # INT partition
        with pg_engine.begin() as conn:
            conn.execute(
                text("""
                CREATE TABLE public.int_buckets (
                    bucket_id INTEGER NOT NULL,
                    name TEXT
                ) PARTITION BY RANGE (bucket_id)
            """)
            )
        gcs_store.put('bkt', 'buckets.csv', b'bucket_id,name\n7,lucky\n')
        GCSToPostgresOperator(
            task_id='part_int',
            target_table_name='public.int_buckets',
            bucket_name='bkt',
            object_name='buckets.csv',
            postgres_conn_id='postgres_default',
            partition_column='bucket_id',
            postgres_type_overrides={'bucket_id': 'INTEGER'},
        ).execute({})

        with pg_engine.connect() as conn:
            ts_rows = conn.execute(text('SELECT id FROM public.ts_events')).fetchall()
            int_rows = conn.execute(
                text('SELECT bucket_id, name FROM public.int_buckets')
            ).fetchall()
        assert ts_rows == [(1,)]
        assert int_rows == [(7, 'lucky')]

    def test_partition_swap_timestamptz_midnight_noon_and_null_rejection(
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
                CREATE TABLE public.ts_daily (
                    id INTEGER NOT NULL,
                    ts TIMESTAMPTZ,
                    label TEXT NOT NULL
                ) PARTITION BY RANGE (ts)
            """)
            )

        gcs_store.put(
            'bkt',
            'ts_init.csv',
            (
                b'id,ts,label\n'
                b'1,2026-06-01T00:00:00Z,day1-midnight\n'
                b'2,2026-06-01T12:30:00Z,day1-noon\n'
                b'3,2026-06-02T08:15:00Z,day2-morning\n'
            ),
        )
        GCSToPostgresOperator(
            task_id='part_ts_init',
            target_table_name='public.ts_daily',
            bucket_name='bkt',
            object_name='ts_init.csv',
            postgres_conn_id='postgres_default',
            partition_column='ts',
            source_schema={'ts': 'TIMESTAMP'},
        ).execute({})

        # Second swap on 2026-06-01 replaces both midnight+noon rows and preserves 2026-06-02
        gcs_store.put(
            'bkt',
            'ts_swap.csv',
            (
                b'id,ts,label\n'
                b'10,2026-06-01T00:00:00Z,day1-new-midnight\n'
                b'11,2026-06-01T12:30:00Z,day1-new-noon\n'
            ),
        )
        GCSToPostgresOperator(
            task_id='part_ts_swap',
            target_table_name='public.ts_daily',
            bucket_name='bkt',
            object_name='ts_swap.csv',
            postgres_conn_id='postgres_default',
            partition_column='ts',
            source_schema={'ts': 'TIMESTAMP'},
        ).execute({})

        with pg_engine.connect() as conn:
            rows = conn.execute(
                text('SELECT id, label FROM public.ts_daily ORDER BY id')
            ).fetchall()
            part_count = conn.execute(
                text("""
                SELECT count(*) FROM pg_inherits
                WHERE inhparent = 'public.ts_daily'::regclass
            """)
            ).scalar_one()
        assert rows == [
            (3, 'day2-morning'),
            (10, 'day1-new-midnight'),
            (11, 'day1-new-noon'),
        ]
        assert part_count == 2

        # NULL partition key raises ValueError cleanly without altering existing partitions
        gcs_store.put(
            'bkt',
            'ts_null.csv',
            b'id,ts,label\n99,,bad-null\n',
        )
        with pytest.raises(ValueError, match='contains NULL values'):
            GCSToPostgresOperator(
                task_id='part_ts_null',
                target_table_name='public.ts_daily',
                bucket_name='bkt',
                object_name='ts_null.csv',
                postgres_conn_id='postgres_default',
                partition_column='ts',
                source_schema={'ts': 'TIMESTAMP'},
            ).execute({})

        with pg_engine.connect() as conn:
            rows_after_err = conn.execute(
                text('SELECT id, label FROM public.ts_daily ORDER BY id')
            ).fetchall()
        assert rows_after_err == rows

    def test_partition_swap_signed_integer_neg_pos_isolation_and_reswap(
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
                CREATE TABLE public.signed_part_tbl (
                    id INTEGER NOT NULL,
                    part_key INTEGER NOT NULL,
                    val TEXT NOT NULL
                ) PARTITION BY RANGE (part_key)
            """)
            )

        gcs_store.put(
            'bkt',
            'signed_init.csv',
            b'id,part_key,val\n1,-1,neg-v1\n2,1,pos-v1\n',
        )
        GCSToPostgresOperator(
            task_id='signed_part_init',
            target_table_name='public.signed_part_tbl',
            bucket_name='bkt',
            object_name='signed_init.csv',
            postgres_conn_id='postgres_default',
            partition_column='part_key',
            postgres_type_overrides={'part_key': 'INTEGER'},
        ).execute({})

        with pg_engine.connect() as conn:
            rows_init = conn.execute(
                text('SELECT id, part_key, val FROM public.signed_part_tbl ORDER BY id')
            ).fetchall()
            bounds_init = (
                conn
                .execute(
                    text("""
                SELECT pg_get_expr(c.relpartbound, c.oid)
                FROM pg_inherits i
                JOIN pg_class c ON c.oid = i.inhrelid
                WHERE i.inhparent = 'public.signed_part_tbl'::regclass
                ORDER BY 1
            """)
                )
                .scalars()
                .all()
            )
        assert rows_init == [(1, -1, 'neg-v1'), (2, 1, 'pos-v1')]
        assert bounds_init == [
            "FOR VALUES FROM ('-1') TO (0)",
            'FOR VALUES FROM (1) TO (2)',
        ]

        gcs_store.put(
            'bkt',
            'signed_reswap.csv',
            b'id,part_key,val\n10,-1,neg-v2\n',
        )
        GCSToPostgresOperator(
            task_id='signed_part_reswap',
            target_table_name='public.signed_part_tbl',
            bucket_name='bkt',
            object_name='signed_reswap.csv',
            postgres_conn_id='postgres_default',
            partition_column='part_key',
            postgres_type_overrides={'part_key': 'INTEGER'},
        ).execute({})

        with pg_engine.connect() as conn:
            rows_after = conn.execute(
                text('SELECT id, part_key, val FROM public.signed_part_tbl ORDER BY id')
            ).fetchall()
            part_count = conn.execute(
                text("""
                SELECT count(*) FROM pg_inherits
                WHERE inhparent = 'public.signed_part_tbl'::regclass
            """)
            ).scalar_one()
        assert part_count == 2
        assert rows_after == [(2, 1, 'pos-v1'), (10, -1, 'neg-v2')]

    def test_legacy_named_partition_upgrade_swap(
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
                CREATE TABLE public.events_legacy_upgrade (
                    event_date DATE NOT NULL,
                    label TEXT NOT NULL
                ) PARTITION BY RANGE (event_date);
                CREATE TABLE public.events_legacy_upgrade_20260101
                    PARTITION OF public.events_legacy_upgrade
                    FOR VALUES FROM ('2026-01-01') TO ('2026-01-02');
                INSERT INTO public.events_legacy_upgrade (event_date, label)
                VALUES ('2026-01-01', 'old');
            """)
            )

        gcs_store.put(
            'bkt',
            'legacy_upgrade.csv',
            b'event_date,label\n2026-01-01,refreshed\n',
        )
        GCSToPostgresOperator(
            task_id='legacy_part_upgrade',
            target_table_name='public.events_legacy_upgrade',
            bucket_name='bkt',
            object_name='legacy_upgrade.csv',
            postgres_conn_id='postgres_default',
            partition_column='event_date',
        ).execute({})

        with pg_engine.connect() as conn:
            rows = conn.execute(
                text('SELECT event_date, label FROM public.events_legacy_upgrade')
            ).fetchall()
            legacy_exists = conn.execute(
                text(
                    "SELECT to_regclass('public.events_legacy_upgrade_20260101') IS NOT NULL"
                )
            ).scalar_one()
        assert legacy_exists is False
        assert rows == [(datetime.date(2026, 1, 1), 'refreshed')]


class TestSchemaAndPrivileges:
    """INT64->BIGINT, primary_key, evolve_schema, privileges, dry_run, and validation."""

    def test_int64_bigint_primary_key_and_evolve_schema(
        self,
        pg_engine: Engine,
        pg_reset: Callable[[], None],
        gcs_store: FakeGCSStore,
        fake_gcs_hook: FakeGCSHook,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        pg_reset()
        _patch_gcs(monkeypatch, fake_gcs_hook)

        big_val = 5_000_000_000  # > 2^31 - 1
        gcs_store.put('bkt', 'big1.csv', f'big_id,name\n{big_val},first\n'.encode())
        GCSToPostgresOperator(
            task_id='create_big',
            target_table_name='public.big_items',
            bucket_name='bkt',
            object_name='big1.csv',
            postgres_conn_id='postgres_default',
            create_if_missing=True,
            primary_key=['big_id'],
            source_schema={'big_id': 'INT64', 'name': 'STRING'},
        ).execute({})

        with pg_engine.connect() as conn:
            dtype = conn.execute(
                text("""
                SELECT data_type FROM information_schema.columns
                WHERE table_schema = 'public' AND table_name = 'big_items' AND column_name = 'big_id'
            """)
            ).scalar_one()
            pk_cols = (
                conn
                .execute(
                    text("""
                SELECT a.attname
                FROM pg_index i
                JOIN pg_attribute a ON a.attrelid = i.indrelid AND a.attnum = ANY(i.indkey)
                WHERE i.indrelid = 'public.big_items'::regclass AND i.indisprimary
            """)
                )
                .scalars()
                .all()
            )
        assert dtype == 'bigint'
        assert pk_cols == ['big_id']

        # Evolve schema with an additional column
        gcs_store.put(
            'bkt',
            'big2.csv',
            f'big_id,name,extra_note\n{big_val + 1},second,added\n'.encode(),
        )
        GCSToPostgresOperator(
            task_id='evolve_big',
            target_table_name='public.big_items',
            bucket_name='bkt',
            object_name='big2.csv',
            postgres_conn_id='postgres_default',
            evolve_schema=True,
        ).execute({})

        with pg_engine.connect() as conn:
            rows = conn.execute(
                text(
                    'SELECT big_id, name, extra_note FROM public.big_items ORDER BY big_id'
                )
            ).fetchall()
        assert rows == [(big_val, 'first', None), (big_val + 1, 'second', 'added')]

    def test_grant_table_privileges_false_vs_true(
        self,
        pg_engine: Engine,
        pg_reset: Callable[[], None],
        gcs_store: FakeGCSStore,
        fake_gcs_hook: FakeGCSHook,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        pg_reset()
        _patch_gcs(monkeypatch, fake_gcs_hook)

        gcs_store.put('bkt', 'priv.csv', b'id\n1\n')
        GCSToPostgresOperator(
            task_id='no_grant',
            target_table_name='public.priv_false',
            bucket_name='bkt',
            object_name='priv.csv',
            postgres_conn_id='postgres_default',
            create_if_missing=True,
            grant_table_privileges=False,
        ).execute({})

        GCSToPostgresOperator(
            task_id='with_grant',
            target_table_name='public.priv_true',
            bucket_name='bkt',
            object_name='priv.csv',
            postgres_conn_id='postgres_default',
            create_if_missing=True,
            grant_table_privileges=True,
        ).execute({})

        q = text("""
            SELECT privilege_type
            FROM information_schema.role_table_grants
            WHERE grantee = 'PUBLIC' AND table_schema = 'public' AND table_name = :tbl
        """)
        with pg_engine.connect() as conn:
            false_privs = conn.execute(q, {'tbl': 'priv_false'}).scalars().all()
            true_privs = conn.execute(q, {'tbl': 'priv_true'}).scalars().all()

        assert false_privs == []
        assert {'SELECT', 'INSERT', 'UPDATE', 'DELETE'}.issubset(set(true_privs))

    def test_dry_run_and_avro_rejection(
        self,
        pg_engine: Engine,
        pg_reset: Callable[[], None],
        gcs_store: FakeGCSStore,
        fake_gcs_hook: FakeGCSHook,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        pg_reset()
        _patch_gcs(monkeypatch, fake_gcs_hook)

        gcs_store.put('bkt', 'dry.csv', b'id\n1\n')
        GCSToPostgresOperator(
            task_id='dry_load',
            target_table_name='public.never_created',
            bucket_name='bkt',
            object_name='dry.csv',
            postgres_conn_id='postgres_default',
            create_if_missing=True,
            dry_run=True,
        ).execute({})

        with pg_engine.connect() as conn:
            exists = conn.execute(
                text("SELECT to_regclass('public.never_created') IS NOT NULL")
            ).scalar_one()
        assert exists is False

        with pytest.raises(ValueError, match='Unsupported format'):
            GCSToPostgresOperator(
                task_id='avro_fail',
                target_table_name='public.never_created',
                bucket_name='bkt',
                object_name='data.avro',
                postgres_conn_id='postgres_default',
            ).execute({})

    def test_csv_fallback_preserves_leading_zeros_in_postgres(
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
            conn.execute(text('CREATE TABLE public.zip_codes (code TEXT PRIMARY KEY)'))
        gcs_store.put('bkt', 'zips.csv', b'code,extra_col\n007,x\n008,y\n')

        GCSToPostgresOperator(
            task_id='zip_load',
            target_table_name='public.zip_codes',
            bucket_name='bkt',
            object_name='zips.csv',
            postgres_conn_id='postgres_default',
        ).execute({})

        with pg_engine.connect() as conn:
            codes = (
                conn
                .execute(text('SELECT code FROM public.zip_codes ORDER BY code'))
                .scalars()
                .all()
            )
        assert codes == ['007', '008']


class TestHardeningRegressions:
    """Wave H4: Live PG 16 regressions for schema safety, shards, precision, and JSONL."""

    def test_incompatible_file_preserves_target_before_destructive_ops(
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
                CREATE TABLE public.protected_target (
                    id INTEGER PRIMARY KEY,
                    name TEXT NOT NULL
                );
                INSERT INTO public.protected_target (id, name) VALUES
                    (1, 'sentinel-1'),
                    (2, 'sentinel-2');
            """)
            )

        gcs_store.put('bkt', 'bad_cols.csv', b'wrong_a,wrong_b\n10,foo\n')
        bad_strategies: list[tuple[bool, str | None, list[str] | None, str | None]] = [
            (True, None, None, None),
            (False, 'id > 0', None, None),
            (False, None, ['id'], None),
            (False, None, None, 'id'),
        ]
        for replace, delete_where, conflict_cols, part_col in bad_strategies:
            with pytest.raises(ValueError):
                GCSToPostgresOperator(
                    task_id='fail_mismatch',
                    target_table_name='public.protected_target',
                    bucket_name='bkt',
                    object_name='bad_cols.csv',
                    postgres_conn_id='postgres_default',
                    replace=replace,
                    delete_where=delete_where,
                    conflict_columns=conflict_cols,
                    partition_column=part_col,
                ).execute({})

        gcs_store.put('bkt', 'missing_key.csv', b'name\nonly-name\n')
        missing_key_strategies: list[tuple[list[str] | None, str | None]] = [
            (['id'], None),
            (None, 'id'),
        ]
        for conflict_cols, part_col in missing_key_strategies:
            with pytest.raises(ValueError):
                GCSToPostgresOperator(
                    task_id='fail_missing_key',
                    target_table_name='public.protected_target',
                    bucket_name='bkt',
                    object_name='missing_key.csv',
                    postgres_conn_id='postgres_default',
                    conflict_columns=conflict_cols,
                    partition_column=part_col,
                ).execute({})

        with pg_engine.connect() as conn:
            rows = conn.execute(
                text('SELECT id, name FROM public.protected_target ORDER BY id')
            ).fetchall()
        assert rows == [(1, 'sentinel-1'), (2, 'sentinel-2')]

    @pytest.mark.parametrize(
        'empty_payload',
        [b'', b'id,label\n'],
        ids=['zero_bytes', 'header_only'],
    )
    def test_empty_first_wildcard_shard_skips_and_auto_creates(
        self,
        empty_payload: bytes,
        pg_engine: Engine,
        pg_reset: Callable[[], None],
        gcs_store: FakeGCSStore,
        fake_gcs_hook: FakeGCSHook,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        pg_reset()
        _patch_gcs(monkeypatch, fake_gcs_hook)

        gcs_store.put('bkt', 'shards/part-000.csv', empty_payload)
        gcs_store.put('bkt', 'shards/part-001.csv', b'id,label\n1,alpha\n2,beta\n')

        op = GCSToPostgresOperator(
            task_id='wildcard_empty_first',
            target_table_name='public.shard_auto',
            bucket_name='bkt',
            object_name='shards/part-*.csv',
            postgres_conn_id='postgres_default',
            create_if_missing=True,
            primary_key=['id'],
        )
        op.execute({})
        assert op.last_summary is not None
        assert op.last_summary.rows_loaded == 2

        with pg_engine.connect() as conn:
            rows = conn.execute(
                text('SELECT id, label FROM public.shard_auto ORDER BY id')
            ).fetchall()
        assert rows == [('1', 'alpha'), ('2', 'beta')]

    def test_bigint_and_numeric_precision_and_int64_rejection(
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
                CREATE TABLE public.exact_numbers (
                    id BIGINT PRIMARY KEY,
                    amount NUMERIC(20, 9) NOT NULL
                )
            """)
            )

        exact_id = 9007199254740993
        exact_amount_str = '12345678901.123456789'
        gcs_store.put(
            'bkt',
            'exact.jsonl',
            (json.dumps({'id': exact_id, 'amount': exact_amount_str}) + '\n').encode(
                'utf-8'
            ),
        )
        GCSToPostgresOperator(
            task_id='load_exact_jsonl',
            target_table_name='public.exact_numbers',
            bucket_name='bkt',
            object_name='exact.jsonl',
            postgres_conn_id='postgres_default',
        ).execute({})

        gcs_store.put(
            'bkt',
            'exact.csv',
            b'id,amount\n9007199254740994,98765432109.987654321\n',
        )
        GCSToPostgresOperator(
            task_id='load_exact_csv',
            target_table_name='public.exact_numbers',
            bucket_name='bkt',
            object_name='exact.csv',
            postgres_conn_id='postgres_default',
        ).execute({})

        with pg_engine.connect() as conn:
            rows = conn.execute(
                text('SELECT id, amount FROM public.exact_numbers ORDER BY id')
            ).fetchall()
        assert rows == [
            (9007199254740993, Decimal('12345678901.123456789')),
            (9007199254740994, Decimal('98765432109.987654321')),
        ]

        # Fractional value into BIGINT raises ValueError
        gcs_store.put(
            'bkt',
            'frac.jsonl',
            (json.dumps({'id': 12.34, 'amount': '1.0'}) + '\n').encode('utf-8'),
        )
        with pytest.raises(ValueError, match='Fractional value'):
            GCSToPostgresOperator(
                task_id='load_frac_fail',
                target_table_name='public.exact_numbers',
                bucket_name='bkt',
                object_name='frac.jsonl',
                postgres_conn_id='postgres_default',
            ).execute({})

        # 64-bit signed integer overflow into BIGINT raises ValueError
        gcs_store.put(
            'bkt',
            'overflow.jsonl',
            b'{"id": 9223372036854775808, "amount": "1.0"}\n',
        )
        with pytest.raises(ValueError, match='overflows 64-bit signed range'):
            GCSToPostgresOperator(
                task_id='load_overflow_fail',
                target_table_name='public.exact_numbers',
                bucket_name='bkt',
                object_name='overflow.jsonl',
                postgres_conn_id='postgres_default',
            ).execute({})

    def test_sparse_jsonl_across_batches(
        self,
        pg_engine: Engine,
        pg_reset: Callable[[], None],
        gcs_store: FakeGCSStore,
        fake_gcs_hook: FakeGCSHook,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        pg_reset()
        _patch_gcs(monkeypatch, fake_gcs_hook)

        lines = [
            json.dumps({'id': 1, 'a': 'x'}),
            json.dumps({'id': 2, 'b': 'y'}),
            json.dumps({'id': 3, 'a': 'z', 'b': 'w'}),
        ]
        gcs_store.put('bkt', 'sparse.jsonl', ('\n'.join(lines) + '\n').encode('utf-8'))

        op = GCSToPostgresOperator(
            task_id='load_sparse_jsonl',
            target_table_name='public.sparse_jsonl',
            bucket_name='bkt',
            object_name='sparse.jsonl',
            postgres_conn_id='postgres_default',
            create_if_missing=True,
            primary_key=['id'],
            batch_size=1,
        )
        op.execute({})
        assert op.last_summary is not None
        assert op.last_summary.rows_loaded == 3

        with pg_engine.connect() as conn:
            rows = conn.execute(
                text('SELECT id, a, b FROM public.sparse_jsonl ORDER BY id')
            ).fetchall()
        assert rows == [
            (1, 'x', None),
            (2, None, 'y'),
            (3, 'z', 'w'),
        ]

    def test_csv_header_and_blank_line_preserves_target_before_destructive_ops(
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
                CREATE TABLE public.blank_csv_sentinel (
                    id BIGINT PRIMARY KEY
                );
                INSERT INTO public.blank_csv_sentinel (id) VALUES (1), (2);
            """)
            )

        gcs_store.put('bkt', 'blank_after_hdr.csv', b'id,other\n\n')

        GCSToPostgresOperator(
            task_id='blank_csv_replace',
            target_table_name='public.blank_csv_sentinel',
            bucket_name='bkt',
            object_name='blank_after_hdr.csv',
            postgres_conn_id='postgres_default',
            replace=True,
        ).execute({})

        with pg_engine.connect() as conn:
            rows_after_replace = conn.execute(
                text('SELECT id FROM public.blank_csv_sentinel ORDER BY id')
            ).fetchall()
        assert rows_after_replace == [(1,), (2,)]

        GCSToPostgresOperator(
            task_id='blank_csv_delete_insert',
            target_table_name='public.blank_csv_sentinel',
            bucket_name='bkt',
            object_name='blank_after_hdr.csv',
            postgres_conn_id='postgres_default',
            delete_where='id > 0',
        ).execute({})

        with pg_engine.connect() as conn:
            rows_after_delete = conn.execute(
                text('SELECT id FROM public.blank_csv_sentinel ORDER BY id')
            ).fetchall()
        assert rows_after_delete == [(1,), (2,)]

    def test_wildcard_upsert_header_only_first_shard_preserves_second_shard_columns(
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
                CREATE TABLE public.wildcard_upsert_tgt (
                    id BIGINT PRIMARY KEY,
                    note TEXT
                );
                INSERT INTO public.wildcard_upsert_tgt (id, note) VALUES (1, 'old');
            """)
            )

        gcs_store.put('bkt', 'upsert_shards/shard-000.csv', b'id\n')
        gcs_store.put(
            'bkt',
            'upsert_shards/shard-001.csv',
            b'id,note\n1,updated\n2,new\n',
        )

        GCSToPostgresOperator(
            task_id='wildcard_upsert_hdr_first',
            target_table_name='public.wildcard_upsert_tgt',
            bucket_name='bkt',
            object_name='upsert_shards/shard-*.csv',
            postgres_conn_id='postgres_default',
            conflict_columns=['id'],
        ).execute({})

        with pg_engine.connect() as conn:
            rows = conn.execute(
                text('SELECT id, note FROM public.wildcard_upsert_tgt ORDER BY id')
            ).fetchall()
        assert rows == [(1, 'updated'), (2, 'new')]

    def test_jsonl_nested_decimal_into_jsonb_and_standalone_empty_object(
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
                CREATE TABLE public.jsonl_decimal_jsonb (
                    id BIGINT,
                    payload JSONB
                )
            """)
            )

        payload_line = '{"id": 1, "payload": {"cost": 12.34, "nested": [1.5, 2.25]}}'
        gcs_store.put(
            'bkt',
            'decimal_and_empty.jsonl',
            f'{payload_line}\n{{}}\n'.encode(),
        )

        GCSToPostgresOperator(
            task_id='load_decimal_and_empty_jsonl',
            target_table_name='public.jsonl_decimal_jsonb',
            bucket_name='bkt',
            object_name='decimal_and_empty.jsonl',
            postgres_conn_id='postgres_default',
            batch_size=1,
        ).execute({})

        with pg_engine.connect() as conn:
            rows = conn.execute(
                text(
                    'SELECT id, payload FROM public.jsonl_decimal_jsonb ORDER BY id NULLS LAST'
                )
            ).fetchall()
        assert rows == [
            (1, {'cost': 12.34, 'nested': [1.5, 2.25]}),
            (None, None),
        ]

    def test_before_insert_trigger_suppressing_rows_aborts_replace_on_csv_and_jsonl(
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
                CREATE TABLE public.trigger_suppressed (
                    id BIGINT
                );
                INSERT INTO public.trigger_suppressed (id) VALUES (99);
                CREATE FUNCTION public.suppress_insert()
                RETURNS trigger
                LANGUAGE plpgsql
                AS $$
                BEGIN
                    RETURN NULL;
                END;
                $$;
                CREATE TRIGGER trg_suppress_insert
                BEFORE INSERT ON public.trigger_suppressed
                FOR EACH ROW
                EXECUTE FUNCTION public.suppress_insert();
            """)
            )

        gcs_store.put('bkt', 'fallback.csv', b'id,extra\n1,a\n')
        with pytest.raises(ValueError, match='0 rows were copied'):
            GCSToPostgresOperator(
                task_id='replace_csv_suppressed',
                target_table_name='public.trigger_suppressed',
                bucket_name='bkt',
                object_name='fallback.csv',
                postgres_conn_id='postgres_default',
                replace=True,
            ).execute({})

        gcs_store.put('bkt', 'suppressed.jsonl', b'{"id": 1}\n')
        with pytest.raises(ValueError, match='0 rows were copied'):
            GCSToPostgresOperator(
                task_id='replace_jsonl_suppressed',
                target_table_name='public.trigger_suppressed',
                bucket_name='bkt',
                object_name='suppressed.jsonl',
                postgres_conn_id='postgres_default',
                replace=True,
            ).execute({})

        with pg_engine.connect() as conn:
            rows = conn.execute(
                text('SELECT id FROM public.trigger_suppressed ORDER BY id')
            ).fetchall()
        assert rows == [(99,)]

    def test_wildcard_csv_quoted_empty_space_and_large_field(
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
            conn.execute(text('CREATE TABLE public.csv_edge_fields (name TEXT)'))

        large_value = 'a' * 140_000
        gcs_store.put('bkt', 'edge_shards/part-0.csv', b'name\n""\n')
        gcs_store.put('bkt', 'edge_shards/part-1.csv', b'name\n" "\n')
        gcs_store.put(
            'bkt',
            'edge_shards/part-2.csv',
            b'name\n' + b'a' * 140_000 + b'\n',
        )

        op = GCSToPostgresOperator(
            task_id='load_csv_edge_fields',
            target_table_name='public.csv_edge_fields',
            bucket_name='bkt',
            object_name='edge_shards/part-*.csv',
            postgres_conn_id='postgres_default',
        )
        op.execute({})
        assert op.last_summary is not None
        assert op.last_summary.rows_loaded == 3

        with pg_engine.connect() as conn:
            names = (
                conn
                .execute(
                    text(
                        'SELECT name FROM public.csv_edge_fields ORDER BY length(name)'
                    )
                )
                .scalars()
                .all()
            )
        assert names == ['', ' ', large_value]

    def test_csv_multiline_quoted_header_fast_copy_and_arrow_fallback(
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
                CREATE TABLE public.multiline_hdr_target (
                    "col
1" BIGINT,
                    col2 TEXT
                )
            """)
            )

        gcs_store.put('bkt', 'fast_multiline.csv', b'"col\n1",col2\n1,a\n2,b\n')
        op_fast = GCSToPostgresOperator(
            task_id='load_multiline_fast_copy',
            target_table_name='public.multiline_hdr_target',
            bucket_name='bkt',
            object_name='fast_multiline.csv',
            postgres_conn_id='postgres_default',
        )
        op_fast.execute({})
        assert op_fast.last_summary is not None
        assert op_fast.last_summary.rows_loaded == 2

        gcs_store.put(
            'bkt', 'fallback_multiline.csv', b'"col\n1",col2,extra\n3,c,ignored\n'
        )
        op_fallback = GCSToPostgresOperator(
            task_id='load_multiline_arrow_fallback',
            target_table_name='public.multiline_hdr_target',
            bucket_name='bkt',
            object_name='fallback_multiline.csv',
            postgres_conn_id='postgres_default',
        )
        op_fallback.execute({})
        assert op_fallback.last_summary is not None
        assert op_fallback.last_summary.rows_loaded == 1

        with pg_engine.connect() as conn:
            rows = conn.execute(
                text(
                    'SELECT "col\n1", col2 FROM public.multiline_hdr_target ORDER BY "col\n1"'
                )
            ).fetchall()
        assert rows == [(1, 'a'), (2, 'b'), (3, 'c')]
