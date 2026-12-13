"""PostgreSQL 16 integration tests for GCS-to-PostgreSQL imports."""

from __future__ import annotations

import datetime
import io
import json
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
