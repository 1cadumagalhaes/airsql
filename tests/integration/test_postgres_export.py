"""PostgreSQL 16 integration tests for PostgreSQL-to-GCS exports."""

from __future__ import annotations

import csv
import datetime
import io
import json
from typing import TYPE_CHECKING

import pytest
from sqlalchemy import text

from airsql import lookback_where
from airsql.transfers.gcs_postgres import GCSToPostgresOperator
from airsql.transfers.postgres_gcs import PostgresToGCSOperator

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


class TestPostgresToGCSStreamAndTempFile:
    """COPY TO STDOUT via blob.open('wb') and via_temp_file=True."""

    @pytest.mark.parametrize('use_temp_file', [False, True])
    def test_csv_export_stream_and_temp_file(
        self,
        use_temp_file: bool,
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
                CREATE TABLE public.export_items (
                    id INTEGER PRIMARY KEY,
                    region TEXT NOT NULL,
                    amount DOUBLE PRECISION
                );
                INSERT INTO public.export_items (id, region, amount) VALUES
                    (1, 'US', 12.5),
                    (2, 'EU', 99.0),
                    (3, 'US', 7.25);
            """)
            )

        op = PostgresToGCSOperator(
            task_id='export_csv',
            postgres_conn_id='postgres_default',
            source_table='public.export_items',
            where="region = 'US'",
            bucket_name='bkt',
            object_name='exports/us_items.csv',
            export_format='csv',
            use_temp_file=use_temp_file,
        )
        uri = op.execute({})
        assert uri == 'gs://bkt/exports/us_items.csv'

        raw = gcs_store.get('bkt', 'exports/us_items.csv').decode('utf-8')
        rows = list(csv.DictReader(io.StringIO(raw)))
        assert len(rows) == 2
        assert [(int(r['id']), r['region'], float(r['amount'])) for r in rows] == [
            (1, 'US', 12.5),
            (3, 'US', 7.25),
        ]

    def test_jsonl_export_custom_sql(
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
                CREATE TABLE public.events (
                    id INTEGER PRIMARY KEY,
                    kind TEXT NOT NULL,
                    payload JSONB
                );
                INSERT INTO public.events VALUES
                    (1, 'click', '{"btn": "save"}'::jsonb),
                    (2, 'view', '{"page": "/home"}'::jsonb);
            """)
            )

        op = PostgresToGCSOperator(
            task_id='export_jsonl',
            postgres_conn_id='postgres_default',
            sql='SELECT id, kind, payload FROM public.events ORDER BY id',
            bucket_name='bkt',
            object_name='exports/events.jsonl',
            export_format='jsonl',
        )
        op.execute({})

        lines = (
            gcs_store
            .get('bkt', 'exports/events.jsonl')
            .decode('utf-8')
            .strip()
            .splitlines()
        )
        parsed = [json.loads(line) for line in lines]
        assert parsed == [
            {'id': 1, 'kind': 'click', 'payload': {'btn': 'save'}},
            {'id': 2, 'kind': 'view', 'payload': {'page': '/home'}},
        ]


class TestShardedExport:
    """Sharded export via shard_size_mb preserves headers and all rows."""

    def test_sharded_csv_preserves_headers_and_row_count(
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
                CREATE TABLE public.big_export AS
                SELECT g AS id, repeat('x', 80) AS padding
                FROM generate_series(1, 30) AS g
            """)
            )

        op = PostgresToGCSOperator(
            task_id='export_sharded',
            postgres_conn_id='postgres_default',
            source_table='public.big_export',
            bucket_name='bkt',
            object_name='exports/sharded.csv',
            export_format='csv',
            shard_size_mb=0.0005,
        )
        op.execute({})

        shards = gcs_store.list_objects('bkt', prefix='exports/sharded-')
        assert len(shards) >= 2
        assert '*' in op.object_name

        collected_ids: list[int] = []
        for shard_name in shards:
            content = gcs_store.get('bkt', shard_name).decode('utf-8')
            lines = content.splitlines()
            assert lines[0] == 'id,padding'
            reader = csv.DictReader(io.StringIO(content))
            collected_ids.extend(int(r['id']) for r in reader)

        assert sorted(collected_ids) == list(range(1, 31))

    def test_sharded_csv_preserves_quoted_multiline_fields(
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
                CREATE TABLE public.multiline_export (id INTEGER PRIMARY KEY, note TEXT);
                INSERT INTO public.multiline_export VALUES
                    (1, E'line1\\nline2\\nline3'),
                    (2, E'alpha\\nbeta'),
                    (3, 'plain');
            """)
            )

        PostgresToGCSOperator(
            task_id='export_multiline',
            postgres_conn_id='postgres_default',
            source_table='public.multiline_export',
            bucket_name='bkt',
            object_name='exports/multiline.csv',
            export_format='csv',
            shard_size_mb=0.00002,
        ).execute({})

        shards = gcs_store.list_objects('bkt', prefix='exports/multiline-')
        assert len(shards) >= 2
        collected: list[tuple[int, str]] = []
        for shard_name in shards:
            content = gcs_store.get('bkt', shard_name).decode('utf-8')
            collected.extend(
                (int(r['id']), r['note']) for r in csv.DictReader(io.StringIO(content))
            )
        assert sorted(collected) == [
            (1, 'line1\nline2\nline3'),
            (2, 'alpha\nbeta'),
            (3, 'plain'),
        ]


class TestSpecialTypesAndSchema:
    """Reserved keyword columns, uuid/inet/jsonb/ENUM, BigQuery schema.json, and dry_run."""

    def test_keywords_uuid_inet_jsonb_enum_and_bq_schema(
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
            conn.execute(text("CREATE TYPE public.mood_enum AS ENUM ('happy', 'calm')"))
            conn.execute(
                text("""
                CREATE TABLE public.special_types (
                    "user" TEXT NOT NULL,
                    "order" INTEGER NOT NULL,
                    "date" DATE NOT NULL,
                    uid UUID NOT NULL,
                    ip INET NOT NULL,
                    meta JSONB NOT NULL,
                    mood public.mood_enum NOT NULL,
                    amount NUMERIC(10, 2) NOT NULL
                );
                INSERT INTO public.special_types VALUES (
                    'alice',
                    42,
                    '2026-07-01',
                    '11111111-2222-3333-4444-555555555555',
                    '192.168.1.10',
                    '{"role": "admin"}'::jsonb,
                    'happy',
                    123.45
                );
            """)
            )

        op = PostgresToGCSOperator(
            task_id='export_special',
            postgres_conn_id='postgres_default',
            source_table='public.special_types',
            bucket_name='bkt',
            object_name='exports/special.csv',
            schema_filename='exports/special.schema.json',
            schema_overrides={'amount': 'BIGNUMERIC', 'mood': 'STRING'},
            export_format='csv',
        )
        op.execute({})

        csv_text = gcs_store.get('bkt', 'exports/special.csv').decode('utf-8')
        rows = list(csv.DictReader(io.StringIO(csv_text)))
        assert len(rows) == 1
        row = rows[0]
        assert row['user'] == 'alice'
        assert row['order'] == '42'
        assert row['date'] == '2026-07-01'
        assert row['uid'] == '11111111-2222-3333-4444-555555555555'
        assert row['ip'].startswith('192.168.1.10')
        assert json.loads(row['meta']) == {'role': 'admin'}
        assert row['mood'] == 'happy'
        assert row['amount'] == '123.45'

        schema_doc = json.loads(
            gcs_store.get('bkt', 'exports/special.schema.json').decode('utf-8')
        )
        by_name = {f['name']: f for f in schema_doc}
        assert by_name['user']['type'] == 'STRING'
        assert by_name['order']['type'] == 'INTEGER'
        assert by_name['date']['type'] == 'DATE'
        assert by_name['uid']['type'] == 'STRING'
        assert by_name['ip']['type'] == 'STRING'
        assert by_name['meta']['type'] == 'JSON'
        assert by_name['mood']['type'] == 'STRING'
        assert by_name['amount']['type'] == 'BIGNUMERIC'

    def test_dry_run_performs_zero_uploads_and_zero_copy_queries(
        self,
        pg_engine: Engine,
        pg_reset: Callable[[], None],
        gcs_store: FakeGCSStore,
        fake_gcs_hook: FakeGCSHook,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        pg_reset()
        _patch_gcs(monkeypatch, fake_gcs_hook)

        # Point at a non-existent table: if COPY or inspect_pg_columns ran, it would fail!
        op = PostgresToGCSOperator(
            task_id='dry_export',
            postgres_conn_id='postgres_default',
            source_table='public.does_not_exist',
            bucket_name='bkt',
            object_name='exports/never.csv',
            schema_filename='exports/never.schema.json',
            dry_run=True,
        )
        uri = op.execute({})
        assert uri == 'gs://bkt/exports/never.csv'
        assert gcs_store.objects == {}


class TestNormalizeTypesAndLookback:
    """#31: normalize_types=True type normalization, BQ schema, and lookback_where."""

    def test_normalize_types_csv_and_bq_schema(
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
            conn.execute(text("CREATE TYPE public.tier_enum AS ENUM ('free', 'pro')"))
            conn.execute(
                text("""
                CREATE TABLE public.norm_events (
                    id INTEGER PRIMARY KEY,
                    created_at TIMESTAMP NOT NULL,
                    amount NUMERIC(12, 4) NOT NULL,
                    meta JSONB NOT NULL,
                    uid UUID NOT NULL,
                    tier public.tier_enum NOT NULL
                );
                INSERT INTO public.norm_events VALUES (
                    1,
                    '2026-07-01 12:30:45',
                    123.4500,
                    '{"role": "admin"}'::jsonb,
                    '11111111-2222-3333-4444-555555555555',
                    'pro'
                );
            """)
            )

        op = PostgresToGCSOperator(
            task_id='export_norm',
            postgres_conn_id='postgres_default',
            source_table='public.norm_events',
            bucket_name='bkt',
            object_name='exports/norm.csv',
            schema_filename='exports/norm.schema.json',
            normalize_types=True,
            export_format='csv',
        )
        op.execute({})

        csv_text = gcs_store.get('bkt', 'exports/norm.csv').decode('utf-8')
        rows = list(csv.DictReader(io.StringIO(csv_text)))
        assert len(rows) == 1
        row = rows[0]

        parsed_ts = datetime.datetime.fromisoformat(row['created_at'])
        assert parsed_ts.tzinfo is not None
        assert parsed_ts.astimezone(datetime.UTC) == datetime.datetime(
            2026, 7, 1, 12, 30, 45, tzinfo=datetime.UTC
        )
        assert row['amount'] == '123.45'
        assert json.loads(row['meta']) == {'role': 'admin'}
        assert row['uid'] == '11111111-2222-3333-4444-555555555555'
        assert row['tier'] == 'pro'

        schema_doc = json.loads(
            gcs_store.get('bkt', 'exports/norm.schema.json').decode('utf-8')
        )
        by_name = {f['name']: f for f in schema_doc}
        assert by_name['id']['type'] == 'INTEGER'
        assert by_name['created_at']['type'] == 'TIMESTAMP'
        assert by_name['amount']['type'] == 'FLOAT64'
        assert by_name['meta']['type'] == 'STRING'
        assert by_name['uid']['type'] == 'STRING'
        assert by_name['tier']['type'] == 'STRING'

    def test_lookback_where_filters_seeded_dates(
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
                CREATE TABLE public.daily_logs (
                    id INTEGER PRIMARY KEY,
                    event_date DATE NOT NULL,
                    note TEXT NOT NULL
                );
                INSERT INTO public.daily_logs VALUES
                    (1, '2026-07-01', 'too-old'),
                    (2, '2026-07-07', 'window-start'),
                    (3, '2026-07-08', 'window-mid'),
                    (4, '2026-07-10', 'window-end'),
                    (5, '2026-07-12', 'after-end');
            """)
            )

        PostgresToGCSOperator(
            task_id='export_lookback',
            postgres_conn_id='postgres_default',
            source_table='public.daily_logs',
            where=lookback_where(
                'event_date',
                lookback_days=3,
                end_date='2026-07-10',
                dialect='postgres',
            ),
            bucket_name='bkt',
            object_name='exports/lookback.csv',
            export_format='csv',
        ).execute({})

        csv_text = gcs_store.get('bkt', 'exports/lookback.csv').decode('utf-8')
        rows = list(csv.DictReader(io.StringIO(csv_text)))
        assert [(int(r['id']), r['event_date'], r['note']) for r in rows] == [
            (2, '2026-07-07', 'window-start'),
            (3, '2026-07-08', 'window-mid'),
            (4, '2026-07-10', 'window-end'),
        ]

        PostgresToGCSOperator(
            task_id='export_date_range',
            postgres_conn_id='postgres_default',
            source_table='public.daily_logs',
            where=lookback_where(
                'event_date',
                start_date='2026-07-08',
                end_date='2026-07-12',
                dialect='postgres',
            ),
            bucket_name='bkt',
            object_name='exports/range.csv',
            export_format='csv',
        ).execute({})

        range_text = gcs_store.get('bkt', 'exports/range.csv').decode('utf-8')
        range_rows = list(csv.DictReader(io.StringIO(range_text)))
        assert [int(r['id']) for r in range_rows] == [3, 4, 5]


class TestJsonlSpecialCharsRoundTrip:
    """Wave H4: JSONL export & load round-trip preserving special characters."""

    def test_jsonl_export_and_load_roundtrip_special_characters(
        self,
        pg_engine: Engine,
        pg_reset: Callable[[], None],
        gcs_store: FakeGCSStore,
        fake_gcs_hook: FakeGCSHook,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        pg_reset()
        _patch_gcs(monkeypatch, fake_gcs_hook)

        special_rows = [
            (1, r'C:\Users\test\n'),
            (2, 'say "hello"'),
            (3, 'line1\nline2'),
            (4, 'col1\tcol2'),
            (5, 'say "hello"\nline2 😂'),
            (6, '♥️ çã'),
        ]
        with pg_engine.begin() as conn:
            conn.execute(
                text("""
                CREATE TABLE public.special_src (
                    id INTEGER PRIMARY KEY,
                    txt TEXT NOT NULL
                );
                CREATE TABLE public.special_dst (
                    id INTEGER PRIMARY KEY,
                    txt TEXT NOT NULL
                );
            """)
            )
            for row_id, txt in special_rows:
                conn.execute(
                    text('INSERT INTO public.special_src (id, txt) VALUES (:id, :txt)'),
                    {'id': row_id, 'txt': txt},
                )

        PostgresToGCSOperator(
            task_id='export_special_jsonl',
            postgres_conn_id='postgres_default',
            sql='SELECT id, txt FROM public.special_src ORDER BY id',
            bucket_name='bkt',
            object_name='exports/special.jsonl',
            export_format='jsonl',
        ).execute({})

        raw = gcs_store.get('bkt', 'exports/special.jsonl')
        assert raw.count(b'\n') == len(special_rows)
        assert raw.endswith(b'\n')
        assert '😂'.encode() in raw
        assert b'\\ud83d' not in raw
        assert b'\\ude02' not in raw
        assert '\ufffd'.encode() not in raw
        parsed = [json.loads(line) for line in raw.splitlines()]
        assert [(r['id'], r['txt']) for r in parsed] == special_rows

        PostgresToGCSOperator(
            task_id='export_special_jsonl_sharded',
            postgres_conn_id='postgres_default',
            sql='SELECT id, txt FROM public.special_src ORDER BY id',
            bucket_name='bkt',
            object_name='exports/special_sharded.jsonl',
            export_format='jsonl',
            shard_size_mb=0.00001,
        ).execute({})

        shards = gcs_store.list_objects('bkt', prefix='exports/special_sharded-')
        assert len(shards) >= 2
        shard_payloads = [gcs_store.get('bkt', shard) for shard in shards]
        assert b''.join(shard_payloads) == raw
        for shard_raw in shard_payloads:
            assert shard_raw.endswith(b'\n')
            assert all(
                isinstance(json.loads(line), dict)
                for line in shard_raw.split(b'\n')[:-1]
            )

        GCSToPostgresOperator(
            task_id='load_special_jsonl',
            target_table_name='public.special_dst',
            bucket_name='bkt',
            object_name='exports/special.jsonl',
            postgres_conn_id='postgres_default',
        ).execute({})

        with pg_engine.connect() as conn:
            loaded_rows = conn.execute(
                text('SELECT id, txt FROM public.special_dst ORDER BY id')
            ).fetchall()
        assert loaded_rows == special_rows
