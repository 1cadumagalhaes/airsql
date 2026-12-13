"""PostgreSQL 16 integration tests for PostgreSQL-to-GCS exports."""

from __future__ import annotations

import csv
import io
import json
from typing import TYPE_CHECKING

import pytest
from sqlalchemy import text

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
