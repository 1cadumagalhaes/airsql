"""Unit tests for PostgresToGCSOperator and export_postgres_to_gcs."""

from __future__ import annotations

from typing import Any, cast

import pytest

from airsql import modes
from airsql.transfers._pg_copy import export_postgres_to_gcs
from airsql.transfers.postgres_gcs import PostgresToGCSOperator
from tests.conftest import FakeGCSHook, FakePGConn, FakePostgresHook


class _BoomCopy:
    def __enter__(self) -> _BoomCopy:
        return self

    def __exit__(self, *args: object) -> None:
        return None

    def read(self) -> bytes:
        raise RuntimeError('stream boom')


class _ExplodingCursor:
    def __enter__(self) -> _ExplodingCursor:
        return self

    def __exit__(self, *args: object) -> None:
        return None

    def execute(self, *args: object, **kwargs: object) -> None:
        return None

    def fetchall(self) -> list[Any]:
        return [(23, 'int4', None, 'b')]

    @property
    def description(self) -> list[Any]:
        return [('a', 23, None, None, None, None, None)]

    def copy(self, *args: object) -> _BoomCopy:
        return _BoomCopy()


class _ExplodingConn:
    def __enter__(self) -> _ExplodingConn:
        return self

    def __exit__(self, *args: object) -> None:
        return None

    def cursor(self) -> _ExplodingCursor:
        return _ExplodingCursor()

    def commit(self) -> None:
        return None


class TestPostgresToGCSContracts:
    """Verify format validation, keyword quoting, CopyStream GCS streaming, and dry_run."""

    def test_avro_export_format_raises_value_error(self) -> None:
        with pytest.raises(ValueError, match='CSV and JSONL only'):
            PostgresToGCSOperator(
                task_id='bad_fmt',
                postgres_conn_id='postgres_conn',
                source_table='public.user',
                bucket_name='my-bucket',
                object_name='out.avro',
                export_format='avro',
            )

    def test_dry_run_exits_before_pg_or_gcs_io(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setattr(
            'airsql.transfers._pg_copy.PostgresHook',
            lambda *a, **kw: pytest.fail('PostgresHook must not be called in dry_run'),
        )
        monkeypatch.setattr(
            'airsql.transfers._pg_copy.GCSHook',
            lambda *a, **kw: pytest.fail('GCSHook must not be called in dry_run'),
        )
        op = PostgresToGCSOperator(
            task_id='dry_export',
            postgres_conn_id='postgres_conn',
            source_table='public.orders',
            bucket_name='my-bucket',
            object_name='out.csv',
            dry_run=True,
        )
        assert op.execute({}) == 'gs://my-bucket/out.csv'

    def test_quotes_lowercase_sql_keywords_uses_get_conn_zero_count_and_pg_type_any(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        def _handler(sql_text: str, params: Any) -> dict[str, Any] | None:
            if 'LIMIT 0' in sql_text:
                return {
                    'description': [
                        ('user', 25, None, None, None, None, None),
                        ('order', 23, None, None, None, None, None),
                        ('date', 1082, None, None, None, None, None),
                    ],
                    'rows': [],
                }
            if 'FROM pg_type' in sql_text:
                return {
                    'rows': [
                        (25, 'text', None, 'b'),
                        (23, 'int4', None, 'b'),
                        (1082, 'date', None, 'b'),
                    ]
                }
            return {'rows': []}

        pg_conn = FakePGConn(query_handler=_handler)
        pg_conn.copy_out_chunks = [b'user,order,date\nalice,1,2026-01-15\n']
        pg_conn.copy_out_rowcount = 1
        pg_hook = FakePostgresHook('postgres_conn', pg_conn)
        gcs_hook = FakeGCSHook()

        get_conn_calls = 0
        orig_get_conn = gcs_hook.get_conn

        def _tracked_get_conn():
            nonlocal get_conn_calls
            get_conn_calls += 1
            return orig_get_conn()

        monkeypatch.setattr(gcs_hook, 'get_conn', _tracked_get_conn)

        res = export_postgres_to_gcs(
            cast('Any', pg_hook),
            cast('Any', gcs_hook),
            modes.TableSource('public.user'),
            'my-bucket',
            'exports/user.csv',
            modes.CopyStream(),
        )

        assert res.gcs_uri == 'gs://my-bucket/exports/user.csv'
        assert get_conn_calls == 1
        assert (
            gcs_hook.store[('my-bucket', 'exports/user.csv')]
            == b'user,order,date\nalice,1,2026-01-15\n'
        )

        executed_sqls = [q for q, _ in pg_conn.executed]
        # Zero COUNT(*) pre-queries
        assert not any('COUNT(*)' in q.upper() for q in executed_sqls)

        # pg_type queried with ANY(%s) and list of integer OIDs
        pg_type_calls = [(q, p) for q, p in pg_conn.executed if 'FROM pg_type' in q]
        assert len(pg_type_calls) == 1
        assert 'WHERE t.oid=ANY(%s)' in pg_type_calls[0][0]
        assert pg_type_calls[0][1] == ([25, 23, 1082],)

        # Lowercase SQL keywords quoted in both table and column identifiers
        assert len(pg_conn.copy_statements) == 1
        copy_sql = pg_conn.copy_statements[0]
        assert '"public"."user"' in copy_sql
        assert '"user"' in copy_sql
        assert '"order"' in copy_sql
        assert '"date"' in copy_sql

    def test_failed_unsharded_export_cleans_up_partial_gcs_object(self) -> None:
        pg_conn = FakePGConn()
        pg_hook = FakePostgresHook('postgres_conn', pg_conn)
        gcs_hook = FakeGCSHook()
        gcs_hook.store[('my-bucket', 'exports/fail.csv')] = b'partial'

        cast('Any', pg_hook).get_conn = _ExplodingConn
        with pytest.raises(RuntimeError, match='stream boom'):
            export_postgres_to_gcs(
                cast('Any', pg_hook),
                cast('Any', gcs_hook),
                modes.QuerySource('SELECT 1 AS a'),
                'my-bucket',
                'exports/fail.csv',
                modes.CopyStream(),
            )
        assert ('my-bucket', 'exports/fail.csv') in gcs_hook.deleted

    def test_empty_sharded_export_writes_header_shard(self) -> None:
        pg_conn = FakePGConn(
            query_handler=lambda sql_text, _: (
                {'description': [('id', 23, None, None, None, None, None)], 'rows': []}
                if 'LIMIT 0' in sql_text
                else {'rows': [(23, 'int4', None, 'b')]}
                if 'FROM pg_type' in sql_text
                else {'rows': []}
            )
        )
        pg_conn.copy_out_chunks = [b'id\n']
        pg_conn.copy_out_rowcount = 0
        pg_hook = FakePostgresHook('postgres_conn', pg_conn)
        gcs_hook = FakeGCSHook()

        res = export_postgres_to_gcs(
            cast('Any', pg_hook),
            cast('Any', gcs_hook),
            modes.TableSource('public.empty_tbl'),
            'my-bucket',
            'exports/empty.csv',
            modes.CopyStream(),
            shard_size_mb=0.001,
        )
        matching = [k for (_, k) in gcs_hook.store if k.startswith('exports/empty-')]
        assert len(matching) == 1
        assert gcs_hook.store[('my-bucket', matching[0])] == b'id\n'
        assert res.summary.rows_extracted == 0
