"""Unit tests for PostgresToGCSOperator and export_postgres_to_gcs."""

from __future__ import annotations

import ast
import importlib.util
import io
import json
import sys
from pathlib import Path
from types import SimpleNamespace
from typing import Any, ClassVar, cast

import pytest
from airflow.sdk import Asset
from google.api_core.exceptions import PreconditionFailed
from google.cloud.storage import Client as GCSClient
from google.cloud.storage.fileio import BlobWriter

import airsql
from airsql import modes
from airsql import transfers as transfers_pkg
from airsql.enums import PostgresExportFormat
from airsql.transfers import _common as cmn
from airsql.transfers import _pg_copy, _predicates
from airsql.transfers._pg_copy import (
    _copy_unsharded,
    _open_gcs,
    export_postgres_to_gcs,
)
from airsql.transfers.postgres_gcs import PostgresToGCSOperator
from tests.conftest import FakeGCSHook, FakePGConn, FakePostgresHook


class _BoomCopy:
    def __init__(self, chunks: list[bytes] | None = None) -> None:
        self._chunks = list(chunks or [])

    def __enter__(self) -> _BoomCopy:
        return self

    def __exit__(self, *args: object) -> None:
        return None

    def read(self) -> bytes:
        if self._chunks:
            return self._chunks.pop(0)
        raise RuntimeError('stream boom')


class _ExplodingCursor:
    def __init__(self, chunks: list[bytes] | None = None) -> None:
        self._chunks = chunks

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
        return _BoomCopy(self._chunks)


class _ExplodingConn:
    chunks: ClassVar[list[bytes] | None] = None

    def __enter__(self) -> _ExplodingConn:
        return self

    def __exit__(self, *args: object) -> None:
        return None

    def cursor(self) -> _ExplodingCursor:
        return _ExplodingCursor(self.chunks)

    def commit(self) -> None:
        return None


class _ExplodingPartialConn(_ExplodingConn):
    chunks: ClassVar[list[bytes] | None] = [b'a\n']


def _make_gen_gcs_hook(
    store: dict[tuple[str, str], bytes],
    generations: dict[str, int],
    blob_deletes: list[tuple[str, int | None]],
    open_calls: list[tuple[str, int | None]],
    *,
    omit_generation: bool = False,
) -> Any:
    class _GenStream(io.BytesIO):
        def __init__(self, b: str, o: str, gen: int) -> None:
            super().__init__()
            self._b, self._o, self._gen = b, o, gen

        def close(self) -> None:
            store[(self._b, self._o)] = self.getvalue()
            generations[self._o] = self._gen
            super().close()

    def _make_blob(b: str, o: str) -> Any:
        blob_ns = SimpleNamespace(generation=generations.get(o))

        def _open(
            mode: str = 'rb', *, if_generation_match: int | None = None
        ) -> io.IOBase:
            _ = mode
            open_calls.append((o, if_generation_match))
            stream = _GenStream(b, o, 50 + len(open_calls))
            if not omit_generation:
                orig_close = stream.close

                def _close_with_gen() -> None:
                    orig_close()
                    blob_ns.generation = generations[o]

                cast('Any', stream).close = _close_with_gen
            return stream

        def _upload_from_file(
            file_obj: Any,
            *,
            content_type: str = '',
            if_generation_match: int | None = None,
        ) -> None:
            _ = content_type
            open_calls.append((o, if_generation_match))
            store[(b, o)] = file_obj.read()
            gen = 50 + len(open_calls)
            generations[o] = gen
            if not omit_generation:
                blob_ns.generation = gen

        def _delete(*, if_generation_match: int | None = None) -> None:
            blob_deletes.append((o, if_generation_match))
            store.pop((b, o), None)

        blob_ns.open = _open
        blob_ns.upload_from_file = _upload_from_file
        blob_ns.delete = _delete
        return blob_ns

    return SimpleNamespace(
        list=lambda bucket_name, prefix='': sorted(
            o for (b, o) in store if b == bucket_name and o.startswith(prefix)
        ),
        get_conn=lambda: SimpleNamespace(
            bucket=lambda b: SimpleNamespace(
                blob=lambda o: _make_blob(b, o),
                get_blob=lambda o: _make_blob(b, o) if (b, o) in store else None,
            )
        ),
    )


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
        store: dict[tuple[str, str], bytes] = {}
        generations: dict[str, int] = {}
        blob_deletes: list[tuple[str, int | None]] = []
        open_calls: list[tuple[str, int | None]] = []
        pg_conn = FakePGConn()
        pg_hook = FakePostgresHook('postgres_conn', pg_conn)
        gcs_hook = _make_gen_gcs_hook(store, generations, blob_deletes, open_calls)

        cast('Any', pg_hook).get_conn = _ExplodingPartialConn
        with pytest.raises(RuntimeError, match='stream boom'):
            export_postgres_to_gcs(
                cast('Any', pg_hook),
                gcs_hook,
                modes.QuerySource('SELECT 1 AS a'),
                'my-bucket',
                'exports/fail.csv',
                modes.CopyStream(),
            )
        assert blob_deletes == [('exports/fail.csv', 51)]
        assert ('my-bucket', 'exports/fail.csv') not in store

    def test_failed_unsharded_export_before_write_preserves_existing_object(
        self,
    ) -> None:
        pg_conn = FakePGConn()
        pg_hook = FakePostgresHook('postgres_conn', pg_conn)
        gcs_hook = FakeGCSHook()
        gcs_hook.store[('my-bucket', 'exports/keep.csv')] = b'existing-data'

        cast('Any', pg_hook).get_conn = _ExplodingConn
        with pytest.raises(RuntimeError, match='stream boom'):
            export_postgres_to_gcs(
                cast('Any', pg_hook),
                cast('Any', gcs_hook),
                modes.QuerySource('SELECT 1 AS a'),
                'my-bucket',
                'exports/keep.csv',
                modes.CopyStream(),
            )
        assert gcs_hook.deleted == []
        assert gcs_hook.store[('my-bucket', 'exports/keep.csv')] == b'existing-data'

        cast('Any', pg_hook).get_conn = _ExplodingPartialConn
        with pytest.raises(RuntimeError, match='stream boom'):
            export_postgres_to_gcs(
                cast('Any', pg_hook),
                cast('Any', gcs_hook),
                modes.QuerySource('SELECT 1 AS a'),
                'my-bucket',
                'exports/keep.csv',
                modes.CopyStream(via_temp_file=True),
            )
        assert gcs_hook.deleted == []
        assert gcs_hook.store[('my-bucket', 'exports/keep.csv')] == b'existing-data'

        # Even when streaming directly and failing after partial write, a pre-existing
        # object must NEVER be deleted on failure.
        gcs_hook.store[('my-bucket', 'exports/keep.csv')] = b'existing-data'
        with pytest.raises(RuntimeError, match='stream boom'):
            export_postgres_to_gcs(
                cast('Any', pg_hook),
                cast('Any', gcs_hook),
                modes.QuerySource('SELECT 1 AS a'),
                'my-bucket',
                'exports/keep.csv',
                modes.CopyStream(via_temp_file=False),
            )
        assert gcs_hook.deleted == []

    def test_auto_switch_format_removed_dead_knob(self) -> None:
        with pytest.raises(TypeError, match='auto_switch_format'):
            PostgresToGCSOperator(
                task_id='dead_knob',
                postgres_conn_id='postgres_conn',
                source_table='public.docs',
                bucket_name='my-bucket',
                object_name='exports/docs.csv',
                auto_switch_format=True,
            )

    def test_jsonl_export_uses_csv_control_char_escaping_and_no_arrow_export(
        self,
    ) -> None:
        assert not hasattr(modes, 'ArrowExport')
        op = PostgresToGCSOperator(
            task_id='jsonl_op',
            postgres_conn_id='postgres_conn',
            source_table='public.docs',
            bucket_name='my-bucket',
            object_name='exports/docs.jsonl',
            export_format='jsonl',
            use_copy=False,
        )
        assert isinstance(op._build_engine(), modes.CopyStream)

        pg_conn = FakePGConn(
            query_handler=lambda sql_text, _: (
                {'description': [('id', 23, None, None, None, None, None)], 'rows': []}
                if 'LIMIT 0' in sql_text
                else {'rows': [(23, 'int4', None, 'b')]}
                if 'FROM pg_type' in sql_text
                else {'rows': []}
            )
        )
        pg_conn.copy_out_chunks = [b'{"id":1,"path":"a\\\\b"}\n']
        pg_conn.copy_out_rowcount = 1
        pg_hook = FakePostgresHook('postgres_conn', pg_conn)
        gcs_hook = FakeGCSHook()

        export_postgres_to_gcs(
            cast('Any', pg_hook),
            cast('Any', gcs_hook),
            modes.TableSource('public.docs'),
            'my-bucket',
            'exports/docs.jsonl',
            modes.CopyStream(fmt=PostgresExportFormat.JSONL),
        )
        copy_sql = pg_conn.copy_statements[0]
        assert 'row_to_json(_t)::text' in copy_sql
        assert (
            "FORMAT CSV, HEADER false, DELIMITER E'\\x02', QUOTE E'\\x01'" in copy_sql
        )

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

    def test_emits_inlets_outlets_and_openlineage_facets(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        op = PostgresToGCSOperator(
            task_id='pg_gcs_assets',
            postgres_conn_id='postgres_conn',
            source_table='public.orders',
            bucket_name='my-bucket',
            object_name='exports/orders.csv',
        )
        assert op.inlets == [Asset(uri='airsql://postgres/postgres_conn/public.orders')]
        assert op.outlets == [Asset(uri='gs://my-bucket/exports/orders.csv')]
        assert op.get_openlineage_facets_on_start() is None
        assert op.get_openlineage_facets_on_complete() is None

        sql_op = PostgresToGCSOperator(
            task_id='pg_gcs_sql',
            postgres_conn_id='postgres_conn',
            sql='SELECT 1',
            bucket_name='my-bucket',
            object_name='exports/query.csv',
        )
        assert sql_op.inlets == []
        assert sql_op.outlets == [Asset(uri='gs://my-bucket/exports/query.csv')]

        disabled = PostgresToGCSOperator(
            task_id='pg_gcs_disabled',
            postgres_conn_id='postgres_conn',
            source_table='public.orders',
            bucket_name='my-bucket',
            object_name='exports/orders.csv',
            emit_asset=False,
        )
        assert disabled.inlets == []
        assert disabled.outlets == []

        class FakeDataset:
            def __init__(
                self, namespace: str, name: str, facets: dict[str, Any] | None = None
            ) -> None:
                self.namespace = namespace
                self.name = name
                self.facets = facets or {}

        class FakeOperatorLineage:
            def __init__(self, inputs: list[Any], outputs: list[Any]) -> None:
                self.inputs = inputs
                self.outputs = outputs

        monkeypatch.setitem(sys.modules, 'openlineage', SimpleNamespace())
        monkeypatch.setitem(sys.modules, 'openlineage.client', SimpleNamespace())
        monkeypatch.setitem(
            sys.modules,
            'openlineage.client.event_v2',
            SimpleNamespace(Dataset=FakeDataset),
        )
        monkeypatch.setitem(
            sys.modules, 'airflow.providers.openlineage', SimpleNamespace()
        )
        monkeypatch.setitem(
            sys.modules, 'airflow.providers.openlineage.extractors', SimpleNamespace()
        )
        monkeypatch.setitem(
            sys.modules,
            'airflow.providers.openlineage.extractors.base',
            SimpleNamespace(OperatorLineage=FakeOperatorLineage),
        )
        lineage = cast('FakeOperatorLineage', op.get_openlineage_facets_on_start())
        assert isinstance(lineage, FakeOperatorLineage)
        assert (lineage.inputs[0].namespace, lineage.inputs[0].name) == (
            'airsql://postgres/postgres_conn',
            'public.orders',
        )
        assert (lineage.outputs[0].namespace, lineage.outputs[0].name) == (
            'gs://my-bucket',
            'exports/orders.csv',
        )

    def test_normalize_types_casts_sql_and_maps_bq_schema(self) -> None:
        def _handler(sql_text: str, params: Any) -> dict[str, Any] | None:
            if 'LIMIT 0' in sql_text:
                return {
                    'description': [
                        ('ts_naive', 1114, None, None, None, None, None),
                        ('ts_tz', 1184, None, None, None, None, None),
                        ('amt', 1700, None, None, None, None, None),
                        ('dec_col', 1701, None, None, None, None, None),
                        ('payload_json', 114, None, None, None, None, None),
                        ('payload_jsonb', 3802, None, None, None, None, None),
                        ('ext_id', 2950, None, None, None, None, None),
                        ('status', 99999, None, None, None, None, None),
                    ],
                    'rows': [],
                }
            if 'FROM pg_type' in sql_text:
                return {
                    'rows': [
                        (1114, 'timestamp', None, 'b'),
                        (1184, 'timestamptz', None, 'b'),
                        (1700, 'numeric', None, 'b'),
                        (1701, 'decimal', None, 'b'),
                        (114, 'json', None, 'b'),
                        (3802, 'jsonb', None, 'b'),
                        (2950, 'uuid', None, 'b'),
                        (99999, 'status_enum', None, 'e'),
                    ]
                }
            return {'rows': []}

        pg_conn = FakePGConn(query_handler=_handler)
        pg_conn.copy_out_chunks = [b'ts_naive,ts_tz\n']
        pg_hook = FakePostgresHook('postgres_conn', pg_conn)
        gcs_hook = FakeGCSHook()

        op = PostgresToGCSOperator(
            task_id='norm_export',
            postgres_conn_id='postgres_conn',
            source_table='public.events',
            bucket_name='my-bucket',
            object_name='exports/events.csv',
            schema_filename='exports/events.schema.json',
            schema_overrides={'dec_col': 'NUMERIC'},
            normalize_types=True,
        )
        src = modes.TableSource(op.source_table or '', op.where)
        export_postgres_to_gcs(
            cast('Any', pg_hook),
            cast('Any', gcs_hook),
            src,
            op.bucket_name,
            op.object_name,
            op._build_engine(),
            schema_filename=op.schema_filename,
            schema_overrides=op.schema_overrides,
            normalize_types=op.normalize_types,
        )

        copy_sql = pg_conn.copy_statements[0]
        assert '("ts_naive" AT TIME ZONE \'UTC\') AS "ts_naive"' in copy_sql
        assert (
            'AT TIME ZONE' not in copy_sql.split('"ts_tz"')[0].split('"ts_naive"')[-1]
        )
        assert 'CAST("amt" AS DOUBLE PRECISION) AS "amt"' in copy_sql
        assert 'CAST("dec_col" AS DOUBLE PRECISION) AS "dec_col"' in copy_sql
        assert 'CAST("payload_json" AS TEXT) AS "payload_json"' in copy_sql
        assert 'CAST("payload_jsonb" AS TEXT) AS "payload_jsonb"' in copy_sql
        assert 'CAST("ext_id" AS TEXT) AS "ext_id"' in copy_sql
        assert 'CAST("status" AS TEXT) AS "status"' in copy_sql

        schema = json.loads(
            gcs_hook.store[('my-bucket', 'exports/events.schema.json')].decode('utf-8')
        )
        by_name = {f['name']: f['type'] for f in schema}
        assert by_name == {
            'ts_naive': 'TIMESTAMP',
            'ts_tz': 'TIMESTAMP',
            'amt': 'FLOAT64',
            'dec_col': 'NUMERIC',
            'payload_json': 'STRING',
            'payload_jsonb': 'STRING',
            'ext_id': 'STRING',
            'status': 'STRING',
        }

    def test_lookback_where_valid_and_invalid_inputs(self) -> None:
        assert (
            cmn.lookback_where('created_at', lookback_days=7)
            == '"created_at" >= (CURRENT_DATE - INTERVAL \'7 days\')'
        )
        assert (
            cmn.lookback_where(
                'u.created_at',
                lookback_days=3,
                end_date='2026-01-15',
                dialect='postgres',
            )
            == '"u"."created_at" >= (DATE \'2026-01-15\' - INTERVAL \'3 days\') '
            'AND "u"."created_at" <= DATE \'2026-01-15\''
        )
        assert (
            cmn.lookback_where(
                'created_at',
                start_date='2026-01-01T00:00:00Z',
                end_date='{{ ts }}',
                dialect='postgres',
            )
            == '"created_at" >= \'2026-01-01T00:00:00Z\' '
            'AND "created_at" <= \'{{ ts }}\''
        )
        assert (
            cmn.lookback_where('dt', lookback_days=7, dialect='bigquery')
            == '`dt` >= DATE_SUB(CURRENT_DATE(), INTERVAL 7 DAY)'
        )
        assert (
            cmn.lookback_where(
                't.dt', lookback_days=7, end_date='{{ ds }}', dialect='bigquery'
            )
            == "`t`.`dt` >= DATE_SUB(DATE('{{ ds }}'), INTERVAL 7 DAY) "
            "AND `t`.`dt` <= DATE('{{ ds }}')"
        )
        assert (
            cmn.lookback_where(
                'dt', start_date='2026-01-01', end_date='2026-01-15', dialect='bigquery'
            )
            == "`dt` >= DATE('2026-01-01') AND `dt` <= DATE('2026-01-15')"
        )
        assert (
            cmn.lookback_where(
                'dt',
                start_date='2026-01-01T00:00:00Z',
                end_date='{{ ts }}',
                dialect='bigquery',
            )
            == "`dt` >= TIMESTAMP('2026-01-01T00:00:00Z') "
            "AND `dt` <= TIMESTAMP('{{ ts }}')"
        )

        with pytest.raises(ValueError, match='mutually exclusive'):
            cmn.lookback_where('dt', lookback_days=7, start_date='2026-01-01')
        with pytest.raises(ValueError, match='At least one'):
            cmn.lookback_where('dt')
        with pytest.raises(ValueError, match='positive integer'):
            cmn.lookback_where('dt', lookback_days=0)
        with pytest.raises(ValueError, match='positive integer'):
            cmn.lookback_where('dt', lookback_days=True)
        with pytest.raises(ValueError, match='Invalid column identifier'):
            cmn.lookback_where('dt; DROP TABLE x', lookback_days=1)
        with pytest.raises(ValueError, match='Invalid start_date'):
            cmn.lookback_where('dt', start_date="2026-01-01'; DROP TABLE x")
        with pytest.raises(ValueError, match='Invalid end_date'):
            cmn.lookback_where('dt', end_date='2026-01-01"')
        with pytest.raises(ValueError, match='Invalid ISO date'):
            cmn.lookback_where('dt', start_date='2026-01-01 OR 1=1')

        # Strict template macro allowlist
        assert (
            cmn.lookback_where(
                'dt',
                start_date='{{ macros.ds_add(ds, -7) }}',
                end_date='{{ prev_ds }}',
            )
            == '"dt" >= DATE \'{{ macros.ds_add(ds, -7) }}\' '
            'AND "dt" <= DATE \'{{ prev_ds }}\''
        )
        assert (
            cmn.lookback_where(
                'dt',
                start_date='{{ yesterday_ds }}',
                end_date='{{ data_interval_end }}',
                dialect='bigquery',
            )
            == "`dt` >= DATE('{{ yesterday_ds }}') "
            "AND `dt` <= TIMESTAMP('{{ data_interval_end }}')"
        )
        for bad_tpl in (
            '{{ params.date }}',
            "{{ dag_run.conf['x'] }}",
            '{{ ds | upper }}',
            '{{ execution_date }}',
            '{{ ds }}{{ ts }}',
        ):
            with pytest.raises(ValueError, match='Invalid'):
                cmn.lookback_where('dt', start_date=bad_tpl)

    def test_predicates_zero_provider_import_and_reexports(self) -> None:
        assert (
            airsql.lookback_where
            is transfers_pkg.lookback_where
            is cmn.lookback_where
            is _predicates.lookback_where
        )
        pred_path = Path('src/airsql/transfers/_predicates.py')
        tree = ast.parse(pred_path.read_text(encoding='utf-8'))
        imported: list[str] = []
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                imported.extend(alias.name for alias in node.names)
            elif isinstance(node, ast.ImportFrom) and node.module:
                imported.append(node.module)
        assert not any(
            m.startswith(('airflow', 'google', 'psycopg')) for m in imported
        ), imported

        init_tree = ast.parse(
            Path('src/airsql/__init__.py').read_text(encoding='utf-8')
        )
        init_froms = [
            node.module
            for node in ast.walk(init_tree)
            if isinstance(node, ast.ImportFrom) and node.module
        ]
        assert 'airsql.transfers._predicates' in init_froms
        assert 'airsql.transfers._common' not in init_froms

        spec = importlib.util.spec_from_file_location('_isolated_predicates', pred_path)
        assert spec is not None
        assert spec.loader is not None
        mod = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(mod)
        assert mod.lookback_where('dt', lookback_days=1) == (
            '"dt" >= (CURRENT_DATE - INTERVAL \'1 days\')'
        )

    def test_quote_bq_table_validation(self) -> None:
        assert cmn.quote_bq_table('proj.ds.tbl').as_string(None) == '`proj.ds.tbl`'
        assert cmn.quote_bq_table('ds.tbl').as_string(None) == '`ds.tbl`'
        assert (
            cmn.quote_bq_table('my-gcp-project.my_ds.my_tbl').as_string(None)
            == '`my-gcp-project.my_ds.my_tbl`'
        )
        for bad in (
            '',
            'only_one_part',
            'a.b.c.d',
            'proj..tbl',
            'proj.ds.tbl; DROP TABLE x',
            'proj.ds.tbl`',
            'proj.ds.tbl--comment',
            'proj.ds.tbl WHERE 1=1',
            'proj.ds.tbl\nSELECT 1',
        ):
            with pytest.raises(ValueError, match='Invalid BigQuery table identifier'):
                cmn.quote_bq_table(bad)

    def test_cleanup_gcs_owned_skips_delete_when_blob_generation_is_none(
        self, caplog: pytest.LogCaptureFixture
    ) -> None:
        blob_deletes: list[tuple[str, dict[str, Any]]] = []

        def _make_blob(o: str) -> Any:
            def _delete(**kw: Any) -> None:
                blob_deletes.append((o, kw))

            return SimpleNamespace(delete=_delete)

        hook = SimpleNamespace(
            get_conn=lambda: SimpleNamespace(
                bucket=lambda b: SimpleNamespace(blob=_make_blob)
            ),
            delete=lambda **kw: pytest.fail(
                'hook.delete must not run when blob.delete exists'
            ),
        )
        caplog.set_level('WARNING')
        cmn.cleanup_gcs_owned(
            cast('Any', hook),
            'my-bucket',
            {'exports/no_gen.csv': None, 'exports/ok.csv': 77},
        )
        assert blob_deletes == [('exports/ok.csv', {'if_generation_match': 77})]
        assert 'missing generation precondition' in caplog.text

    def test_sharded_export_failure_uses_generation_matched_cleanup(self) -> None:
        store: dict[tuple[str, str], bytes] = {}
        generations: dict[str, int] = {}
        blob_deletes: list[tuple[str, int | None]] = []
        open_calls: list[tuple[str, int | None]] = []
        hook = _make_gen_gcs_hook(store, generations, blob_deletes, open_calls)

        class _ShardBoomConn(_ExplodingConn):
            chunks: ClassVar[list[bytes] | None] = [b'a\n1\n2\n']

        pg_hook = FakePostgresHook('postgres_conn', FakePGConn())
        cast('Any', pg_hook).get_conn = _ShardBoomConn
        with pytest.raises(RuntimeError, match='stream boom'):
            export_postgres_to_gcs(
                cast('Any', pg_hook),
                hook,
                modes.QuerySource('SELECT 1 AS a'),
                'my-bucket',
                'exports/fail_shard.csv',
                modes.CopyStream(),
                shard_size_mb=4 / (1024 * 1024),
            )
        assert len(open_calls) == 2
        assert all(match == 0 for _, match in open_calls)
        assert blob_deletes == [(open_calls[0][0], 51), (open_calls[1][0], 52)]

    def test_unsharded_export_failure_skips_none_gen_and_matches_present_gen(
        self,
    ) -> None:
        store: dict[tuple[str, str], bytes] = {}
        generations: dict[str, int] = {}
        blob_deletes: list[tuple[str, int | None]] = []
        open_calls: list[tuple[str, int | None]] = []

        pg_hook = FakePostgresHook('postgres_conn', FakePGConn())
        cast('Any', pg_hook).get_conn = _ExplodingPartialConn

        hook_no_gen = _make_gen_gcs_hook(
            store, generations, blob_deletes, open_calls, omit_generation=True
        )
        with pytest.raises(RuntimeError, match='stream boom'):
            export_postgres_to_gcs(
                cast('Any', pg_hook),
                hook_no_gen,
                modes.QuerySource('SELECT 1 AS a'),
                'my-bucket',
                'exports/no_gen_fail.csv',
                modes.CopyStream(),
            )
        assert open_calls == [('exports/no_gen_fail.csv', 0)]
        assert blob_deletes == []

        open_calls.clear()
        hook_with_gen = _make_gen_gcs_hook(store, generations, blob_deletes, open_calls)
        with pytest.raises(RuntimeError, match='stream boom'):
            export_postgres_to_gcs(
                cast('Any', pg_hook),
                hook_with_gen,
                modes.QuerySource('SELECT 1 AS a'),
                'my-bucket',
                'exports/with_gen_fail.csv',
                modes.CopyStream(),
            )
        assert open_calls == [('exports/with_gen_fail.csv', 0)]
        assert blob_deletes == [('exports/with_gen_fail.csv', 51)]

    def test_upload_preconditions_and_last_uploaded_objects_receipts(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        upload_calls: list[tuple[str, int | None]] = []

        class _ReceiptGCSHook:
            def __init__(self) -> None:
                self.store: dict[tuple[str, str], bytes] = {}
                self.gens: dict[str, int] = {}

            def list(self, bucket_name: str, prefix: str = '') -> Any:
                return sorted(
                    o
                    for (b, o) in self.store
                    if b == bucket_name and o.startswith(prefix)
                )

            def get_conn(self) -> Any:
                def _make_blob(b: str, o: str) -> Any:
                    blob_ns = SimpleNamespace(generation=self.gens.get(o))

                    def _upload_from_file(
                        file_obj: Any,
                        *,
                        content_type: str = '',
                        if_generation_match: int | None = None,
                    ) -> None:
                        _ = content_type
                        upload_calls.append((o, if_generation_match))
                        self.store[(b, o)] = file_obj.read()
                        gen = 80 + len(upload_calls)
                        self.gens[o] = gen
                        blob_ns.generation = gen

                    blob_ns.upload_from_file = _upload_from_file
                    return blob_ns

                return SimpleNamespace(
                    bucket=lambda b: SimpleNamespace(
                        blob=lambda o: _make_blob(b, o),
                        get_blob=lambda o: (
                            _make_blob(b, o) if (b, o) in self.store else None
                        ),
                    )
                )

        pg_conn = FakePGConn(
            query_handler=lambda sql_text, _: (
                {'description': [('id', 23, None, None, None, None, None)], 'rows': []}
                if 'LIMIT 0' in sql_text
                else {'rows': [(23, 'int4', None, 'b')]}
                if 'FROM pg_type' in sql_text
                else {'rows': []}
            )
        )
        pg_conn.copy_out_chunks = [b'id\n1\n']
        pg_conn.copy_out_rowcount = 1
        pg_hook = FakePostgresHook('postgres_conn', pg_conn)
        gcs_hook = _ReceiptGCSHook()

        monkeypatch.setattr(
            'airsql.transfers._pg_copy.PostgresHook', lambda *a, **kw: pg_hook
        )
        monkeypatch.setattr(
            'airsql.transfers._pg_copy.GCSHook', lambda *a, **kw: gcs_hook
        )

        op = PostgresToGCSOperator(
            task_id='receipt_op',
            postgres_conn_id='postgres_conn',
            source_table='public.src',
            bucket_name='my-bucket',
            object_name='exports/receipt.csv',
            schema_filename='exports/receipt.schema.json',
            use_temp_file=True,
        )
        op.execute({})
        assert upload_calls == [
            ('exports/receipt.schema.json', 0),
            ('exports/receipt.csv', 0),
        ]
        assert op.last_uploaded_objects == {
            'exports/receipt.schema.json': 81,
            'exports/receipt.csv': 82,
        }

    def test_copy_unsharded_create_only_races_with_precondition_failed(
        self,
    ) -> None:
        store: dict[tuple[str, str], bytes] = {
            ('my-bucket', 'exports/race.csv'): b'foreign-data'
        }
        generations: dict[str, int] = {'exports/race.csv': 99}
        blob_deletes: list[tuple[str, int | None]] = []
        open_calls: list[tuple[str, int | None]] = []

        def _make_blob(b: str, o: str) -> Any:
            blob_ns = SimpleNamespace(generation=generations.get(o))

            def _open(
                mode: str = 'rb', *, if_generation_match: int | None = None
            ) -> io.IOBase:
                _ = mode
                open_calls.append((o, if_generation_match))
                if if_generation_match == 0 and (b, o) in store:
                    raise PreconditionFailed('already exists')
                return io.BytesIO()

            def _delete(*, if_generation_match: int | None = None) -> None:
                blob_deletes.append((o, if_generation_match))

            blob_ns.open = _open
            blob_ns.delete = _delete
            return blob_ns

        race_hook = SimpleNamespace(
            exists=lambda **kw: pytest.fail(
                'gcs_object_exists must not run when create_only=True'
            ),
            list=lambda bucket_name, prefix='': sorted(
                o for (b, o) in store if b == bucket_name and o.startswith(prefix)
            ),
            get_conn=lambda: SimpleNamespace(
                bucket=lambda b: SimpleNamespace(
                    blob=lambda o: _make_blob(b, o),
                    get_blob=lambda o: _make_blob(b, o) if (b, o) in store else None,
                )
            ),
        )

        class _Copy:
            def __init__(self, chunks: list[bytes]) -> None:
                self._chunks = list(chunks)

            def read(self) -> bytes:
                return self._chunks.pop(0) if self._chunks else b''

        dest = (cast('Any', race_hook), 'my-bucket', 'exports/race.csv', 'csv', False)
        with pytest.raises(PreconditionFailed):
            _copy_unsharded(
                cast('Any', _Copy([b'id\n', b'1\n'])),
                dest,
                has_hdr=True,
                create_only=True,
            )

        assert open_calls == [('exports/race.csv', 0)]
        assert blob_deletes == []
        assert store[('my-bucket', 'exports/race.csv')] == b'foreign-data'

    def test_last_uploaded_objects_on_schema_precondition_and_midfail(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        pg_conn = FakePGConn(
            query_handler=lambda sql_text, _: (
                {'description': [('id', 23, None, None, None, None, None)], 'rows': []}
                if 'LIMIT 0' in sql_text
                else {'rows': [(23, 'int4', None, 'b')]}
                if 'FROM pg_type' in sql_text
                else {'rows': []}
            )
        )
        pg_hook = FakePostgresHook('postgres_conn', pg_conn)
        sch_store: dict[tuple[str, str], bytes] = {
            ('my-bucket', 'exports/taken.schema.json'): b'foreign'
        }
        sch_gens: dict[str, int] = {'exports/taken.schema.json': 99}
        sch_deletes: list[tuple[str, int | None]] = []

        def _make_sch_blob(b: str, o: str) -> Any:
            blob_ns = SimpleNamespace(generation=sch_gens.get(o))

            def _upload_from_file(
                file_obj: Any,
                *,
                content_type: str = '',
                if_generation_match: int | None = None,
            ) -> None:
                _ = content_type
                if if_generation_match == 0 and (b, o) in sch_store:
                    raise PreconditionFailed('schema exists')
                sch_store[(b, o)] = file_obj.read()
                sch_gens[o] = 41
                blob_ns.generation = 41

            def _delete(*, if_generation_match: int | None = None) -> None:
                sch_deletes.append((o, if_generation_match))
                sch_store.pop((b, o), None)

            blob_ns.upload_from_file = _upload_from_file
            blob_ns.delete = _delete
            return blob_ns

        sch_hook = SimpleNamespace(
            list=lambda bucket_name, prefix='': sorted(
                o for (b, o) in sch_store if b == bucket_name and o.startswith(prefix)
            ),
            get_conn=lambda: SimpleNamespace(
                bucket=lambda b: SimpleNamespace(
                    blob=lambda o: _make_sch_blob(b, o),
                    get_blob=lambda o: (
                        _make_sch_blob(b, o) if (b, o) in sch_store else None
                    ),
                )
            ),
        )
        monkeypatch.setattr(
            'airsql.transfers._pg_copy.PostgresHook', lambda *a, **kw: pg_hook
        )
        monkeypatch.setattr(
            'airsql.transfers._pg_copy.GCSHook', lambda *a, **kw: sch_hook
        )

        op_precond = PostgresToGCSOperator(
            task_id='precond_schema',
            postgres_conn_id='postgres_conn',
            source_table='public.src',
            bucket_name='my-bucket',
            object_name='exports/out.csv',
            schema_filename='exports/taken.schema.json',
            create_only=True,
        )
        with pytest.raises(PreconditionFailed):
            op_precond.execute({})
        assert op_precond.last_uploaded_objects == {}
        assert sch_deletes == []

        cast('Any', pg_hook).get_conn = _ExplodingConn
        op_midfail = PostgresToGCSOperator(
            task_id='midfail_schema',
            postgres_conn_id='postgres_conn',
            source_table='public.src',
            bucket_name='my-bucket',
            object_name='exports/out.csv',
            schema_filename='exports/fresh.schema.json',
            create_only=True,
        )
        with pytest.raises(RuntimeError, match='stream boom'):
            op_midfail.execute({})
        assert op_midfail.last_uploaded_objects == {'exports/fresh.schema.json': 41}
        assert sch_deletes == [('exports/fresh.schema.json', 41)]

    def test_open_gcs_temp_file_path_uploads_and_delete_requires_blob_delete(
        self, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
    ) -> None:
        anon_client = GCSClient.create_anonymous_client()
        real_blob = anon_client.bucket('my-bucket').blob('exports/bw.csv')
        upload_calls: list[tuple[bytes, str, int | None]] = []

        def _fake_upload_from_file(
            file_obj: Any,
            *,
            content_type: str = '',
            if_generation_match: int | None = None,
        ) -> None:
            upload_calls.append((file_obj.read(), content_type, if_generation_match))
            real_blob._properties['generation'] = '777'

        monkeypatch.setattr(real_blob, 'upload_from_file', _fake_upload_from_file)

        real_bucket = SimpleNamespace(
            blob=lambda o: real_blob,
            get_blob=lambda o: pytest.fail('get_blob must not be called'),
        )
        bw_hook = SimpleNamespace(
            get_conn=lambda: SimpleNamespace(bucket=lambda b: real_bucket),
            upload=lambda **kw: pytest.fail('hook.upload must not be called'),
        )

        receipt: dict[str, object] = {}
        with _open_gcs(
            cast('Any', bw_hook),
            'my-bucket',
            'exports/bw.csv',
            'wb',
            'text/csv',
            vt=True,
            create_only=True,
            receipt=receipt,
        ) as w:
            assert not isinstance(w, BlobWriter)
            w.write(b'id\n1\n')

        assert upload_calls == [(b'id\n1\n', 'text/csv', 0)]
        assert receipt == {'exports/bw.csv': 777}

        hook_deletes: list[tuple[str, str]] = []
        blob_deletes: list[tuple[str, int | None]] = []
        no_blob_del_hook = SimpleNamespace(
            get_conn=lambda: SimpleNamespace(
                bucket=lambda b: SimpleNamespace(
                    blob=lambda o: SimpleNamespace(generation=777)
                )
            ),
            delete=lambda bucket_name, object_name: hook_deletes.append((
                bucket_name,
                object_name,
            )),
        )
        with_blob_del_hook = SimpleNamespace(
            get_conn=lambda: SimpleNamespace(
                bucket=lambda b: SimpleNamespace(
                    blob=lambda o: SimpleNamespace(
                        delete=lambda *, if_generation_match=None: blob_deletes.append((
                            o,
                            if_generation_match,
                        ))
                    )
                )
            ),
            delete=lambda bucket_name, object_name: hook_deletes.append((
                bucket_name,
                object_name,
            )),
        )

        caplog.set_level('WARNING')
        cmn.cleanup_gcs_owned(
            cast('Any', no_blob_del_hook),
            'my-bucket',
            {'exports/no_del.csv': 777},
        )
        cmn.cleanup_gcs_owned(
            cast('Any', with_blob_del_hook),
            'my-bucket',
            {'exports/no_gen.csv': None},
        )
        assert hook_deletes == []
        assert blob_deletes == []
        assert 'generation-matched delete unavailable' in caplog.text
        assert 'missing generation precondition' in caplog.text

    def test_open_gcs_streams_without_local_temp_file_and_records_generation(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """A receipt must not disable direct BlobWriter streaming.

        0.19.0 fell back to a temp file on pod disk whenever the caller asked for
        a receipt, so a 1.2 GB export filled ephemeral storage and the pod was
        evicted. Streaming must stay direct and the receipt must still carry a
        real generation, recovered after the writer closes.
        """
        anon_client = GCSClient.create_anonymous_client()
        real_blob = anon_client.bucket('my-bucket').blob('exports/email_event.csv')
        real_blob._properties.pop('generation', None)
        reloads: list[str] = []

        def _fake_reload(*args: Any, **kwargs: Any) -> None:
            reloads.append('reload')
            real_blob._properties['generation'] = '888'

        monkeypatch.setattr(real_blob, 'reload', _fake_reload)
        monkeypatch.setattr(
            BlobWriter, '_upload_chunks_from_buffer', lambda self, n: None
        )
        monkeypatch.setattr(
            _pg_copy,
            'tempfile',
            SimpleNamespace(
                NamedTemporaryFile=lambda **kw: pytest.fail(
                    'streaming upload must not touch local disk'
                )
            ),
        )

        real_bucket = SimpleNamespace(blob=lambda o: real_blob)
        bw_hook = SimpleNamespace(
            get_conn=lambda: SimpleNamespace(bucket=lambda b: real_bucket),
            upload=lambda **kw: pytest.fail('hook.upload must not be called'),
        )

        receipt: dict[str, object] = {}
        with _open_gcs(
            cast('Any', bw_hook),
            'my-bucket',
            'exports/email_event.csv',
            'wb',
            'text/csv',
            vt=False,
            create_only=True,
            receipt=receipt,
        ) as w:
            assert isinstance(w, BlobWriter)
            assert cast('Any', w)._upload_kwargs['if_generation_match'] == 0
            w.write(b'id,payload\n1,large\n')

        assert reloads == ['reload']
        assert receipt == {'exports/email_event.csv': 888}
