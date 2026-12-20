"""PostgreSQL 16 integration tests for deferrable composite transfers (#57)."""

from __future__ import annotations

import io
import json
from typing import TYPE_CHECKING, Any, cast

import psycopg
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from google.cloud import bigquery as bq
from sqlalchemy import text

from airsql.transfers import _common as cmn
from airsql.transfers import _pg_copy
from tests.test_composite_transfer_deferrable import (
    TRANSFER_KEY,
    CompositeBQClient,
    CrashStore,
    GenGCSHook,
    GenGCSStore,
    SimulatedCrash,
    _bq_to_pg_op,
    _context,
    _decode_checkpoint,
    _defer_and_drain,
    _drain,
    _patch_bq,
    _patch_sensor,
    _pg_to_bq_op,
    _seed_bq_source,
    _start_defer,
)
from tests.test_job_recovery import RichStore

if TYPE_CHECKING:
    from collections.abc import Callable

    from sqlalchemy import Engine

pytestmark = pytest.mark.integration


class GenFakeGCSStore(GenGCSStore):
    """Local generation-aware in-memory GCS object store for integration tests."""


class GenFakeGCSHook(GenGCSHook):
    """Local generation-aware GCSHook backed by GenFakeGCSStore."""


def _patch_gcs(monkeypatch: pytest.MonkeyPatch, hook: GenFakeGCSHook) -> None:
    monkeypatch.setattr(cmn, 'GCSHook', lambda *args, **kwargs: hook)
    monkeypatch.setattr(_pg_copy, 'GCSHook', lambda *args, **kwargs: hook)


def _parquet_bytes() -> bytes:
    table = pa.table({
        'id': pa.array([1, 2], type=pa.int64()),
        'name': pa.array(['alpha', 'beta'], type=pa.string()),
    })
    buf = io.BytesIO()
    pq.write_table(table, buf)
    return buf.getvalue()


def _pg_execute(engine: Engine, *statements: str) -> None:
    with engine.begin() as conn:
        for statement in statements:
            conn.execute(text(statement))


def _pg_rows(engine: Engine, sql: str) -> list[tuple[Any, ...]]:
    with engine.connect() as conn:
        return [tuple(row) for row in conn.execute(text(sql)).fetchall()]


def _setup_gcs(
    monkeypatch: pytest.MonkeyPatch,
) -> tuple[GenFakeGCSStore, GenFakeGCSHook]:
    store = GenFakeGCSStore()
    hook = GenFakeGCSHook(store)
    _patch_gcs(monkeypatch, hook)
    return store, hook


@pytest.mark.parametrize(
    ('export_format', 'payload', 'columns'),
    [
        (
            'csv',
            b'id,name\n1,alpha\n2,beta\n',
            'id INTEGER PRIMARY KEY, name TEXT NOT NULL',
        ),
        ('parquet', None, 'id INTEGER PRIMARY KEY, name TEXT NOT NULL'),
    ],
)
def test_bq_to_pg_deferrable_e2e_into_pg16(
    export_format: str,
    payload: bytes | None,
    columns: str,
    pg_engine: Engine,
    pg_reset: Callable[[], None],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    pg_reset()
    _pg_execute(pg_engine, f'CREATE TABLE public.dst ({columns})')
    gcs_store, _hook = _setup_gcs(monkeypatch)
    client = CompositeBQClient(gcs_store)
    client.export_payload = payload if payload is not None else _parquet_bytes()
    _patch_bq(monkeypatch, client)
    _patch_sensor(monkeypatch)
    _seed_bq_source(client)
    foreign_obj = 'temp/bq_to_postgres/foreign_attempt/data.parquet'
    gcs_store.put('staging-bkt', foreign_obj, b'foreign')
    foreign_gen = gcs_store.generation_of('staging-bkt', foreign_obj)
    store = RichStore()
    op = _bq_to_pg_op(
        postgres_conn_id='postgres_default',
        gcp_conn_id='google_cloud_default',
        destination_table='public.dst',
        export_format=export_format,
    )
    _, deferred_kwargs, _payload = _defer_and_drain(op, _context(store), client)
    staged = gcs_store.list_objects(
        'staging-bkt', prefix='temp/bq_to_postgres/composite_dag'
    )
    assert len(staged) == 1
    assert gcs_store.delete_attempts == []
    assert gcs_store.exists('staging-bkt', staged[0])
    assert gcs_store.get('staging-bkt', staged[0]) == client.export_payload
    staged_gen = gcs_store.generation_of('staging-bkt', staged[0])
    fresh = _bq_to_pg_op(
        postgres_conn_id='postgres_default',
        gcp_conn_id='google_cloud_default',
        destination_table='public.dst',
        export_format=export_format,
    )
    assert (
        fresh.execute_complete(_context(store), event=_payload, **deferred_kwargs)
        == 'public.dst'
    )
    assert _pg_rows(pg_engine, 'SELECT id, name FROM public.dst ORDER BY id') == [
        (1, 'alpha'),
        (2, 'beta'),
    ]
    assert not gcs_store.exists('staging-bkt', staged[0])
    assert ('staging-bkt', staged[0], staged_gen) in gcs_store.delete_attempts
    assert gcs_store.exists('staging-bkt', foreign_obj)
    assert gcs_store.generation_of('staging-bkt', foreign_obj) == foreign_gen
    assert _decode_checkpoint(store, TRANSFER_KEY)['phase'] == 'completed'


def test_bq_to_pg_reader_safe_deferrable_pg16_no_ddl(
    pg_engine: Engine,
    pg_reset: Callable[[], None],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    pg_reset()
    _pg_execute(
        pg_engine,
        """
        CREATE TABLE public.target (
            id INTEGER PRIMARY KEY,
            name TEXT NOT NULL
        )
        """,
        "INSERT INTO public.target (id, name) VALUES (9, 'old'), (10, 'stale')",
    )
    oid_before = _pg_rows(pg_engine, "SELECT 'public.target'::regclass::oid")[0][0]
    tables_before = _pg_rows(
        pg_engine,
        """
        SELECT count(*) FROM information_schema.tables
        WHERE table_schema = 'public' AND table_type = 'BASE TABLE'
        """,
    )[0][0]
    gcs_store, _hook = _setup_gcs(monkeypatch)
    client = CompositeBQClient(gcs_store)
    client.export_payload = b'id,name\n1,new-a\n2,new-b\n'
    _patch_bq(monkeypatch, client)
    _patch_sensor(monkeypatch)
    _seed_bq_source(client)
    foreign_obj = 'temp/bq_to_postgres/foreign_attempt_77/data.csv'
    gcs_store.put('staging-bkt', foreign_obj, b'keep')
    foreign_gen = gcs_store.generation_of('staging-bkt', foreign_obj)
    store = RichStore()
    op = _bq_to_pg_op(
        postgres_conn_id='postgres_default',
        gcp_conn_id='google_cloud_default',
        destination_table='public.target',
        export_format='csv',
        replace=True,
        replace_mode='reader_safe',
        replace_writer_lock='fail_fast',
        allow_empty_snapshot=False,
    )
    _, deferred_kwargs, payload = _defer_and_drain(op, _context(store), client)
    staged = gcs_store.list_objects(
        'staging-bkt', prefix='temp/bq_to_postgres/composite_dag'
    )
    assert len(staged) == 1
    assert gcs_store.delete_attempts == []
    assert gcs_store.exists('staging-bkt', staged[0])
    fresh = _bq_to_pg_op(
        postgres_conn_id='postgres_default',
        gcp_conn_id='google_cloud_default',
        destination_table='public.target',
        export_format='csv',
        replace=True,
        replace_mode='reader_safe',
        replace_writer_lock='fail_fast',
        allow_empty_snapshot=False,
    )
    assert (
        fresh.execute_complete(_context(store), event=payload, **deferred_kwargs)
        == 'public.target'
    )
    assert _pg_rows(pg_engine, 'SELECT id, name FROM public.target ORDER BY id') == [
        (1, 'new-a'),
        (2, 'new-b'),
    ]
    oid_after = _pg_rows(pg_engine, "SELECT 'public.target'::regclass::oid")[0][0]
    tables_after = _pg_rows(
        pg_engine,
        """
        SELECT count(*) FROM information_schema.tables
        WHERE table_schema = 'public' AND table_type = 'BASE TABLE'
        """,
    )[0][0]
    assert oid_after == oid_before
    assert tables_after == tables_before
    assert not gcs_store.exists('staging-bkt', staged[0])
    assert gcs_store.exists('staging-bkt', foreign_obj)
    assert gcs_store.generation_of('staging-bkt', foreign_obj) == foreign_gen
    assert _decode_checkpoint(store, TRANSFER_KEY)['phase'] == 'completed'


def test_bq_to_pg_pg16_commit_interruption_retry_no_duplicates(
    pg_engine: Engine,
    pg_reset: Callable[[], None],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    pg_reset()
    _pg_execute(
        pg_engine,
        'CREATE TABLE public.dst (id INTEGER PRIMARY KEY, name TEXT NOT NULL)',
    )
    gcs_store, _hook = _setup_gcs(monkeypatch)
    client = CompositeBQClient(gcs_store)
    client.export_payload = b'id,name\n1,alpha\n2,beta\n'
    _patch_bq(monkeypatch, client)
    _patch_sensor(monkeypatch)
    _seed_bq_source(client)
    foreign_obj = 'temp/bq_to_postgres/foreign_attempt/data.csv'
    gcs_store.put('staging-bkt', foreign_obj, b'keep')
    foreign_gen = gcs_store.generation_of('staging-bkt', foreign_obj)
    store = RichStore()
    op = _bq_to_pg_op(
        postgres_conn_id='postgres_default',
        gcp_conn_id='google_cloud_default',
        destination_table='public.dst',
        export_format='csv',
        replace=False,
    )
    _, deferred_kwargs, payload = _defer_and_drain(op, _context(store), client)
    staged = gcs_store.list_objects(
        'staging-bkt', prefix='temp/bq_to_postgres/composite_dag'
    )
    assert len(staged) == 1
    real_cleanup = cmn.cleanup_gcs_owned
    calls = 0

    def _fail_cleanup_once(*args: Any, **kwargs: Any) -> None:
        nonlocal calls
        calls += 1
        if calls == 1:
            raise RuntimeError('cleanup interrupted')
        real_cleanup(*args, **kwargs)

    monkeypatch.setattr(cmn, 'cleanup_gcs_owned', _fail_cleanup_once)
    fresh = _bq_to_pg_op(
        postgres_conn_id='postgres_default',
        gcp_conn_id='google_cloud_default',
        destination_table='public.dst',
        export_format='csv',
        replace=False,
    )
    with pytest.raises(RuntimeError, match='cleanup interrupted'):
        fresh.execute_complete(_context(store), event=payload, **deferred_kwargs)
    assert _pg_rows(pg_engine, 'SELECT id, name FROM public.dst ORDER BY id') == [
        (1, 'alpha'),
        (2, 'beta'),
    ]
    assert _decode_checkpoint(store, TRANSFER_KEY)['metadata']['stage'] == (
        'pg_load_committed'
    )
    assert gcs_store.exists('staging-bkt', staged[0])
    monkeypatch.setattr(cmn, 'cleanup_gcs_owned', real_cleanup)
    retry = _bq_to_pg_op(
        postgres_conn_id='postgres_default',
        gcp_conn_id='google_cloud_default',
        destination_table='public.dst',
        export_format='csv',
        replace=False,
    )
    assert retry.execute(_context(store, try_number=2)) == 'public.dst'
    assert _pg_rows(pg_engine, 'SELECT id, name FROM public.dst ORDER BY id') == [
        (1, 'alpha'),
        (2, 'beta'),
    ]
    assert not gcs_store.exists('staging-bkt', staged[0])
    assert gcs_store.exists('staging-bkt', foreign_obj)
    assert gcs_store.generation_of('staging-bkt', foreign_obj) == foreign_gen
    assert _decode_checkpoint(store, TRANSFER_KEY)['phase'] == 'completed'


def test_bq_to_pg_pg16_load_failure_rolls_back_and_cleans_staging(
    pg_engine: Engine,
    pg_reset: Callable[[], None],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    pg_reset()
    _pg_execute(
        pg_engine,
        'CREATE TABLE public.strict (id INTEGER PRIMARY KEY, name TEXT NOT NULL)',
    )
    gcs_store, _hook = _setup_gcs(monkeypatch)
    client = CompositeBQClient(gcs_store)
    client.export_payload = b'id,name\n1,ok\nnot_an_int,bad\n'
    _patch_bq(monkeypatch, client)
    _patch_sensor(monkeypatch)
    _seed_bq_source(client)
    foreign_obj = 'temp/bq_to_postgres/foreign_attempt/data.csv'
    gcs_store.put('staging-bkt', foreign_obj, b'keep')
    foreign_gen = gcs_store.generation_of('staging-bkt', foreign_obj)
    store = RichStore()
    op = _bq_to_pg_op(
        postgres_conn_id='postgres_default',
        gcp_conn_id='google_cloud_default',
        destination_table='public.strict',
        export_format='csv',
    )
    _, deferred_kwargs, payload = _defer_and_drain(op, _context(store), client)
    staged = gcs_store.list_objects(
        'staging-bkt', prefix='temp/bq_to_postgres/composite_dag'
    )
    assert len(staged) == 1
    fresh = _bq_to_pg_op(
        postgres_conn_id='postgres_default',
        gcp_conn_id='google_cloud_default',
        destination_table='public.strict',
        export_format='csv',
    )
    with pytest.raises((psycopg.Error, RuntimeError, ValueError)):
        fresh.execute_complete(_context(store), event=payload, **deferred_kwargs)
    assert _pg_rows(pg_engine, 'SELECT count(*) FROM public.strict') == [(0,)]
    assert not gcs_store.exists('staging-bkt', staged[0])
    assert all(gen is not None for _, _, gen in gcs_store.delete_attempts)
    assert gcs_store.exists('staging-bkt', foreign_obj)
    assert gcs_store.generation_of('staging-bkt', foreign_obj) == foreign_gen
    assert _decode_checkpoint(store, TRANSFER_KEY)['phase'] == 'failed'


def test_pg_to_bq_deferrable_e2e_from_pg16(
    pg_engine: Engine,
    pg_reset: Callable[[], None],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    pg_reset()
    _pg_execute(
        pg_engine,
        """
        CREATE TABLE public.events (
            id INTEGER PRIMARY KEY,
            name TEXT NOT NULL,
            amount DOUBLE PRECISION
        )
        """,
        """
        INSERT INTO public.events (id, name, amount) VALUES
            (1, 'alpha', 1.5),
            (2, 'beta', 2.5)
        """,
    )
    gcs_store, _hook = _setup_gcs(monkeypatch)
    client = CompositeBQClient(gcs_store)
    _patch_bq(monkeypatch, client)
    _patch_sensor(monkeypatch)
    foreign_obj = 'temp/postgres_to_bq/foreign_attempt/data.csv'
    gcs_store.put('staging-bkt', foreign_obj, b'foreign')
    foreign_gen = gcs_store.generation_of('staging-bkt', foreign_obj)
    store = RichStore()
    op = _pg_to_bq_op(
        postgres_conn_id='postgres_default',
        gcp_conn_id='google_cloud_default',
        source_project_dataset_table='public.events',
        destination_project_dataset_table='test-project.analytics.events',
        export_format='csv',
    )
    exc, trigger_kwargs, deferred_kwargs, rebuilt = _start_defer(
        op, _context(store), client
    )
    assert exc.method_name == 'execute_complete'
    data_objs, schema_objs = _assert_pg_export_staged(gcs_store, client)
    old_data_gen = gcs_store.generation_of('staging-bkt', data_objs[0])
    payload = _drain(rebuilt)
    assert payload['status'] == 'success'
    assert trigger_kwargs['job_id'] in client.jobs
    assert _pg_rows(pg_engine, 'SELECT count(*) FROM public.events') == [(2,)]
    gcs_store.set_generation('staging-bkt', data_objs[0], 99, data=b'concurrent-gen-99')
    fresh = _pg_to_bq_op(
        postgres_conn_id='postgres_default',
        gcp_conn_id='google_cloud_default',
        source_project_dataset_table='public.events',
        destination_project_dataset_table='test-project.analytics.events',
        export_format='csv',
    )
    assert (
        fresh.execute_complete(_context(store), event=payload, **deferred_kwargs)
        == 'test-project.analytics.events'
    )
    assert len(client.uri_loads) == 1
    assert not gcs_store.exists('staging-bkt', schema_objs[0])
    assert gcs_store.exists('staging-bkt', data_objs[0])
    assert gcs_store.generation_of('staging-bkt', data_objs[0]) == 99
    assert (
        'staging-bkt',
        data_objs[0],
        old_data_gen,
    ) in gcs_store.delete_attempts
    assert ('staging-bkt', data_objs[0], 99) not in gcs_store.delete_attempts
    assert gcs_store.exists('staging-bkt', foreign_obj)
    assert gcs_store.generation_of('staging-bkt', foreign_obj) == foreign_gen
    assert _decode_checkpoint(store, TRANSFER_KEY)['phase'] == 'completed'


def test_pg_to_bq_resume_after_pg_staged_without_pg_requery(
    pg_engine: Engine,
    pg_reset: Callable[[], None],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    pg_reset()
    _pg_execute(
        pg_engine,
        'CREATE TABLE public.events (id INTEGER PRIMARY KEY, name TEXT NOT NULL)',
        "INSERT INTO public.events VALUES (1, 'alpha'), (2, 'beta')",
    )
    gcs_store, _hook = _setup_gcs(monkeypatch)
    client = CompositeBQClient(gcs_store)
    client.crash_load_once = True
    _patch_bq(monkeypatch, client)
    _patch_sensor(monkeypatch)
    store = RichStore()
    op = _pg_to_bq_op(
        postgres_conn_id='postgres_default',
        gcp_conn_id='google_cloud_default',
        source_project_dataset_table='public.events',
        destination_project_dataset_table='test-project.analytics.events',
        export_format='csv',
    )
    with pytest.raises(SimulatedCrash):
        op.execute(_context(store))
    assert _decode_checkpoint(store, TRANSFER_KEY)['metadata']['stage'] == ('pg_staged')
    staged = gcs_store.list_objects(
        'staging-bkt', prefix='temp/postgres_to_bq/composite_dag'
    )
    assert len(staged) == 2
    assert client.uri_loads == []
    _pg_execute(pg_engine, 'DROP TABLE public.events')
    retry = _pg_to_bq_op(
        postgres_conn_id='postgres_default',
        gcp_conn_id='google_cloud_default',
        source_project_dataset_table='public.events',
        destination_project_dataset_table='test-project.analytics.events',
        export_format='csv',
    )
    _, trigger_kwargs, deferred_kwargs, rebuilt = _start_defer(
        retry, _context(store, try_number=2), client
    )
    assert len(client.uri_loads) == 1
    assert gcs_store.delete_attempts == []
    assert deferred_kwargs['deferred_state']['source_uris'] == [
        f'gs://staging-bkt/{obj}' for obj in staged if not obj.endswith('.schema.json')
    ]
    payload = _drain(rebuilt)
    fresh = _pg_to_bq_op(
        postgres_conn_id='postgres_default',
        gcp_conn_id='google_cloud_default',
        source_project_dataset_table='public.events',
        destination_project_dataset_table='test-project.analytics.events',
        export_format='csv',
    )
    assert (
        fresh.execute_complete(_context(store), event=payload, **deferred_kwargs)
        == 'test-project.analytics.events'
    )
    assert len(client.uri_loads) == 1
    assert trigger_kwargs['job_id'] in client.jobs
    assert (
        gcs_store.list_objects(
            'staging-bkt', prefix='temp/postgres_to_bq/composite_dag'
        )
        == []
    )
    assert _pg_rows(
        pg_engine,
        "SELECT count(*) FROM information_schema.tables WHERE table_name = 'events'",
    ) == [(0,)]
    assert _decode_checkpoint(store, TRANSFER_KEY)['phase'] == 'completed'


def test_pg_to_bq_interruption_after_append_success_no_requery_or_double_append(
    pg_engine: Engine,
    pg_reset: Callable[[], None],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    pg_reset()
    _pg_execute(
        pg_engine,
        'CREATE TABLE public.events (id INTEGER PRIMARY KEY, name TEXT NOT NULL)',
        "INSERT INTO public.events VALUES (1, 'alpha'), (2, 'beta')",
    )
    gcs_store, _hook = _setup_gcs(monkeypatch)
    client = CompositeBQClient(gcs_store)
    _seed_bq_source(
        client,
        table_id='test-project.analytics.events',
        schema=[bq.SchemaField('id', 'INTEGER')],
    )
    client.table_rows['test-project.analytics.events'] = [{'id': 0}]
    client.default_output_rows = 2
    _patch_bq(monkeypatch, client)
    _patch_sensor(monkeypatch)
    store = CrashStore(
        lambda key, value: (
            key == TRANSFER_KEY
            and isinstance(value, dict)
            and cast('dict[str, Any]', value.get('metadata', {})).get('stage')
            == 'bq_load_committed'
        ),
        error=RuntimeError,
    )
    op = _pg_to_bq_op(
        postgres_conn_id='postgres_default',
        gcp_conn_id='google_cloud_default',
        source_project_dataset_table='public.events',
        destination_project_dataset_table='test-project.analytics.events',
        export_format='csv',
        write_disposition='WRITE_APPEND',
    )
    _, _trigger_kwargs, deferred_kwargs, rebuilt = _start_defer(
        op, _context(store), client
    )
    payload = _drain(rebuilt)
    assert len(client.table_rows['test-project.analytics.events']) == 3
    assert len(client.uri_loads) == 1
    staged = gcs_store.list_objects(
        'staging-bkt', prefix='temp/postgres_to_bq/composite_dag'
    )
    assert len(staged) == 2
    fresh = _pg_to_bq_op(
        postgres_conn_id='postgres_default',
        gcp_conn_id='google_cloud_default',
        source_project_dataset_table='public.events',
        destination_project_dataset_table='test-project.analytics.events',
        export_format='csv',
        write_disposition='WRITE_APPEND',
    )
    with pytest.raises(RuntimeError, match='simulated store failure'):
        fresh.execute_complete(_context(store), event=payload, **deferred_kwargs)
    assert len(client.table_rows['test-project.analytics.events']) == 3
    assert _decode_checkpoint(store, TRANSFER_KEY)['metadata']['stage'] != 'failed'
    assert (
        gcs_store.list_objects(
            'staging-bkt', prefix='temp/postgres_to_bq/composite_dag'
        )
        == staged
    )
    _pg_execute(pg_engine, 'DROP TABLE public.events')
    retry = _pg_to_bq_op(
        postgres_conn_id='postgres_default',
        gcp_conn_id='google_cloud_default',
        source_project_dataset_table='public.events',
        destination_project_dataset_table='test-project.analytics.events',
        export_format='csv',
        write_disposition='WRITE_APPEND',
    )
    assert (
        retry.execute(_context(store, try_number=2)) == 'test-project.analytics.events'
    )
    assert len(client.uri_loads) == 1
    assert len(client.table_rows['test-project.analytics.events']) == 3
    assert (
        gcs_store.list_objects(
            'staging-bkt', prefix='temp/postgres_to_bq/composite_dag'
        )
        == []
    )
    assert _pg_rows(
        pg_engine,
        "SELECT count(*) FROM information_schema.tables WHERE table_name = 'events'",
    ) == [(0,)]
    assert _decode_checkpoint(store, TRANSFER_KEY)['phase'] == 'completed'


def _assert_pg_export_staged(
    gcs_store: GenFakeGCSStore,
    client: CompositeBQClient,
) -> tuple[list[str], list[str]]:
    staged = gcs_store.list_objects(
        'staging-bkt', prefix='temp/postgres_to_bq/composite_dag'
    )
    data_objs = [o for o in staged if not o.endswith('.schema.json')]
    schema_objs = [o for o in staged if o.endswith('.schema.json')]
    assert len(data_objs) == 1
    assert len(schema_objs) == 1
    assert gcs_store.delete_attempts == []
    data_bytes = gcs_store.get('staging-bkt', data_objs[0])
    assert b'alpha' in data_bytes
    assert b'beta' in data_bytes
    schema = json.loads(gcs_store.get('staging-bkt', schema_objs[0]))
    assert [field['name'] for field in schema] == ['id', 'name', 'amount']
    assert {field['name']: field['type'] for field in schema} == {
        'id': 'INTEGER',
        'name': 'STRING',
        'amount': 'FLOAT64',
    }
    assert len(client.uri_loads) == 1
    load = client.uri_loads[0]
    assert load['destination'] == 'test-project.analytics.events'
    assert load['uris'] == [f'gs://staging-bkt/{data_objs[0]}']
    cfg = load['job_config']
    assert cfg.source_format == 'CSV'
    assert cfg.skip_leading_rows == 1
    assert [f.name for f in cfg.schema] == ['id', 'name', 'amount']
    assert [f.field_type for f in cfg.schema] == [
        'INTEGER',
        'STRING',
        'FLOAT64',
    ]
    return data_objs, schema_objs
