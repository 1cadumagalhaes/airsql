"""PostgreSQL 16 release qualification integration suite (issue #74 / 1.0.0rc1)."""

from __future__ import annotations

import copy
import csv
import datetime
import io
import json
import signal
import subprocess
import sys
import tempfile
import time
import types
from decimal import Decimal
from pathlib import Path
from typing import TYPE_CHECKING, Any, cast

import pytest
from google.api_core.exceptions import NotFound
from google.cloud import bigquery as bq
from sqlalchemy import text

from airsql import Table, modes, sql
from airsql.backends.postgres import PostgresBackend
from airsql.operators import SQLAppendOperator, SQLMergeOperator
from airsql.planner.capabilities import ConnectorCapabilities, EngineKind
from airsql.planner.cross_engine_exec import execute_cross_engine_materialization
from airsql.planner.policies import BoundedLocalPolicy, MovementMode, PlannerPolicy
from airsql.staging import (
    StagedCheckFailedError,
    StagedCheckTimeoutError,
    StagedValidationConfig,
    execute_staged_replace,
    pre_publish_check,
)
from airsql.transfers import _common as cmn
from airsql.transfers import _pg_copy
from airsql.transfers.gcs_postgres import GCSToPostgresOperator
from airsql.transfers.postgres_gcs import PostgresToGCSOperator
from tests.test_composite_transfer_deferrable import (
    TRANSFER_KEY,
    CompositeBQClient,
    GenGCSHook,
    GenGCSStore,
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
    import builtins
    from collections.abc import Callable, Mapping

    from airflow.sdk.definitions.context import Context
    from sqlalchemy import Engine

    from airsql.analysis.types import TableColumnsInput, TableIdentifier
    from tests.integration.conftest import FakeGCSHook, FakeGCSStore, RealPostgresHook

pytestmark = pytest.mark.integration

_BQ_VALID_SCHEMA_TYPES = frozenset({
    'STRING',
    'BYTES',
    'INTEGER',
    'INT64',
    'FLOAT',
    'FLOAT64',
    'NUMERIC',
    'BIGNUMERIC',
    'BOOLEAN',
    'BOOL',
    'TIMESTAMP',
    'DATE',
    'TIME',
    'DATETIME',
    'GEOGRAPHY',
    'JSON',
    'RECORD',
    'STRUCT',
})

_READER_ROLE = 'airsql_rq_reader'

_UNICODE_ROWS: list[tuple[int, str]] = [
    (1, 'São Paulo — café ☕'),
    (2, '東京🚀データ'),
    (3, 'Ñoño naïve résumé'),
    (4, '👩\u200d👩\u200d👧\u200d👦🎉'),
    (5, 'O\'Reilly, "quoted"\nline2'),
    (6, 'NULL'),
]

_CRM_CONN = 'pg_rq_crm'
_ORDERS_CONN = 'pg_rq_orders'
_MART_CONN = 'pg_rq_mart'

_RQ_SOURCES: dict[str, Table] = {
    'customers': Table(
        conn_id=_CRM_CONN, table_name='rq_crm.customers', db_type='postgres'
    ),
    'orders': Table(
        conn_id=_ORDERS_CONN, table_name='rq_orders.orders', db_type='postgres'
    ),
}

_RQ_DEST = Table(
    conn_id=_MART_CONN, table_name='rq_mart.customer_totals', db_type='postgres'
)

_RQ_POLICY = PlannerPolicy(
    movement=MovementMode.ALLOW,
    allow_federation=False,
    allow_staging=False,
    bounded_local=BoundedLocalPolicy(enabled=True, max_rows=10_000),
)

_RQ_SCHEMAS: dict[str | TableIdentifier, TableColumnsInput | Mapping[str, Any]] = {
    'customers': {'customer_id': 'integer', 'customer_name': 'text'},
    'orders': {'order_id': 'integer', 'customer_id': 'integer', 'amount': 'numeric'},
}

_RQ_CAPS: dict[str, ConnectorCapabilities] = {
    _CRM_CONN: ConnectorCapabilities(conn_id=_CRM_CONN, engine=EngineKind.POSTGRES),
    _ORDERS_CONN: ConnectorCapabilities(
        conn_id=_ORDERS_CONN, engine=EngineKind.POSTGRES
    ),
    _MART_CONN: ConnectorCapabilities(conn_id=_MART_CONN, engine=EngineKind.POSTGRES),
}

_RQ_JOIN_SQL = """
SELECT
    c.customer_id,
    c.customer_name,
    COALESCE(SUM(o.amount), 0) AS total_amount
FROM rq_crm.customers AS c
LEFT JOIN rq_orders.orders AS o
    ON c.customer_id = o.customer_id
GROUP BY c.customer_id, c.customer_name
"""

_SIGTERM_CHILD_SCRIPT = """
import json
import os
import signal
import sys
import types
from pathlib import Path

import psycopg
from airsql import Table, modes
from airsql.backends.postgres import PostgresBackend
from airsql.operators import SQLToTableOperator
from airsql.planner.capabilities import ConnectorCapabilities, EngineKind
from airsql.planner.cross_engine_exec import (
    ActiveStagingRegistry,
    execute_cross_engine_materialization,
)
from airsql.planner.policies import BoundedLocalPolicy, MovementMode, PlannerPolicy

pg_url, sentinel_path_str, state_path_str, join_sql = sys.argv[1:5]
sentinel_path = Path(sentinel_path_str)
state_path = Path(state_path_str)

for name in (
    'AIRFLOW_CONN_POSTGRES_DEFAULT',
    'AIRFLOW_CONN_PG_RQ_CRM',
    'AIRFLOW_CONN_PG_RQ_ORDERS',
    'AIRFLOW_CONN_PG_RQ_MART',
):
    os.environ[name] = pg_url


class _Store:
    def __init__(self, path: Path) -> None:
        self._path = path

    def _load(self) -> dict:
        if not self._path.exists():
            return {}
        return json.loads(self._path.read_text(encoding='utf-8'))

    def _save(self, data: dict) -> None:
        self._path.write_text(json.dumps(data), encoding='utf-8')

    def get(self, key: str):
        return self._load().get(key)

    def set(self, key: str, value, retention=None) -> None:
        data = self._load()
        data[key] = value
        self._save(data)

    def delete(self, key: str) -> None:
        data = self._load()
        data.pop(key, None)
        self._save(data)


sources = {
    'customers': Table(conn_id='pg_rq_crm', table_name='rq_crm.customers', db_type='postgres'),
    'orders': Table(conn_id='pg_rq_orders', table_name='rq_orders.orders', db_type='postgres'),
}
dest = Table(conn_id='pg_rq_mart', table_name='rq_mart.customer_totals', db_type='postgres')
policy = PlannerPolicy(
    movement=MovementMode.ALLOW,
    allow_federation=False,
    allow_staging=False,
    bounded_local=BoundedLocalPolicy(enabled=True, max_rows=10_000),
)
schemas = {
    'customers': {'customer_id': 'integer', 'customer_name': 'text'},
    'orders': {'order_id': 'integer', 'customer_id': 'integer', 'amount': 'numeric'},
}
caps = {
    'pg_rq_crm': ConnectorCapabilities(conn_id='pg_rq_crm', engine=EngineKind.POSTGRES),
    'pg_rq_orders': ConnectorCapabilities(conn_id='pg_rq_orders', engine=EngineKind.POSTGRES),
    'pg_rq_mart': ConnectorCapabilities(conn_id='pg_rq_mart', engine=EngineKind.POSTGRES),
}

registry = ActiveStagingRegistry()
op = SQLToTableOperator(
    task_id='rq_sigterm_task',
    sql=join_sql,
    output_table=dest,
    sources=sources,
    execution_engine='pg_rq_mart',
    planner_policy=policy,
    source_schemas=schemas,
    endpoint_capabilities=caps,
)
op._active_staging_registry = registry

active_sleep_conn = {'conn': None}


def _handle_sigterm(signum, frame):
    conn = active_sleep_conn['conn']
    if conn is not None:
        try:
            conn.cancel()
        except Exception:
            pass
    raise SystemExit(143)


signal.signal(signal.SIGTERM, _handle_sigterm)


def _blocking_publish(self, sql_text, target, mode, **kwargs):
    with psycopg.connect(pg_url) as check_conn, check_conn.cursor() as cur:
        cur.execute(
            "SELECT tablename FROM pg_tables "
            "WHERE tablename LIKE '_airsql_xjoin_%' OR tablename LIKE '_airsql_stg_%' "
            "ORDER BY tablename"
        )
        tables = [row[0] for row in cur.fetchall()]
    if not tables:
        raise RuntimeError('Expected staging table before publish')
    tmp_path = sentinel_path.with_suffix('.tmp')
    tmp_path.write_text(json.dumps(tables), encoding='utf-8')
    tmp_path.replace(sentinel_path)
    with psycopg.connect(pg_url) as sleep_conn:
        active_sleep_conn['conn'] = sleep_conn
        try:
            with sleep_conn.cursor() as cur:
                cur.execute('SELECT pg_sleep(30)')
        finally:
            active_sleep_conn['conn'] = None
    raise RuntimeError('pg_sleep completed without SIGTERM')


PostgresBackend.execute_sql_to_table = _blocking_publish  # type: ignore[method-assign]

ti = types.SimpleNamespace(
    dag_id='rq_sigterm_dag',
    run_id='rq_run_1',
    task_id='rq_sigterm_task',
    map_index=-1,
    try_number=1,
)
ctx = {'ti': ti, 'task_state_store': _Store(state_path)}

try:
    execute_cross_engine_materialization(
        sql=join_sql,
        sources=sources,
        destination=dest,
        execution_engine='pg_rq_mart',
        mode=modes.Replace(truncate=False),
        planner_policy=policy,
        source_schemas=schemas,
        endpoint_capabilities=caps,
        context=ctx,
        task_id='rq_sigterm_task',
        staging_registry=registry,
        durable=True,
    )
except BaseException:
    op.on_kill()
    raise
"""


def _op(arg: object) -> Any:
    """Return the operator wrapped by a decorator-built ``XComArg``."""
    return cast('Any', arg).operator


def _exec(engine: Engine, *statements: str) -> None:
    with engine.begin() as conn:
        for stmt in statements:
            conn.execute(text(stmt))


def _rows(
    engine: Engine,
    sql_text: str,
    params: dict[str, Any] | None = None,
) -> list[tuple[Any, ...]]:
    with engine.connect() as conn:
        return [tuple(r) for r in conn.execute(text(sql_text), params or {}).fetchall()]


def _table_oid(engine: Engine, schema: str, table: str) -> int:
    found = _rows(
        engine,
        'SELECT c.oid FROM pg_class c '
        'JOIN pg_namespace n ON n.oid = c.relnamespace '
        'WHERE n.nspname = :schema AND c.relname = :table',
        {'schema': schema, 'table': table},
    )
    assert found, f'Missing table {schema}.{table}'
    return int(found[0][0])


def _leftover_staging_tables(engine: Engine) -> list[tuple[str, str]]:
    found = _rows(
        engine,
        'SELECT schemaname, tablename FROM pg_tables '
        "WHERE tablename LIKE '_airsql_stg_%' "
        "OR tablename LIKE '_airsql_xjoin_%' "
        "OR tablename LIKE '_airsql_xstg_%' "
        'ORDER BY schemaname, tablename',
    )
    return [(str(s), str(t)) for s, t in found]


def _patch_pg_copy_gcs(monkeypatch: pytest.MonkeyPatch, hook: Any) -> None:
    monkeypatch.setattr(_pg_copy, 'GCSHook', lambda *args, **kwargs: hook)


def _patch_all_gcs(monkeypatch: pytest.MonkeyPatch, hook: Any) -> None:
    monkeypatch.setattr(cmn, 'GCSHook', lambda *args, **kwargs: hook)
    monkeypatch.setattr(_pg_copy, 'GCSHook', lambda *args, **kwargs: hook)


def _patch_no_temp_files(monkeypatch: pytest.MonkeyPatch) -> None:
    def _forbid(*args: Any, **kwargs: Any) -> Any:
        _ = (args, kwargs)
        pytest.fail('streaming export must not create local temporary files')

    monkeypatch.setattr(_pg_copy.tempfile, 'NamedTemporaryFile', _forbid)
    monkeypatch.setattr(tempfile, 'mkstemp', _forbid)


def _reset_rq_schemas(engine: Engine, pg_reset: Callable[[], None]) -> None:
    pg_reset()
    _exec(
        engine,
        'DROP SCHEMA IF EXISTS rq_crm CASCADE',
        'DROP SCHEMA IF EXISTS rq_orders CASCADE',
        'DROP SCHEMA IF EXISTS rq_mart CASCADE',
        'CREATE SCHEMA rq_crm',
        'CREATE SCHEMA rq_orders',
        'CREATE SCHEMA rq_mart',
    )


def _drop_rq_schemas(engine: Engine) -> None:
    _exec(
        engine,
        'DROP SCHEMA IF EXISTS rq_crm CASCADE',
        'DROP SCHEMA IF EXISTS rq_orders CASCADE',
        'DROP SCHEMA IF EXISTS rq_mart CASCADE',
    )


def _seed_rq_join_tables(engine: Engine) -> None:
    _exec(
        engine,
        'CREATE TABLE rq_crm.customers (customer_id INT, customer_name TEXT)',
        'CREATE TABLE rq_orders.orders (order_id INT, customer_id INT, amount NUMERIC(12,2))',
        'CREATE TABLE rq_mart.customer_totals '
        '(customer_id INT, customer_name TEXT, total_amount NUMERIC(12,2))',
        "INSERT INTO rq_crm.customers VALUES (1, 'Alice'), (2, 'Bob')",
        'INSERT INTO rq_orders.orders VALUES (10, 1, 50.00), (11, 1, 25.00), (12, 2, 100.00)',
        "INSERT INTO rq_mart.customer_totals VALUES (99, 'InitialKeep', 12.34)",
    )


class _FileTaskStateStore:
    """JSON-file-backed task state store shared across parent and child process."""

    def __init__(self, path: Path) -> None:
        self._path = path

    def _load(self) -> dict[str, Any]:
        if not self._path.exists():
            return {}
        return cast(
            'dict[str, Any]', json.loads(self._path.read_text(encoding='utf-8'))
        )

    def _save(self, data: dict[str, Any]) -> None:
        self._path.write_text(json.dumps(data), encoding='utf-8')

    def get(self, key: str) -> Any:
        val = self._load().get(key)
        return copy.deepcopy(val) if val is not None else None

    def set(self, key: str, value: Any, retention: Any = None) -> None:
        _ = retention
        data = self._load()
        data[key] = copy.deepcopy(value)
        self._save(data)

    def delete(self, key: str) -> None:
        data = self._load()
        data.pop(key, None)
        self._save(data)


def _make_ti_context(
    store: _FileTaskStateStore,
    *,
    dag_id: str,
    run_id: str,
    task_id: str,
    try_number: int = 1,
) -> Context:
    ti = types.SimpleNamespace(
        dag_id=dag_id,
        run_id=run_id,
        task_id=task_id,
        map_index=-1,
        try_number=try_number,
    )
    return cast('Context', {'ti': ti, 'task_state_store': store})


def _make_real_backend(
    monkeypatch: pytest.MonkeyPatch,
    real_postgres_hook: Callable[[str], RealPostgresHook],
) -> PostgresBackend:
    bk = PostgresBackend(conn_id='postgres_default')
    monkeypatch.setattr(bk, '_get_hook', lambda: real_postgres_hook('postgres_default'))
    return bk


def _setup_staged_target(engine: Engine) -> tuple[int, int]:
    _exec(
        engine,
        """
        DO $$
        BEGIN
            IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'airsql_rq_reader') THEN
                CREATE ROLE airsql_rq_reader NOLOGIN;
            END IF;
        END $$;
        """,
        'CREATE TABLE public.rq_orders (id INTEGER PRIMARY KEY, label TEXT NOT NULL)',
        "INSERT INTO public.rq_orders (id, label) VALUES (1, 'old-1'), (2, 'old-2')",
        'CREATE VIEW public.rq_orders_view AS SELECT id, label FROM public.rq_orders',
        'CREATE TABLE public.rq_order_items ('
        'item_id INTEGER PRIMARY KEY, '
        'order_id INTEGER REFERENCES public.rq_orders(id))',
        f'GRANT SELECT ON public.rq_orders TO {_READER_ROLE}',
    )
    return (
        _table_oid(engine, 'public', 'rq_orders'),
        _table_oid(engine, 'public', 'rq_orders_view'),
    )


class _ReloadGenStore:
    """In-memory GCS store whose blob generation stays hidden until reload()."""

    def __init__(self) -> None:
        self.objects: dict[tuple[str, str], bytes] = {}
        self.generations: dict[tuple[str, str], int] = {}
        self.events: list[tuple[str, str, bool]] = []
        self._seq = 1000

    def put(self, bucket: str, obj: str, data: bytes) -> int:
        self._seq += 1
        self.objects[bucket, obj] = data
        self.generations[bucket, obj] = self._seq
        return self._seq

    def get(self, bucket: str, obj: str) -> bytes:
        key = (bucket, obj)
        if key not in self.objects:
            raise FileNotFoundError(f'gs://{bucket}/{obj} not found')
        return self.objects[key]

    def list_objects(self, bucket: str, prefix: str | None = None) -> list[str]:
        return sorted(
            obj
            for (b, obj) in self.objects
            if b == bucket and (prefix is None or obj.startswith(prefix))
        )


class _ReloadGenWriter(io.BytesIO):
    """Writable stream mimicking BlobWriter: close persists without refreshing blob."""

    def __init__(self, blob: _ReloadGenBlob) -> None:
        super().__init__()
        self._blob = blob
        self._persisted = False

    def close(self) -> None:
        if not self._persisted:
            self._blob._store.put(self._blob._bucket, self._blob._obj, self.getvalue())
            self._blob._stream_closed = True
            self._blob._store.events.append(('close', self._blob._obj, True))
            self._persisted = True
        super().close()


class _ReloadGenBlob:
    """Fake blob whose generation starts None until post-close reload() is called."""

    def __init__(self, store: _ReloadGenStore, bucket: str, obj: str) -> None:
        self._store = store
        self._bucket = bucket
        self._obj = obj
        self._generation: int | None = None
        self._stream_closed = False

    @property
    def generation(self) -> int | None:
        return self._generation

    def open(self, mode: str = 'rb', **kwargs: Any) -> io.IOBase:
        _ = kwargs
        if 'w' in mode:
            return _ReloadGenWriter(self)
        return io.BytesIO(self._store.get(self._bucket, self._obj))

    def upload_from_file(self, file_obj: io.IOBase, **kwargs: Any) -> None:
        _ = kwargs
        gen = self._store.put(self._bucket, self._obj, file_obj.read())
        self._generation = gen
        self._stream_closed = True
        self._store.events.append(('upload_from_file', self._obj, True))

    def reload(self) -> None:
        key = (self._bucket, self._obj)
        if key not in self._store.objects:
            raise NotFound(f'gs://{self._bucket}/{self._obj} not found')
        self._generation = self._store.generations[key]
        self._store.events.append(('reload', self._obj, self._stream_closed))


class _ReloadGenBucket:
    def __init__(self, store: _ReloadGenStore, bucket: str) -> None:
        self._store = store
        self._bucket = bucket

    def blob(self, obj: str) -> _ReloadGenBlob:
        return _ReloadGenBlob(self._store, self._bucket, obj)


class _ReloadGenHook:
    def __init__(self, store: _ReloadGenStore) -> None:
        self.store = store

    def get_conn(self) -> Any:
        return types.SimpleNamespace(
            bucket=lambda name: _ReloadGenBucket(self.store, name)
        )

    def upload(self, **kwargs: Any) -> None:
        _ = kwargs
        pytest.fail('hook.upload must not be called for streaming/BlobWriter exports')

    def download(
        self, bucket_name: str, object_name: str, filename: str | None = None
    ) -> bytes | None:
        data = self.store.get(bucket_name, object_name)
        if filename is not None:
            Path(filename).write_bytes(data)
            return None
        return data

    def list(self, bucket_name: str, prefix: str | None = None) -> builtins.list[str]:
        return self.store.list_objects(bucket_name, prefix=prefix)


def _wait_for_sentinel(path: Path, proc: subprocess.Popen[str], timeout: float) -> str:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if path.exists():
            content = path.read_text(encoding='utf-8').strip()
            if content:
                return content
        if proc.poll() is not None:
            _, stderr = proc.communicate(timeout=5)
            raise AssertionError(
                f'Child exited early with code {proc.returncode}: {stderr}'
            )
        time.sleep(0.05)
    proc.kill()
    _, stderr = proc.communicate(timeout=5)
    raise AssertionError(
        f'Timed out waiting for readiness sentinel {path}; stderr={stderr}'
    )


class TestNamedColumnsAndDefaults:
    """Scenario 1 (1edd245 #1): named-column append with BIGSERIAL and defaults."""

    def test_fewer_reordered_columns_bigserial_defaults_and_zero_match(
        self,
        pg_engine: Engine,
        pg_reset: Callable[[], None],
    ) -> None:
        pg_reset()
        _exec(
            pg_engine,
            """
            CREATE TABLE public.rq_audit_log (
                id BIGSERIAL PRIMARY KEY,
                table_name TEXT NOT NULL,
                action TEXT NOT NULL,
                payload JSONB,
                updated_at TIMESTAMP,
                created_at TIMESTAMP NOT NULL,
                actor TEXT DEFAULT 'airsql',
                priority INT DEFAULT 10
            )
            """,
            """
            INSERT INTO public.rq_audit_log
                (table_name, action, payload, updated_at, created_at, actor, priority)
            VALUES
                ('accounts', 'seed', '{"v": 0}'::jsonb,
                 '2024-01-01 00:00:00', '2024-01-01 00:00:00', 'seed', 1)
            """,
        )
        target = Table(conn_id='postgres_default', table_name='public.rq_audit_log')
        src_sql = (
            'SELECT created_at, payload, table_name, action, updated_at '
            'FROM public.rq_audit_log WHERE id = 1'
        )

        bk = PostgresBackend('postgres_default')
        summary = bk.execute_sql_to_table(src_sql, target, modes.Append())
        assert summary.rows_loaded == 1

        SQLAppendOperator(
            task_id='rq_append_named',
            sql=src_sql,
            output_table=target,
            source_conn='postgres_default',
        ).execute({})

        @sql.append(output_table=target, source_conn='postgres_default')
        def append_decorated() -> str:
            return src_sql

        _op(append_decorated()).execute({})

        with pytest.raises(ValueError, match='No incoming columns match'):
            bk.execute_sql_to_table(
                "SELECT 'x' AS totally_unrelated_col",
                target,
                modes.Append(),
            )

        rows = _rows(
            pg_engine,
            'SELECT id, table_name, action, payload, actor, priority '
            'FROM public.rq_audit_log ORDER BY id',
        )
        assert rows == [
            (1, 'accounts', 'seed', {'v': 0}, 'seed', 1),
            (2, 'accounts', 'seed', {'v': 0}, 'airsql', 10),
            (3, 'accounts', 'seed', {'v': 0}, 'airsql', 10),
            (4, 'accounts', 'seed', {'v': 0}, 'airsql', 10),
        ]


class TestPostgresToBigQueryTypeMapping:
    """Scenario 2 (1edd245 #2 & #3): real PG16 type inspection and BQ schema mapping."""

    def test_all_pg_types_map_to_valid_bq_schema_types(
        self,
        pg_engine: Engine,
        pg_reset: Callable[[], None],
        pg_hook: RealPostgresHook,
    ) -> None:
        pg_reset()
        _exec(
            pg_engine,
            """
            CREATE TABLE public.rq_all_types (
                c_int2 int2,
                c_smallint smallint,
                c_int4 int4,
                c_integer integer,
                c_int8 int8,
                c_bigint bigint,
                c_float4 float4,
                c_real real,
                c_float8 float8,
                c_double double precision,
                c_numeric numeric(18, 4),
                c_bool boolean,
                ts_naive timestamp,
                ts_aware timestamptz,
                c_date date,
                c_time time,
                c_timetz timetz,
                c_json json,
                c_jsonb jsonb,
                c_bytea bytea,
                c_text text,
                c_varchar varchar(64),
                c_char char(4),
                c_uuid uuid,
                c_inet inet,
                c_cidr cidr,
                c_macaddr macaddr,
                c_text_arr text[],
                c_int_arr integer[]
            )
            """,
        )

        specs = cmn.inspect_pg_columns(
            cast('Any', pg_hook), 'SELECT * FROM public.rq_all_types'
        )
        assert len(specs) == 29

        s_default = cmn.build_bq_schema(specs, normalize_types=False)
        s_norm = cmn.build_bq_schema(specs, normalize_types=True)
        s_json = cmn.build_bq_schema(specs, json_mode=True)
        s_override = cmn.build_bq_schema(
            specs, schema_overrides={'ts_naive': 'DATETIME'}
        )

        for schema in (s_default, s_norm, s_json, s_override):
            for fld in schema:
                assert fld['type'] in _BQ_VALID_SCHEMA_TYPES, fld
                assert fld['type'] != 'BIGINT', fld

        by_def = {f['name']: f for f in s_default}
        by_norm = {f['name']: f for f in s_norm}
        by_json = {f['name']: f for f in s_json}
        by_ov = {f['name']: f for f in s_override}

        for col in (
            'c_int2',
            'c_smallint',
            'c_int4',
            'c_integer',
            'c_int8',
            'c_bigint',
        ):
            assert by_def[col]['type'] == 'INTEGER'
            assert by_norm[col]['type'] == 'INTEGER'

        assert by_def['ts_naive']['type'] == 'TIMESTAMP'
        assert by_norm['ts_naive']['type'] == 'TIMESTAMP'
        assert by_def['ts_aware']['type'] == 'TIMESTAMP'
        assert by_norm['ts_aware']['type'] == 'TIMESTAMP'
        assert by_ov['ts_naive']['type'] == 'DATETIME'

        assert by_def['c_numeric']['type'] == 'NUMERIC'
        assert by_norm['c_numeric']['type'] == 'FLOAT64'

        assert by_def['c_text_arr'] == {
            'name': 'c_text_arr',
            'type': 'STRING',
            'mode': 'REPEATED',
        }
        assert by_def['c_int_arr'] == {
            'name': 'c_int_arr',
            'type': 'INTEGER',
            'mode': 'REPEATED',
        }
        assert by_json['c_text_arr'] == {
            'name': 'c_text_arr',
            'type': 'JSON',
            'mode': 'NULLABLE',
        }
        assert by_json['c_int_arr'] == {
            'name': 'c_int_arr',
            'type': 'JSON',
            'mode': 'NULLABLE',
        }


class TestUnicodeAndTimestamps:
    """Scenarios 3 & 4: multibyte Unicode and timestamp precision/tz round-trips."""

    def test_unicode_roundtrip_sql_and_gcs_csv_jsonl(
        self,
        pg_engine: Engine,
        pg_reset: Callable[[], None],
        fake_gcs_hook: FakeGCSHook,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        pg_reset()
        _patch_pg_copy_gcs(monkeypatch, fake_gcs_hook)
        _exec(
            pg_engine,
            'CREATE TABLE public.rq_uni_src (id INT PRIMARY KEY, txt TEXT NOT NULL)',
            'CREATE TABLE public.rq_uni_sql (id INT PRIMARY KEY, txt TEXT NOT NULL)',
            'CREATE TABLE public.rq_uni_csv (id INT PRIMARY KEY, txt TEXT NOT NULL)',
            'CREATE TABLE public.rq_uni_jsonl (id INT PRIMARY KEY, txt TEXT NOT NULL)',
        )
        with pg_engine.begin() as conn:
            for row_id, txt in _UNICODE_ROWS:
                conn.execute(
                    text('INSERT INTO public.rq_uni_src (id, txt) VALUES (:i, :t)'),
                    {'i': row_id, 't': txt},
                )

        dst_sql = Table(conn_id='postgres_default', table_name='public.rq_uni_sql')
        SQLAppendOperator(
            task_id='rq_uni_append',
            sql='SELECT id, txt FROM public.rq_uni_src ORDER BY id',
            output_table=dst_sql,
            source_conn='postgres_default',
        ).execute({})
        assert (
            _rows(pg_engine, 'SELECT id, txt FROM public.rq_uni_sql ORDER BY id')
            == _UNICODE_ROWS
        )

        SQLMergeOperator(
            task_id='rq_uni_merge',
            sql='SELECT id, txt FROM public.rq_uni_src ORDER BY id',
            output_table=dst_sql,
            conflict_columns=('id',),
            source_conn='postgres_default',
        ).execute({})
        assert (
            _rows(pg_engine, 'SELECT id, txt FROM public.rq_uni_sql ORDER BY id')
            == _UNICODE_ROWS
        )

        for fmt, target_tbl in (
            ('csv', 'public.rq_uni_csv'),
            ('jsonl', 'public.rq_uni_jsonl'),
        ):
            obj = f'exports/rq_uni.{fmt}'
            PostgresToGCSOperator(
                task_id=f'rq_uni_export_{fmt}',
                postgres_conn_id='postgres_default',
                sql='SELECT id, txt FROM public.rq_uni_src ORDER BY id',
                bucket_name='rq-bkt',
                object_name=obj,
                export_format=fmt,
                use_temp_file=False,
            ).execute({})
            GCSToPostgresOperator(
                task_id=f'rq_uni_load_{fmt}',
                target_table_name=target_tbl,
                bucket_name='rq-bkt',
                object_name=obj,
                postgres_conn_id='postgres_default',
            ).execute({})
            assert (
                _rows(pg_engine, f'SELECT id, txt FROM {target_tbl} ORDER BY id')  # noqa: S608
                == _UNICODE_ROWS
            )

    def test_timestamp_tz_microseconds_leap_day_and_epoch(
        self,
        pg_engine: Engine,
        pg_reset: Callable[[], None],
        fake_gcs_hook: FakeGCSHook,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        pg_reset()
        _patch_pg_copy_gcs(monkeypatch, fake_gcs_hook)
        _exec(
            pg_engine,
            'CREATE TABLE public.rq_ts_src ('
            'id INT PRIMARY KEY, ts_naive TIMESTAMP, ts_tz TIMESTAMPTZ)',
            'CREATE TABLE public.rq_ts_sql ('
            'id INT PRIMARY KEY, ts_naive TIMESTAMP, ts_tz TIMESTAMPTZ)',
            'CREATE TABLE public.rq_ts_csv ('
            'id INT PRIMARY KEY, ts_naive TIMESTAMP, ts_tz TIMESTAMPTZ)',
            'CREATE TABLE public.rq_ts_jsonl ('
            'id INT PRIMARY KEY, ts_naive TIMESTAMP, ts_tz TIMESTAMPTZ)',
        )
        expected = [
            (
                1,
                datetime.datetime(2026, 6, 15, 12, 34, 56, 123456),  # noqa: DTZ001
                datetime.datetime(2026, 6, 15, 12, 34, 56, 123456, tzinfo=datetime.UTC),
            ),
            (
                2,
                datetime.datetime(2026, 6, 15, 9, 0, 0, 1),  # noqa: DTZ001
                datetime.datetime(
                    2026,
                    6,
                    15,
                    9,
                    0,
                    0,
                    1,
                    tzinfo=datetime.timezone(datetime.timedelta(hours=-3)),
                ).astimezone(datetime.UTC),
            ),
            (
                3,
                datetime.datetime(2026, 6, 15, 17, 30, 0, 654321),  # noqa: DTZ001
                datetime.datetime(
                    2026,
                    6,
                    15,
                    17,
                    30,
                    0,
                    654321,
                    tzinfo=datetime.timezone(datetime.timedelta(hours=5, minutes=30)),
                ).astimezone(datetime.UTC),
            ),
            (
                4,
                datetime.datetime(2024, 2, 29, 23, 59, 59, 999999),  # noqa: DTZ001
                datetime.datetime(2024, 2, 29, 23, 59, 59, 999999, tzinfo=datetime.UTC),
            ),
            (
                5,
                datetime.datetime(1970, 1, 1, 0, 0, 0, 0),  # noqa: DTZ001
                datetime.datetime(1970, 1, 1, 0, 0, 0, 0, tzinfo=datetime.UTC),
            ),
        ]
        _exec(
            pg_engine,
            """
            INSERT INTO public.rq_ts_src (id, ts_naive, ts_tz) VALUES
                (1, '2026-06-15 12:34:56.123456', '2026-06-15T12:34:56.123456+00:00'),
                (2, '2026-06-15 09:00:00.000001', '2026-06-15T09:00:00.000001-03:00'),
                (3, '2026-06-15 17:30:00.654321', '2026-06-15T17:30:00.654321+05:30'),
                (4, '2024-02-29 23:59:59.999999', '2024-02-29T23:59:59.999999+00:00'),
                (5, '1970-01-01 00:00:00.000000', '1970-01-01T00:00:00+00:00')
            """,
        )

        dst_sql = Table(conn_id='postgres_default', table_name='public.rq_ts_sql')
        SQLAppendOperator(
            task_id='rq_ts_append',
            sql='SELECT id, ts_naive, ts_tz FROM public.rq_ts_src ORDER BY id',
            output_table=dst_sql,
            source_conn='postgres_default',
        ).execute({})
        SQLMergeOperator(
            task_id='rq_ts_merge',
            sql='SELECT id, ts_naive, ts_tz FROM public.rq_ts_src ORDER BY id',
            output_table=dst_sql,
            conflict_columns=('id',),
            source_conn='postgres_default',
        ).execute({})

        def _assert_ts(tbl: str) -> None:
            got = _rows(
                pg_engine,
                f'SELECT id, ts_naive, ts_tz FROM {tbl} ORDER BY id',  # noqa: S608
            )
            assert [
                (r[0], r[1], r[2].astimezone(datetime.UTC)) for r in got
            ] == expected

        _assert_ts('public.rq_ts_sql')

        for fmt, tbl in (
            ('csv', 'public.rq_ts_csv'),
            ('jsonl', 'public.rq_ts_jsonl'),
        ):
            obj = f'exports/rq_ts.{fmt}'
            PostgresToGCSOperator(
                task_id=f'rq_ts_export_{fmt}',
                postgres_conn_id='postgres_default',
                sql='SELECT id, ts_naive, ts_tz FROM public.rq_ts_src ORDER BY id',
                bucket_name='rq-bkt',
                object_name=obj,
                export_format=fmt,
                use_temp_file=False,
            ).execute({})
            GCSToPostgresOperator(
                task_id=f'rq_ts_load_{fmt}',
                target_table_name=tbl,
                bucket_name='rq-bkt',
                object_name=obj,
                postgres_conn_id='postgres_default',
            ).execute({})
            _assert_ts(tbl)


class TestEmptyLoadsAndMerge:
    """Scenarios 5 & 6: empty source handling and single/composite merge idempotency."""

    def test_empty_loads_across_sql_modes_and_gcs(
        self,
        pg_engine: Engine,
        pg_reset: Callable[[], None],
        gcs_store: FakeGCSStore,
        fake_gcs_hook: FakeGCSHook,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        pg_reset()
        _patch_pg_copy_gcs(monkeypatch, fake_gcs_hook)
        _exec(
            pg_engine,
            'CREATE TABLE public.rq_empty (id INT PRIMARY KEY, label TEXT NOT NULL)',
            "INSERT INTO public.rq_empty VALUES (1, 'keep')",
        )
        target = Table(conn_id='postgres_default', table_name='public.rq_empty')
        empty_sql = "SELECT 1 AS id, 'x'::text AS label WHERE false"
        bk = PostgresBackend('postgres_default')

        bk.execute_sql_to_table(empty_sql, target, modes.Append())
        assert _rows(pg_engine, 'SELECT id, label FROM public.rq_empty') == [
            (1, 'keep')
        ]

        bk.execute_sql_to_table(
            empty_sql, target, modes.Merge(conflict_columns=('id',))
        )
        assert _rows(pg_engine, 'SELECT id, label FROM public.rq_empty') == [
            (1, 'keep')
        ]

        with pytest.raises(ValueError, match='allow_empty_snapshot=False'):
            bk.execute_sql_to_table(
                empty_sql,
                target,
                modes.Replace(reader_safe=True, allow_empty_snapshot=False),
            )
        assert _rows(pg_engine, 'SELECT id, label FROM public.rq_empty') == [
            (1, 'keep')
        ]

        for fmt in ('csv', 'jsonl'):
            obj = f'exports/empty.{fmt}'
            PostgresToGCSOperator(
                task_id=f'rq_empty_export_{fmt}',
                postgres_conn_id='postgres_default',
                sql=empty_sql,
                bucket_name='rq-bkt',
                object_name=obj,
                export_format=fmt,
                use_temp_file=False,
            ).execute({})
            assert obj in [k[1] for k in gcs_store.objects]

        GCSToPostgresOperator(
            task_id='rq_empty_load_csv',
            target_table_name='public.rq_empty',
            bucket_name='rq-bkt',
            object_name='exports/empty.csv',
            postgres_conn_id='postgres_default',
        ).execute({})
        assert _rows(pg_engine, 'SELECT id, label FROM public.rq_empty') == [
            (1, 'keep')
        ]

        bk.execute_sql_to_table(
            empty_sql,
            target,
            modes.Replace(reader_safe=True, allow_empty_snapshot=True),
        )
        assert _rows(pg_engine, 'SELECT id, label FROM public.rq_empty') == []

        _exec(pg_engine, "INSERT INTO public.rq_empty VALUES (2, 'wipe-me')")
        bk.execute_sql_to_table(empty_sql, target, modes.Replace())
        assert _rows(pg_engine, 'SELECT id, label FROM public.rq_empty') == []

    def test_merge_single_composite_subset_and_gcs_upsert_idempotency(
        self,
        pg_engine: Engine,
        pg_reset: Callable[[], None],
        fake_gcs_hook: FakeGCSHook,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        pg_reset()
        _patch_pg_copy_gcs(monkeypatch, fake_gcs_hook)
        _exec(
            pg_engine,
            'CREATE TABLE public.rq_merge_single ('
            'id INT PRIMARY KEY, name TEXT, note TEXT, updated_at TIMESTAMPTZ)',
            """
            INSERT INTO public.rq_merge_single VALUES
                (1, 'old', 'preserve-me', '2025-01-01T00:00:00+00:00'),
                (2, 'stay', 'keep', '2025-01-01T00:00:00+00:00')
            """,
            'CREATE TABLE public.rq_merge_comp ('
            'tenant_id INT, entity_id INT, val TEXT, event_ts TIMESTAMPTZ, '
            'PRIMARY KEY (tenant_id, entity_id))',
            "INSERT INTO public.rq_merge_comp VALUES (1, 10, 'v1', '2025-01-01T00:00:00+00:00')",
        )
        single_tbl = Table(
            conn_id='postgres_default', table_name='public.rq_merge_single'
        )
        single_sql = """
            SELECT 1 AS id, 'São Paulo ☕' AS name, 'ignored-note' AS note,
                   '2026-03-04T05:06:07.123456+00:00'::timestamptz AS updated_at
            UNION ALL
            SELECT 3, NULL, 'new-note', '2026-03-05T00:00:00+00:00'::timestamptz
        """
        for i in range(2):
            SQLMergeOperator(
                task_id=f'rq_merge_single_{i}',
                sql=single_sql,
                output_table=single_tbl,
                conflict_columns=('id',),
                update_columns=('name', 'updated_at'),
                source_conn='postgres_default',
            ).execute({})

        assert _rows(
            pg_engine,
            'SELECT id, name, note, updated_at FROM public.rq_merge_single ORDER BY id',
        ) == [
            (
                1,
                'São Paulo ☕',
                'preserve-me',
                datetime.datetime(2026, 3, 4, 5, 6, 7, 123456, tzinfo=datetime.UTC),
            ),
            (
                2,
                'stay',
                'keep',
                datetime.datetime(2025, 1, 1, 0, 0, 0, tzinfo=datetime.UTC),
            ),
            (
                3,
                None,
                'new-note',
                datetime.datetime(2026, 3, 5, 0, 0, 0, tzinfo=datetime.UTC),
            ),
        ]

        comp_tbl = Table(conn_id='postgres_default', table_name='public.rq_merge_comp')
        comp_sql = """
            SELECT 1 AS tenant_id, 10 AS entity_id, 'v2' AS val,
                   '2026-04-01T00:00:00+00:00'::timestamptz AS event_ts
            UNION ALL
            SELECT 1, 20, 'fresh', '2026-04-01T00:00:00+00:00'::timestamptz
        """
        for i in range(2):
            SQLMergeOperator(
                task_id=f'rq_merge_comp_{i}',
                sql=comp_sql,
                output_table=comp_tbl,
                conflict_columns=('tenant_id', 'entity_id'),
                source_conn='postgres_default',
            ).execute({})

        expected_comp = [
            (
                1,
                10,
                'v2',
                datetime.datetime(2026, 4, 1, 0, 0, 0, tzinfo=datetime.UTC),
            ),
            (
                1,
                20,
                'fresh',
                datetime.datetime(2026, 4, 1, 0, 0, 0, tzinfo=datetime.UTC),
            ),
        ]
        assert (
            _rows(
                pg_engine,
                'SELECT tenant_id, entity_id, val, event_ts '
                'FROM public.rq_merge_comp ORDER BY tenant_id, entity_id',
            )
            == expected_comp
        )

        csv_payload = (
            'tenant_id,entity_id,val,event_ts\n'
            '1,10,v3-gcs,2026-05-01T00:00:00+00:00\n'
            '2,30,gcs-new,2026-05-01T00:00:00+00:00\n'
        )
        fake_gcs_hook.upload(
            bucket_name='rq-bkt',
            object_name='loads/upsert.csv',
            data=csv_payload,
        )
        for i in range(2):
            GCSToPostgresOperator(
                task_id=f'rq_gcs_upsert_{i}',
                target_table_name='public.rq_merge_comp',
                bucket_name='rq-bkt',
                object_name='loads/upsert.csv',
                postgres_conn_id='postgres_default',
                conflict_columns=('tenant_id', 'entity_id'),
            ).execute({})

        assert _rows(
            pg_engine,
            'SELECT tenant_id, entity_id, val, event_ts '
            'FROM public.rq_merge_comp ORDER BY tenant_id, entity_id',
        ) == [
            (
                1,
                10,
                'v3-gcs',
                datetime.datetime(2026, 5, 1, 0, 0, 0, tzinfo=datetime.UTC),
            ),
            (
                1,
                20,
                'fresh',
                datetime.datetime(2026, 4, 1, 0, 0, 0, tzinfo=datetime.UTC),
            ),
            (
                2,
                30,
                'gcs-new',
                datetime.datetime(2026, 5, 1, 0, 0, 0, tzinfo=datetime.UTC),
            ),
        ]


class TestStagingValidationPromotionRollback:
    """Scenario 7: real PG16 in-place staging promote, reject, and timeout rollback."""

    def test_in_place_promote_preserves_oid_view_fk_and_grants(
        self,
        pg_engine: Engine,
        pg_reset: Callable[[], None],
        real_postgres_hook: Callable[[str], RealPostgresHook],
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        pg_reset()
        oid_before, view_oid_before = _setup_staged_target(pg_engine)
        bk = _make_real_backend(monkeypatch, real_postgres_hook)
        target = Table(
            conn_id='postgres_default',
            table_name='public.rq_orders',
            db_type='postgres',
        )
        res = execute_staged_replace(
            src_backend=bk,
            dst_backend=bk,
            sql="SELECT 10 AS id, 'new-10' AS label UNION ALL SELECT 20, 'new-20'",
            target=target,
            mode=modes.Replace(reader_safe=True),
            config=StagedValidationConfig(
                publication_strategy='in_place',
                pre_publish_checks=(
                    pre_publish_check(
                        name='two_rows',
                        sql='SELECT COUNT(*) = 2 FROM public.rq_orders',
                    ),
                ),
            ),
        )
        assert res.promoted is True
        assert res.cleaned_up is True
        assert _table_oid(pg_engine, 'public', 'rq_orders') == oid_before
        assert _table_oid(pg_engine, 'public', 'rq_orders_view') == view_oid_before
        assert _rows(
            pg_engine, 'SELECT id, label FROM public.rq_orders ORDER BY id'
        ) == [
            (10, 'new-10'),
            (20, 'new-20'),
        ]
        fk_rows = _rows(
            pg_engine,
            'SELECT conname FROM pg_constraint '
            "WHERE contype = 'f' AND confrelid = 'public.rq_orders'::regclass",
        )
        assert len(fk_rows) == 1
        assert _rows(
            pg_engine,
            f"SELECT has_table_privilege('{_READER_ROLE}', 'public.rq_orders', 'SELECT')",
        ) == [(True,)]
        assert _leftover_staging_tables(pg_engine) == []

    def test_failed_and_timed_out_checks_preserve_rows_and_clean_staging(
        self,
        pg_engine: Engine,
        pg_reset: Callable[[], None],
        real_postgres_hook: Callable[[str], RealPostgresHook],
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        pg_reset()
        _setup_staged_target(pg_engine)
        bk = _make_real_backend(monkeypatch, real_postgres_hook)
        target = Table(
            conn_id='postgres_default',
            table_name='public.rq_orders',
            db_type='postgres',
        )
        with pytest.raises(StagedCheckFailedError):
            execute_staged_replace(
                src_backend=bk,
                dst_backend=bk,
                sql="SELECT 99 AS id, 'bad' AS label",
                target=target,
                mode=modes.Replace(reader_safe=True),
                config=StagedValidationConfig(
                    publication_strategy='in_place',
                    pre_publish_checks=(
                        pre_publish_check(
                            name='min_ten',
                            sql='SELECT COUNT(*) >= 10 FROM public.rq_orders',
                        ),
                    ),
                ),
            )
        assert _rows(
            pg_engine, 'SELECT id, label FROM public.rq_orders ORDER BY id'
        ) == [
            (1, 'old-1'),
            (2, 'old-2'),
        ]
        assert _leftover_staging_tables(pg_engine) == []

        with pytest.raises(StagedCheckTimeoutError):
            execute_staged_replace(
                src_backend=bk,
                dst_backend=bk,
                sql="SELECT 99 AS id, 'slow' AS label",
                target=target,
                mode=modes.Replace(reader_safe=True),
                config=StagedValidationConfig(
                    publication_strategy='in_place',
                    pre_publish_checks=(
                        pre_publish_check(
                            name='sleep_check',
                            sql='SELECT COUNT(*) > 0 FROM public.rq_orders, pg_sleep(2)',
                            timeout_seconds=0.1,
                        ),
                    ),
                ),
            )
        assert _rows(
            pg_engine, 'SELECT id, label FROM public.rq_orders ORDER BY id'
        ) == [
            (1, 'old-1'),
            (2, 'old-2'),
        ]
        assert _leftover_staging_tables(pg_engine) == []


class TestStreamingExportNoTempFiles:
    """Scenario 8 (1edd245 #4): zero local temp files and post-close generation reload."""

    @pytest.mark.parametrize('export_format', ['csv', 'jsonl'])
    def test_unsharded_streams_without_temp_files_and_reloads_generation(
        self,
        export_format: str,
        pg_engine: Engine,
        pg_reset: Callable[[], None],
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        pg_reset()
        store = _ReloadGenStore()
        hook = _ReloadGenHook(store)
        _patch_pg_copy_gcs(monkeypatch, hook)
        _patch_no_temp_files(monkeypatch)
        _exec(
            pg_engine,
            'CREATE TABLE public.rq_stream (id INT PRIMARY KEY, txt TEXT NOT NULL)',
        )
        with pg_engine.begin() as conn:
            for row_id, txt in _UNICODE_ROWS:
                conn.execute(
                    text('INSERT INTO public.rq_stream (id, txt) VALUES (:i, :t)'),
                    {'i': row_id, 't': txt},
                )

        obj = f'exports/stream.{export_format}'
        op = PostgresToGCSOperator(
            task_id=f'rq_stream_{export_format}',
            postgres_conn_id='postgres_default',
            sql='SELECT id, txt FROM public.rq_stream ORDER BY id',
            bucket_name='rq-bkt',
            object_name=obj,
            export_format=export_format,
            use_temp_file=False,
        )
        assert op.execute({}) == f'gs://rq-bkt/{obj}'

        assert store.events == [('close', obj, True), ('reload', obj, True)]
        expected_gen = store.generations['rq-bkt', obj]
        assert op.last_uploaded_objects == {obj: expected_gen}

        raw = store.get('rq-bkt', obj).decode('utf-8')
        if export_format == 'csv':
            parsed = [
                (int(r['id']), r['txt']) for r in csv.DictReader(io.StringIO(raw))
            ]
        else:
            parsed = [
                (d['id'], d['txt'])
                for d in (json.loads(line) for line in raw.splitlines())
            ]
        assert parsed == _UNICODE_ROWS

    def test_sharded_csv_no_temp_files_unicode_and_multiline(
        self,
        pg_engine: Engine,
        pg_reset: Callable[[], None],
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        pg_reset()
        store = _ReloadGenStore()
        hook = _ReloadGenHook(store)
        _patch_pg_copy_gcs(monkeypatch, hook)
        _patch_no_temp_files(monkeypatch)
        _exec(
            pg_engine,
            'CREATE TABLE public.rq_stream_sharded (id INT PRIMARY KEY, txt TEXT NOT NULL)',
        )
        with pg_engine.begin() as conn:
            for row_id, txt in _UNICODE_ROWS:
                conn.execute(
                    text(
                        'INSERT INTO public.rq_stream_sharded (id, txt) VALUES (:i, :t)'
                    ),
                    {'i': row_id, 't': txt},
                )

        op = PostgresToGCSOperator(
            task_id='rq_stream_sharded_csv',
            postgres_conn_id='postgres_default',
            sql='SELECT id, txt FROM public.rq_stream_sharded ORDER BY id',
            bucket_name='rq-bkt',
            object_name='exports/stream_sharded.csv',
            export_format='csv',
            shard_size_mb=0.00003,
            use_temp_file=False,
        )
        op.execute({})

        shards = store.list_objects('rq-bkt', prefix='exports/stream_sharded-')
        assert len(shards) >= 2
        assert set(op.last_uploaded_objects) == set(shards)
        for shard in shards:
            assert op.last_uploaded_objects[shard] == store.generations['rq-bkt', shard]

        collected: list[tuple[int, str]] = []
        for shard in shards:
            text_body = store.get('rq-bkt', shard).decode('utf-8')
            collected.extend(
                (int(r['id']), r['txt']) for r in csv.DictReader(io.StringIO(text_body))
            )
        assert sorted(collected) == _UNICODE_ROWS


class TestWorkerTerminationAndRetryIdempotency:
    """Scenario 9: real SIGTERM subprocess, RuntimeError, KeyboardInterrupt, retry."""

    def test_real_sigterm_subprocess_cleans_staging_and_retry_is_idempotent(
        self,
        pg_engine: Engine,
        pg_conn_url: str,
        pg_reset: Callable[[], None],
        tmp_path: Path,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        monkeypatch.setenv('AIRFLOW_CONN_PG_RQ_CRM', pg_conn_url)
        monkeypatch.setenv('AIRFLOW_CONN_PG_RQ_ORDERS', pg_conn_url)
        monkeypatch.setenv('AIRFLOW_CONN_PG_RQ_MART', pg_conn_url)
        try:
            _reset_rq_schemas(pg_engine, pg_reset)
            _seed_rq_join_tables(pg_engine)
            sentinel = tmp_path / 'staging_ready.json'
            state_file = tmp_path / 'task_state.json'

            proc = subprocess.Popen(  # noqa: S603
                [
                    sys.executable,
                    '-c',
                    _SIGTERM_CHILD_SCRIPT,
                    pg_conn_url,
                    str(sentinel),
                    str(state_file),
                    _RQ_JOIN_SQL,
                ],
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                text=True,
            )
            try:
                staged_names = json.loads(
                    _wait_for_sentinel(sentinel, proc, timeout=20.0)
                )
                assert staged_names
                assert _leftover_staging_tables(pg_engine) != []
                proc.send_signal(signal.SIGTERM)
                _, stderr = proc.communicate(timeout=15)
            finally:
                if proc.poll() is None:
                    proc.kill()
                    proc.wait(timeout=5)

            assert proc.returncode != 0, stderr
            assert _rows(
                pg_engine,
                'SELECT customer_id, customer_name, total_amount '
                'FROM rq_mart.customer_totals ORDER BY customer_id',
            ) == [(99, 'InitialKeep', Decimal('12.34'))]
            assert _leftover_staging_tables(pg_engine) == []

            store = _FileTaskStateStore(state_file)
            ctx_retry = _make_ti_context(
                store,
                dag_id='rq_sigterm_dag',
                run_id='rq_run_1',
                task_id='rq_sigterm_task',
                try_number=2,
            )
            result = execute_cross_engine_materialization(
                sql=_RQ_JOIN_SQL,
                sources=_RQ_SOURCES,
                destination=_RQ_DEST,
                execution_engine=_MART_CONN,
                mode=modes.Replace(truncate=False),
                planner_policy=_RQ_POLICY,
                source_schemas=_RQ_SCHEMAS,
                endpoint_capabilities=_RQ_CAPS,
                context=ctx_retry,
                task_id='rq_sigterm_task',
                durable=True,
            )
            assert result.summary.rows_loaded == 2
            assert _rows(
                pg_engine,
                'SELECT customer_id, customer_name, total_amount '
                'FROM rq_mart.customer_totals ORDER BY customer_id',
            ) == [(1, 'Alice', Decimal('75.00')), (2, 'Bob', Decimal('100.00'))]
            assert _leftover_staging_tables(pg_engine) == []
        finally:
            _drop_rq_schemas(pg_engine)

    def test_mid_flight_errors_keyboard_interrupt_and_transfer_retries(
        self,
        pg_engine: Engine,
        pg_conn_url: str,
        pg_reset: Callable[[], None],
        real_postgres_hook: Callable[[str], RealPostgresHook],
        tmp_path: Path,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        monkeypatch.setenv('AIRFLOW_CONN_PG_RQ_CRM', pg_conn_url)
        monkeypatch.setenv('AIRFLOW_CONN_PG_RQ_ORDERS', pg_conn_url)
        monkeypatch.setenv('AIRFLOW_CONN_PG_RQ_MART', pg_conn_url)
        try:
            _reset_rq_schemas(pg_engine, pg_reset)
            _seed_rq_join_tables(pg_engine)
            bk = _make_real_backend(monkeypatch, real_postgres_hook)
            _setup_staged_target(pg_engine)
            stg_target = Table(
                conn_id='postgres_default',
                table_name='public.rq_orders',
                db_type='postgres',
            )
            orig_check = bk.run_staged_check

            def _kb_check(*args: Any, **kwargs: Any) -> Any:
                _ = (args, kwargs)
                raise KeyboardInterrupt('simulated worker interrupt')

            monkeypatch.setattr(bk, 'run_staged_check', _kb_check)
            with pytest.raises(KeyboardInterrupt, match='simulated worker interrupt'):
                execute_staged_replace(
                    src_backend=bk,
                    dst_backend=bk,
                    sql="SELECT 77 AS id, 'interrupted' AS label",
                    target=stg_target,
                    mode=modes.Replace(reader_safe=True),
                    config=StagedValidationConfig(
                        publication_strategy='in_place',
                        pre_publish_checks=(
                            pre_publish_check(
                                name='chk',
                                sql='SELECT COUNT(*) = 1 FROM public.rq_orders',
                            ),
                        ),
                    ),
                )
            monkeypatch.setattr(bk, 'run_staged_check', orig_check)
            assert _rows(
                pg_engine, 'SELECT id, label FROM public.rq_orders ORDER BY id'
            ) == [(1, 'old-1'), (2, 'old-2')]
            assert _leftover_staging_tables(pg_engine) == []

            # Cross-engine mid-publish RuntimeError + retry idempotency
            store = _FileTaskStateStore(tmp_path / 'xjoin_retry.json')
            orig_exec = PostgresBackend.execute_sql_to_table

            def _fail_publish(*args: Any, **kwargs: Any) -> Any:
                _ = (args, kwargs)
                raise RuntimeError('mid-publish boom')

            monkeypatch.setattr(PostgresBackend, 'execute_sql_to_table', _fail_publish)
            with pytest.raises(RuntimeError, match='mid-publish boom'):
                execute_cross_engine_materialization(
                    sql=_RQ_JOIN_SQL,
                    sources=_RQ_SOURCES,
                    destination=_RQ_DEST,
                    execution_engine=_MART_CONN,
                    mode=modes.Replace(truncate=False),
                    planner_policy=_RQ_POLICY,
                    source_schemas=_RQ_SCHEMAS,
                    endpoint_capabilities=_RQ_CAPS,
                    context=_make_ti_context(
                        store,
                        dag_id='rq_err_dag',
                        run_id='rq_err_run',
                        task_id='rq_err_task',
                        try_number=1,
                    ),
                    task_id='rq_err_task',
                    durable=True,
                )
            monkeypatch.setattr(PostgresBackend, 'execute_sql_to_table', orig_exec)
            assert _leftover_staging_tables(pg_engine) == []
            assert _rows(
                pg_engine,
                'SELECT customer_id, customer_name, total_amount '
                'FROM rq_mart.customer_totals ORDER BY customer_id',
            ) == [(99, 'InitialKeep', Decimal('12.34'))]

            execute_cross_engine_materialization(
                sql=_RQ_JOIN_SQL,
                sources=_RQ_SOURCES,
                destination=_RQ_DEST,
                execution_engine=_MART_CONN,
                mode=modes.Replace(truncate=False),
                planner_policy=_RQ_POLICY,
                source_schemas=_RQ_SCHEMAS,
                endpoint_capabilities=_RQ_CAPS,
                context=_make_ti_context(
                    store,
                    dag_id='rq_err_dag',
                    run_id='rq_err_run',
                    task_id='rq_err_task',
                    try_number=2,
                ),
                task_id='rq_err_task',
                durable=True,
            )
            assert _rows(
                pg_engine,
                'SELECT customer_id, customer_name, total_amount '
                'FROM rq_mart.customer_totals ORDER BY customer_id',
            ) == [(1, 'Alice', Decimal('75.00')), (2, 'Bob', Decimal('100.00'))]
            assert _leftover_staging_tables(pg_engine) == []
        finally:
            _drop_rq_schemas(pg_engine)

    def test_bq_to_pg_cleanup_failure_retry_preserves_foreign_object(
        self,
        pg_engine: Engine,
        pg_reset: Callable[[], None],
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        pg_reset()
        _exec(
            pg_engine,
            'CREATE TABLE public.rq_dst (id INT PRIMARY KEY, name TEXT NOT NULL)',
        )
        gcs_store = GenGCSStore()
        gcs_hook = GenGCSHook(gcs_store)
        _patch_all_gcs(monkeypatch, gcs_hook)
        client = CompositeBQClient(gcs_store)
        client.export_payload = b'id,name\n1,alpha\n2,beta\n'
        _patch_bq(monkeypatch, client)
        _patch_sensor(monkeypatch)
        _seed_bq_source(client)

        foreign_bq_pg = 'temp/bq_to_postgres/foreign_rq/data.csv'
        gcs_store.put('staging-bkt', foreign_bq_pg, b'foreign')
        foreign_gen = gcs_store.generation_of('staging-bkt', foreign_bq_pg)

        bq_pg_store = RichStore()
        op1 = _bq_to_pg_op(
            postgres_conn_id='postgres_default',
            gcp_conn_id='google_cloud_default',
            destination_table='public.rq_dst',
            export_format='csv',
            replace=False,
        )
        _, deferred_kwargs, payload = _defer_and_drain(
            op1, _context(bq_pg_store), client
        )
        real_cleanup = cmn.cleanup_gcs_owned

        def _fail_once(*args: Any, **kwargs: Any) -> None:
            _ = (args, kwargs)
            raise RuntimeError('rq cleanup failure')

        monkeypatch.setattr(cmn, 'cleanup_gcs_owned', _fail_once)
        fresh = _bq_to_pg_op(
            postgres_conn_id='postgres_default',
            gcp_conn_id='google_cloud_default',
            destination_table='public.rq_dst',
            export_format='csv',
            replace=False,
        )
        with pytest.raises(RuntimeError, match='rq cleanup failure'):
            fresh.execute_complete(
                _context(bq_pg_store), event=payload, **deferred_kwargs
            )
        monkeypatch.setattr(cmn, 'cleanup_gcs_owned', real_cleanup)

        retry = _bq_to_pg_op(
            postgres_conn_id='postgres_default',
            gcp_conn_id='google_cloud_default',
            destination_table='public.rq_dst',
            export_format='csv',
            replace=False,
        )
        assert retry.execute(_context(bq_pg_store, try_number=2)) == 'public.rq_dst'
        assert _rows(pg_engine, 'SELECT id, name FROM public.rq_dst ORDER BY id') == [
            (1, 'alpha'),
            (2, 'beta'),
        ]
        assert gcs_store.exists('staging-bkt', foreign_bq_pg)
        assert gcs_store.generation_of('staging-bkt', foreign_bq_pg) == foreign_gen
        assert _decode_checkpoint(bq_pg_store, TRANSFER_KEY)['phase'] == 'completed'

    def test_pg_to_bq_keyboard_interrupt_resumes_without_requery_or_duplicates(
        self,
        pg_engine: Engine,
        pg_reset: Callable[[], None],
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        pg_reset()
        _exec(
            pg_engine,
            'CREATE TABLE public.rq_src (id INT PRIMARY KEY, name TEXT NOT NULL)',
            "INSERT INTO public.rq_src VALUES (1, 'alpha'), (2, 'beta')",
        )
        gcs_store = GenGCSStore()
        gcs_hook = GenGCSHook(gcs_store)
        _patch_all_gcs(monkeypatch, gcs_hook)
        client = CompositeBQClient(gcs_store)
        _patch_bq(monkeypatch, client)
        _patch_sensor(monkeypatch)
        _seed_bq_source(
            client,
            table_id='test-project.analytics.rq_events',
            schema=[bq.SchemaField('id', 'INTEGER'), bq.SchemaField('name', 'STRING')],
        )
        client.table_rows['test-project.analytics.rq_events'] = []
        client.default_output_rows = 2

        foreign_obj = 'temp/postgres_to_bq/foreign_rq/data.csv'
        gcs_store.put('staging-bkt', foreign_obj, b'foreign')
        foreign_gen = gcs_store.generation_of('staging-bkt', foreign_obj)

        orig_load = client.load_table_from_uri

        def _kb_load(*args: Any, **kwargs: Any) -> Any:
            _ = (args, kwargs)
            raise KeyboardInterrupt('rq bq load interrupted')

        client.load_table_from_uri = _kb_load  # type: ignore[method-assign]
        pg_bq_store = RichStore()
        op2 = _pg_to_bq_op(
            postgres_conn_id='postgres_default',
            gcp_conn_id='google_cloud_default',
            source_project_dataset_table='public.rq_src',
            destination_project_dataset_table='test-project.analytics.rq_events',
            export_format='csv',
            write_disposition='WRITE_APPEND',
        )
        with pytest.raises(KeyboardInterrupt, match='rq bq load interrupted'):
            op2.execute(_context(pg_bq_store))
        client.load_table_from_uri = orig_load  # type: ignore[method-assign]
        assert _decode_checkpoint(pg_bq_store, TRANSFER_KEY)['metadata']['stage'] == (
            'pg_staged'
        )
        _exec(pg_engine, 'DROP TABLE public.rq_src')

        retry2 = _pg_to_bq_op(
            postgres_conn_id='postgres_default',
            gcp_conn_id='google_cloud_default',
            source_project_dataset_table='public.rq_src',
            destination_project_dataset_table='test-project.analytics.rq_events',
            export_format='csv',
            write_disposition='WRITE_APPEND',
        )
        _, _, deferred_kwargs2, rebuilt2 = _start_defer(
            retry2, _context(pg_bq_store, try_number=2), client
        )
        assert len(client.uri_loads) == 1
        payload2 = _drain(rebuilt2)
        assert len(client.table_rows['test-project.analytics.rq_events']) == 2
        fresh2 = _pg_to_bq_op(
            postgres_conn_id='postgres_default',
            gcp_conn_id='google_cloud_default',
            source_project_dataset_table='public.rq_src',
            destination_project_dataset_table='test-project.analytics.rq_events',
            export_format='csv',
            write_disposition='WRITE_APPEND',
        )
        assert (
            fresh2.execute_complete(
                _context(pg_bq_store, try_number=2),
                event=payload2,
                **deferred_kwargs2,
            )
            == 'test-project.analytics.rq_events'
        )
        assert gcs_store.exists('staging-bkt', foreign_obj)
        assert gcs_store.generation_of('staging-bkt', foreign_obj) == foreign_gen
        assert _decode_checkpoint(pg_bq_store, TRANSFER_KEY)['phase'] == 'completed'
