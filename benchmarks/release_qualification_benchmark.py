"""Reproducible release qualification performance benchmark for AirSQL #74.

Measures three primary comparable cross-engine join paths on live PostgreSQL 16
(``postgres:16-alpine`` via testcontainers) plus one supplementary streaming
copy path, executing every ``(path, repeat)`` inside a fresh Python subprocess
so Linux ``VmHWM`` and ``ru_maxrss`` measurements are strictly isolated per run.

Run with zero extra flags::

    unset DOCKER_DEFAULT_PLATFORM && uv run python benchmarks/release_qualification_benchmark.py
"""

from __future__ import annotations

import argparse
import hashlib
import io
import json
import os
import statistics
import subprocess
import sys
import tempfile
import time
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import TYPE_CHECKING, Any, cast

if __package__ in {None, ''}:
    sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from benchmarks._metrics import (
    collect_host_metadata,
    read_self_ru_maxrss_mib,
    read_self_vm_hwm_mib,
)

if TYPE_CHECKING:
    import builtins
    from collections.abc import Mapping, Sequence

    import psycopg

    from airsql.analysis.types import TableColumnsInput, TableIdentifier
    from airsql.planner.cross_engine_exec import CrossEngineExecutionResult

_DEFAULT_ORDERS_ROWS = 50_000
_DEFAULT_CUSTOMERS_ROWS = 5_000
_DEFAULT_CAMPAIGNS_ROWS = 50
_DEFAULT_REPEATS = 3
_DEFAULT_OUTPUT_JSON = Path('benchmarks/results/release_qualification.json')

_DOCKER_IMAGE = 'postgres:16-alpine'
_PG_INTERNAL_PORT = '5432'
_DEFAULT_REGION = 'us-central1'
_CRM_CONN = 'pg_crm'
_ORDERS_CONN = 'pg_orders'
_MART_CONN = 'pg_mart'
_DEFAULT_PG_CONN = 'postgres_default'
_FDW_SERVER = 'pg_fdw_srv'
_JOIN_DEST_NAME = 'mart.bench_join_out'
_STREAM_DEST_NAME = 'mart.bench_stream_out'
_GCS_BUCKET = 'airsql-bench-rq'
_GCS_STREAM_OBJECT = 'bench/orders_stream.csv'
_BOUNDED_LOCAL_MAX_ROWS = 200_000
_BENCH_BATCH_SIZE = 50_000
_EXPECTED_STAGED_CLEANUP_COUNT = 2
_RESULT_PREFIX = '__AIRSQL_BENCH_RESULT__='

_BYTES_PER_MIB = 1024.0 * 1024.0
_MS_PER_SECOND = 1000.0
_ROUND_MS = 3
_ROUND_MIB = 4
_ROUND_RATE = 2
_WORKER_TIMEOUT_SECONDS = 300

_PRIMARY_PATHS: tuple[str, ...] = ('native', 'staged', 'federated')
_ALL_PATHS: tuple[str, ...] = (*_PRIMARY_PATHS, 'staged_gcs_stream_copy')

_PATH_LABELS: dict[str, str] = {
    'native': 'same_engine_sql',
    'staged': 'cross_engine_staged_move',
    'federated': 'postgres_fdw_federated',
    'staged_gcs_stream_copy': 'streaming_pg_to_gcs_to_pg_copy',
}

_THROUGHPUT_BASES: dict[str, str] = {
    'native': 'engine_bytes_moved_mib / (worker_slot_ms / 1000); engine_bytes_moved = sum of pg_relation_size for source tables',
    'staged': 'bytes_moved_mib / (worker_slot_ms / 1000); bytes_moved = staged extract UTF-8 CSV wire bytes moved via worker',
    'federated': 'engine_bytes_moved_mib / (worker_slot_ms / 1000); engine_bytes_moved = projected UTF-8 CSV wire bytes read via postgres_fdw',
    'staged_gcs_stream_copy': 'bytes_moved_mib / (worker_slot_ms / 1000); bytes_moved = exact GCS stream CSV payload bytes',
}

_UNVERIFIED_LIVE_CLOUD_COMBINATIONS: tuple[str, ...] = (
    'BigQuery',
    'GCS',
    'BigQuery EXTERNAL_QUERY',
    'AlloyDB FDW',
    'BigQuery External/BigLake tables',
    'BigQuery Storage Read API',
    'Trino',
)

_BENCH_JOIN_SQL = """
SELECT
    c.customer_id,
    c.customer_name,
    c.segment,
    camp.campaign_name,
    COUNT(o.order_id) AS paid_order_count,
    SUM(o.amount) AS total_amount
FROM crm.customers AS c
INNER JOIN orders.orders AS o
    ON c.customer_id = o.customer_id
INNER JOIN mart.campaigns AS camp
    ON o.campaign_id = camp.campaign_id
WHERE o.status = 'paid'
GROUP BY c.customer_id, c.customer_name, c.segment, camp.campaign_name
""".strip()

_SOURCE_SCHEMAS: dict[str | TableIdentifier, TableColumnsInput | Mapping[str, Any]] = {
    'customers': {
        'customer_id': 'integer',
        'customer_name': 'text',
        'segment': 'text',
        'unused_blob': 'text',
    },
    'orders': {
        'order_id': 'integer',
        'customer_id': 'integer',
        'campaign_id': 'integer',
        'amount': 'numeric',
        'status': 'text',
        'created_at': 'timestamptz',
        'internal_note': 'text',
    },
    'campaigns': {
        'campaign_id': 'integer',
        'campaign_name': 'text',
    },
}

_ORDER_EXPORT_SQL = (
    'SELECT order_id, customer_id, campaign_id, amount, status, created_at, '
    'internal_note FROM orders.orders ORDER BY order_id'
)

_FDW_CUSTOMERS_WIRE_SQL = (
    'SELECT customer_id, customer_name, segment FROM fdw.customers'
)
_FDW_ORDERS_WIRE_SQL = "SELECT order_id, customer_id, campaign_id, amount FROM fdw.orders WHERE status = 'paid'"
_PROJECTED_CUSTOMERS_WIRE_SQL = (
    'SELECT customer_id, customer_name, segment FROM crm.customers'
)
_PROJECTED_ORDERS_WIRE_SQL = "SELECT order_id, customer_id, campaign_id, amount FROM orders.orders WHERE status = 'paid'"
_PROJECTED_CAMPAIGNS_WIRE_SQL = 'SELECT campaign_id, campaign_name FROM mart.campaigns'


class _BenchmarkError(RuntimeError):
    """Raised when a release qualification benchmark invariant fails."""


@dataclass(frozen=True, slots=True, kw_only=True)
class _DatasetSpec:
    orders_rows: int
    customers_rows: int
    campaigns_rows: int

    @property
    def join_input_rows(self) -> int:
        return self.customers_rows + self.orders_rows + self.campaigns_rows


class _InMemoryWriteStream(io.BytesIO):
    """Writable binary stream persisting bytes to an in-memory GCS store on close."""

    def __init__(self, store: _InMemoryGCSStore, bucket: str, obj: str) -> None:
        super().__init__()
        self._store = store
        self._bucket = bucket
        self._obj = obj
        self._persisted = False

    def close(self) -> None:
        if not self._persisted:
            self._store.put(self._bucket, self._obj, self.getvalue())
            self._persisted = True
        super().close()


class _InMemoryGCSStore:
    """In-memory object store backing the supplementary streaming GCS copy path."""

    def __init__(self) -> None:
        self.objects: dict[tuple[str, str], bytes] = {}

    def put(self, bucket: str, obj: str, data: bytes) -> None:
        self.objects[bucket, obj] = data

    def get(self, bucket: str, obj: str) -> bytes:
        key = (bucket, obj)
        if key not in self.objects:
            raise FileNotFoundError(f'gs://{bucket}/{obj} not found')
        return self.objects[key]

    def exists(self, bucket: str, obj: str) -> bool:
        return (bucket, obj) in self.objects

    def list_objects(self, bucket: str, prefix: str | None = None) -> list[str]:
        return sorted(
            obj
            for (bkt, obj) in self.objects
            if bkt == bucket and (prefix is None or obj.startswith(prefix))
        )

    def delete(self, bucket: str, obj: str) -> None:
        self.objects.pop((bucket, obj), None)


class _InMemoryBlob:
    """Minimal GCS blob supporting streaming open() and post-close reload()."""

    def __init__(self, store: _InMemoryGCSStore, bucket: str, obj: str) -> None:
        self._store = store
        self._bucket = bucket
        self._obj = obj
        self._generation: int | None = None

    @property
    def generation(self) -> int | None:
        return self._generation

    @property
    def size(self) -> int:
        return len(self._store.get(self._bucket, self._obj))

    def open(self, mode: str = 'rb', **kwargs: Any) -> io.IOBase:  # noqa: ANN401
        _ = kwargs
        if 'w' in mode:
            return _InMemoryWriteStream(self._store, self._bucket, self._obj)
        return io.BytesIO(self._store.get(self._bucket, self._obj))

    def upload_from_file(self, file_obj: io.IOBase, **kwargs: Any) -> None:  # noqa: ANN401
        _ = kwargs
        self._store.put(self._bucket, self._obj, file_obj.read())
        self._generation = 1

    def reload(self) -> None:
        _ = self._store.get(self._bucket, self._obj)
        self._generation = 1


class _InMemoryBucket:
    def __init__(self, store: _InMemoryGCSStore, bucket: str) -> None:
        self._store = store
        self._bucket = bucket

    def blob(self, obj: str) -> _InMemoryBlob:
        return _InMemoryBlob(self._store, self._bucket, obj)

    def get_blob(self, obj: str) -> _InMemoryBlob | None:
        if self._store.exists(self._bucket, obj):
            return _InMemoryBlob(self._store, self._bucket, obj)
        return None


class _InMemoryGCSClient:
    def __init__(self, store: _InMemoryGCSStore) -> None:
        self._store = store

    def bucket(self, bucket_name: str) -> _InMemoryBucket:
        return _InMemoryBucket(self._store, bucket_name)


class _InMemoryGCSHook:
    """In-memory GCSHook compatible with PostgresToGCSOperator & GCSToPostgresOperator."""

    def __init__(
        self,
        store: _InMemoryGCSStore,
        gcp_conn_id: str = 'google_cloud_default',
    ) -> None:
        self.gcp_conn_id = gcp_conn_id
        self.store = store

    def get_conn(self) -> _InMemoryGCSClient:
        return _InMemoryGCSClient(self.store)

    def download(
        self,
        bucket_name: str,
        object_name: str,
        filename: str | None = None,
    ) -> bytes | None:
        data = self.store.get(bucket_name, object_name)
        if filename is not None:
            Path(filename).write_bytes(data)
            return None
        return data

    def upload(
        self,
        bucket_name: str,
        object_name: str,
        filename: str | None = None,
        data: bytes | str | None = None,
        mime_type: str | None = None,
    ) -> None:
        _ = mime_type
        if data is not None:
            payload = data.encode('utf-8') if isinstance(data, str) else bytes(data)
            self.store.put(bucket_name, object_name, payload)
        elif filename is not None:
            self.store.put(bucket_name, object_name, Path(filename).read_bytes())
        else:
            raise ValueError('Either data or filename must be provided to upload()')

    def list(self, bucket_name: str, prefix: str | None = None) -> builtins.list[str]:
        return self.store.list_objects(bucket_name, prefix=prefix)

    def get_size(self, bucket_name: str, object_name: str) -> int:
        return len(self.store.get(bucket_name, object_name))

    def delete(self, bucket_name: str, object_name: str) -> None:
        self.store.delete(bucket_name, object_name)


def _validate_positive_int(name: str, value: int) -> None:
    if isinstance(value, bool) or value < 1:
        raise ValueError(f'{name} must be an integer >= 1, got {value!r}')


def _configure_airflow_conns(pg_url: str) -> None:
    for env_key in (
        'AIRFLOW_CONN_PG_CRM',
        'AIRFLOW_CONN_PG_ORDERS',
        'AIRFLOW_CONN_PG_MART',
        'AIRFLOW_CONN_POSTGRES_DEFAULT',
    ):
        os.environ[env_key] = pg_url


def _measure_copy_csv_bytes(conn: psycopg.Connection[Any], query_sql: str) -> int:
    total = 0
    copy_sql = f'COPY ({query_sql}) TO STDOUT (FORMAT csv)'
    with conn.cursor() as cur, cur.copy(cast('Any', copy_sql)) as copy_ctx:
        for chunk in copy_ctx:
            total += len(chunk)
    return total


def _count_leftover_staging_tables(conn: psycopg.Connection[Any]) -> list[str]:
    with conn.cursor() as cur:
        cur.execute(
            """
            SELECT n.nspname, c.relname
            FROM pg_class c
            JOIN pg_namespace n ON n.oid = c.relnamespace
            WHERE c.relname LIKE '_airsql_xjoin_%'
               OR c.relname LIKE '_airsql_xstg_%'
               OR c.relname LIKE '_airsql_stg_%'
            ORDER BY n.nspname, c.relname
            """
        )
        return [f'{row[0]}.{row[1]}' for row in cur.fetchall()]


def _relation_sizes(
    conn: psycopg.Connection[Any],
    qualified_name: str,
) -> tuple[int, int]:
    with conn.cursor() as cur:
        cur.execute(
            'SELECT pg_relation_size(%s::regclass), pg_total_relation_size(%s::regclass)',
            (qualified_name, qualified_name),
        )
        row = cur.fetchone()
    if row is None:
        raise _BenchmarkError(f'Missing relation metadata for {qualified_name}')
    return int(row[0]), int(row[1])


def _normalize_cell(value: object) -> object:
    if value is None or isinstance(value, (bool, int, float, str)):
        return value
    if isinstance(value, datetime):
        return value.astimezone(UTC).isoformat()
    return str(value)


def _checksum_table(
    conn: psycopg.Connection[Any],
    select_sql: str,
) -> tuple[int, str]:
    digest = hashlib.sha256()
    row_count = 0
    with conn.cursor() as cur:
        cur.execute(cast('Any', select_sql))
        while True:
            batch = cur.fetchmany(5_000)
            if not batch:
                break
            for row in batch:
                encoded = json.dumps(
                    [_normalize_cell(cell) for cell in row],
                    ensure_ascii=False,
                    separators=(',', ':'),
                )
                digest.update(encoded.encode('utf-8'))
                digest.update(b'\n')
                row_count += 1
    return row_count, digest.hexdigest()


def _seed_schemas_and_data(
    conn: psycopg.Connection[Any],
    spec: _DatasetSpec,
    *,
    dbname: str,
    username: str,
    password: str,
) -> None:
    from psycopg import sql as psql  # noqa: PLC0415

    with conn.cursor() as cur:
        for stmt in (
            'DROP SCHEMA IF EXISTS fdw CASCADE',
            'DROP SCHEMA IF EXISTS mart CASCADE',
            'DROP SCHEMA IF EXISTS orders CASCADE',
            'DROP SCHEMA IF EXISTS crm CASCADE',
            'CREATE SCHEMA crm',
            'CREATE SCHEMA orders',
            'CREATE SCHEMA mart',
            'CREATE SCHEMA fdw',
            """
            CREATE TABLE crm.customers (
                customer_id INTEGER PRIMARY KEY,
                customer_name TEXT NOT NULL,
                segment TEXT NOT NULL,
                unused_blob TEXT NOT NULL
            )
            """,
            """
            CREATE TABLE orders.orders (
                order_id INTEGER PRIMARY KEY,
                customer_id INTEGER NOT NULL,
                campaign_id INTEGER NOT NULL,
                amount NUMERIC(12, 2) NOT NULL,
                status TEXT NOT NULL,
                created_at TIMESTAMPTZ NOT NULL,
                internal_note TEXT NOT NULL
            )
            """,
            """
            CREATE TABLE mart.campaigns (
                campaign_id INTEGER PRIMARY KEY,
                campaign_name TEXT NOT NULL
            )
            """,
        ):
            cur.execute(stmt)
        cur.execute(
            """
            INSERT INTO crm.customers (customer_id, customer_name, segment, unused_blob)
            SELECT
                g.i,
                CASE (g.i %% 5)
                    WHEN 0 THEN 'São Paulo — café ☕ #' || g.i::text
                    WHEN 1 THEN '東京🚀 #' || g.i::text
                    WHEN 2 THEN 'Ñoño naïve résumé #' || g.i::text
                    WHEN 3 THEN 'O''Reilly & Co #' || g.i::text
                    ELSE 'Customer #' || g.i::text
                END,
                CASE (g.i %% 3)
                    WHEN 0 THEN 'enterprise'
                    WHEN 1 THEN 'mid_market'
                    ELSE 'smb'
                END,
                repeat('unused_customer_padding_', 6) || g.i::text
            FROM generate_series(1, %s) AS g(i)
            """,
            (spec.customers_rows,),
        )
        cur.execute(
            """
            INSERT INTO mart.campaigns (campaign_id, campaign_name)
            SELECT
                g.i,
                'campaign_' || lpad(g.i::text, 3, '0')
            FROM generate_series(1, %s) AS g(i)
            """,
            (spec.campaigns_rows,),
        )
        cur.execute(
            """
            INSERT INTO orders.orders (
                order_id,
                customer_id,
                campaign_id,
                amount,
                status,
                created_at,
                internal_note
            )
            SELECT
                g.i,
                ((g.i - 1) %% %s) + 1,
                ((g.i - 1) %% %s) + 1,
                (((g.i * 37) %% 100000) / 100.0 + 10.00)::numeric(12, 2),
                CASE WHEN (g.i %% 10) < 7 THEN 'paid' ELSE 'refunded' END,
                '2026-01-01T00:00:00+00:00'::timestamptz + ((g.i %% 86400) * INTERVAL '1 second'),
                repeat('internal_order_note_', 6) || g.i::text
            FROM generate_series(1, %s) AS g(i)
            """,
            (spec.customers_rows, spec.campaigns_rows, spec.orders_rows),
        )
        cur.execute('CREATE EXTENSION IF NOT EXISTS postgres_fdw')
        cur.execute(
            psql.SQL('DROP SERVER IF EXISTS {} CASCADE').format(
                psql.Identifier(_FDW_SERVER)
            )
        )
        cur.execute(
            psql.SQL(
                'CREATE SERVER {} FOREIGN DATA WRAPPER postgres_fdw '
                'OPTIONS (host {}, port {}, dbname {})'
            ).format(
                psql.Identifier(_FDW_SERVER),
                psql.Literal('127.0.0.1'),
                psql.Literal(_PG_INTERNAL_PORT),
                psql.Literal(dbname),
            )
        )
        cur.execute(
            psql.SQL(
                'CREATE USER MAPPING FOR {} SERVER {} OPTIONS (user {}, password {})'
            ).format(
                psql.Identifier(username),
                psql.Identifier(_FDW_SERVER),
                psql.Literal(username),
                psql.Literal(password),
            )
        )
        cur.execute(
            psql.SQL(
                """
                CREATE FOREIGN TABLE fdw.customers (
                    customer_id INTEGER,
                    customer_name TEXT,
                    segment TEXT,
                    unused_blob TEXT
                ) SERVER {} OPTIONS (schema_name 'crm', table_name 'customers')
                """
            ).format(psql.Identifier(_FDW_SERVER))
        )
        cur.execute(
            psql.SQL(
                """
                CREATE FOREIGN TABLE fdw.orders (
                    order_id INTEGER,
                    customer_id INTEGER,
                    campaign_id INTEGER,
                    amount NUMERIC(12, 2),
                    status TEXT,
                    created_at TIMESTAMPTZ,
                    internal_note TEXT
                ) SERVER {} OPTIONS (schema_name 'orders', table_name 'orders')
                """
            ).format(psql.Identifier(_FDW_SERVER))
        )
        cur.execute('ANALYZE crm.customers')
        cur.execute('ANALYZE orders.orders')
        cur.execute('ANALYZE mart.campaigns')
    conn.commit()


def _collect_dataset_metadata(
    conn: psycopg.Connection[Any],
    spec: _DatasetSpec,
) -> dict[str, Any]:
    tables: dict[str, dict[str, int]] = {}
    total_relation_bytes = 0
    total_with_indexes_bytes = 0
    for table_name, expected_rows in (
        ('crm.customers', spec.customers_rows),
        ('orders.orders', spec.orders_rows),
        ('mart.campaigns', spec.campaigns_rows),
    ):
        with conn.cursor() as cur:
            cur.execute(
                f'SELECT COUNT(*) FROM {table_name}'  # noqa: S608 - fixed allowlisted names
            )
            row = cur.fetchone()
        actual_rows = int(row[0]) if row is not None else 0
        if actual_rows != expected_rows:
            raise _BenchmarkError(
                f'Row count mismatch for {table_name}: expected {expected_rows}, got {actual_rows}'
            )
        rel_bytes, tot_bytes = _relation_sizes(conn, table_name)
        tables[table_name] = {
            'rows': actual_rows,
            'pg_relation_size_bytes': rel_bytes,
            'pg_total_relation_size_bytes': tot_bytes,
        }
        total_relation_bytes += rel_bytes
        total_with_indexes_bytes += tot_bytes

    proj_customers = _measure_copy_csv_bytes(conn, _PROJECTED_CUSTOMERS_WIRE_SQL)
    proj_orders = _measure_copy_csv_bytes(conn, _PROJECTED_ORDERS_WIRE_SQL)
    proj_campaigns = _measure_copy_csv_bytes(conn, _PROJECTED_CAMPAIGNS_WIRE_SQL)
    return {
        'customers_rows': spec.customers_rows,
        'orders_rows': spec.orders_rows,
        'campaigns_rows': spec.campaigns_rows,
        'join_input_rows': spec.join_input_rows,
        'tables': tables,
        'total_source_relation_bytes': total_relation_bytes,
        'total_source_total_relation_bytes': total_with_indexes_bytes,
        'projected_payload_csv_bytes': {
            'customers': proj_customers,
            'orders_paid': proj_orders,
            'campaigns': proj_campaigns,
            'total_remote': proj_customers + proj_orders,
            'total_all': proj_customers + proj_orders + proj_campaigns,
        },
    }


def _build_sources_and_dest() -> tuple[dict[str, Any], Any]:
    from airsql import Table  # noqa: PLC0415

    sources = {
        'customers': Table(
            conn_id=_CRM_CONN, table_name='crm.customers', db_type='postgres'
        ),
        'orders': Table(
            conn_id=_ORDERS_CONN, table_name='orders.orders', db_type='postgres'
        ),
        'campaigns': Table(
            conn_id=_MART_CONN, table_name='mart.campaigns', db_type='postgres'
        ),
    }
    dest = Table(conn_id=_MART_CONN, table_name=_JOIN_DEST_NAME, db_type='postgres')
    return sources, dest


def _verify_result_tables_and_checksum(
    conn: psycopg.Connection[Any],
    *,
    is_stream: bool,
) -> tuple[int, str]:
    if is_stream:
        select_sql = (
            'SELECT order_id, customer_id, campaign_id, amount, status, '
            'created_at, internal_note FROM mart.bench_stream_out ORDER BY order_id'
        )
    else:
        select_sql = (
            'SELECT customer_id, customer_name, segment, campaign_name, '
            'paid_order_count, total_amount FROM mart.bench_join_out '
            'ORDER BY customer_id, segment, campaign_name, customer_name'
        )
    return _checksum_table(conn, select_sql)


def _rate(numerator: float, elapsed_ms: float) -> float:
    if elapsed_ms <= 0:
        return 0.0
    return round(numerator / (elapsed_ms / _MS_PER_SECOND), _ROUND_RATE)


def _build_sample_record(  # noqa: PLR0913
    *,
    path_name: str,
    repeat: int,
    elapsed_ms: float,
    rows_input: int,
    rows_output: int,
    bytes_moved: int,
    bytes_moved_source: str,
    engine_bytes_moved: int,
    engine_bytes_moved_source: str,
    result_row_count: int,
    result_checksum_sha256: str,
    leftover_tables: list[str],
    extra: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    if leftover_tables:
        raise _BenchmarkError(
            f'Leftover staging tables detected after {path_name} repeat {repeat}: '
            f'{leftover_tables}'
        )
    vm_hwm = read_self_vm_hwm_mib()
    ru_maxrss = read_self_ru_maxrss_mib()
    bytes_moved_mib = bytes_moved / _BYTES_PER_MIB
    engine_bytes_moved_mib = engine_bytes_moved / _BYTES_PER_MIB
    basis_mib = (
        bytes_moved_mib
        if path_name in {'staged', 'staged_gcs_stream_copy'}
        else engine_bytes_moved_mib
    )
    record: dict[str, Any] = {
        'path': path_name,
        'path_label': _PATH_LABELS[path_name],
        'repeat': repeat,
        'worker_slot_ms': round(elapsed_ms, _ROUND_MS),
        'peak_rss_vm_hwm_mib': round(vm_hwm, _ROUND_MIB)
        if vm_hwm is not None
        else None,
        'peak_rss_ru_maxrss_mib': round(ru_maxrss, _ROUND_MIB),
        'rows_input': rows_input,
        'rows_output': rows_output,
        'throughput_input_rows_per_sec': _rate(float(rows_input), elapsed_ms),
        'throughput_output_rows_per_sec': _rate(float(rows_output), elapsed_ms),
        'bytes_moved': bytes_moved,
        'bytes_moved_mib': round(bytes_moved_mib, _ROUND_MIB),
        'bytes_moved_source': bytes_moved_source,
        'engine_bytes_moved': engine_bytes_moved,
        'engine_bytes_moved_mib': round(engine_bytes_moved_mib, _ROUND_MIB),
        'engine_bytes_moved_source': engine_bytes_moved_source,
        'throughput_mib_per_sec': _rate(basis_mib, elapsed_ms),
        'result_row_count': result_row_count,
        'result_checksum_sha256': result_checksum_sha256,
        'leftover_staging_tables': len(leftover_tables),
    }
    if extra is not None:
        record.update(extra)
    return record


def _run_native_worker(
    conn: psycopg.Connection[Any],
    spec: _DatasetSpec,
    repeat: int,
) -> dict[str, Any]:
    from airsql import Table, modes  # noqa: PLC0415
    from airsql.planner.capabilities import (  # noqa: PLC0415
        ConnectorCapabilities,
        EngineKind,
    )
    from airsql.planner.cross_engine_exec import (  # noqa: PLC0415
        execute_cross_engine_materialization,
    )
    from airsql.planner.policies import MovementMode, PlannerPolicy  # noqa: PLC0415

    sources = {
        'customers': Table(
            conn_id=_MART_CONN, table_name='crm.customers', db_type='postgres'
        ),
        'orders': Table(
            conn_id=_MART_CONN, table_name='orders.orders', db_type='postgres'
        ),
        'campaigns': Table(
            conn_id=_MART_CONN, table_name='mart.campaigns', db_type='postgres'
        ),
    }
    dest = Table(conn_id=_MART_CONN, table_name=_JOIN_DEST_NAME, db_type='postgres')
    caps = {
        _MART_CONN: ConnectorCapabilities(
            conn_id=_MART_CONN, engine=EngineKind.POSTGRES
        )
    }
    policy = PlannerPolicy(movement=MovementMode.ALLOW)

    with conn.cursor() as cur:
        cur.execute(f'DROP TABLE IF EXISTS {_JOIN_DEST_NAME}')
    conn.commit()

    t0 = time.perf_counter()
    result = execute_cross_engine_materialization(
        sql=_BENCH_JOIN_SQL,
        sources=sources,
        destination=dest,
        execution_engine=_MART_CONN,
        mode=modes.Replace(truncate=False),
        planner_policy=policy,
        source_schemas=_SOURCE_SCHEMAS,
        endpoint_capabilities=caps,
        batch_size=_BENCH_BATCH_SIZE,
        durable=False,
        task_id=f'rq_bench_native_{repeat}',
    )
    elapsed_ms = (time.perf_counter() - t0) * _MS_PER_SECOND

    _assert_native_plan(result)
    source_rel_bytes = sum(
        _relation_sizes(conn, tbl)[0]
        for tbl in ('crm.customers', 'orders.orders', 'mart.campaigns')
    )
    output_rel_bytes, _ = _relation_sizes(conn, _JOIN_DEST_NAME)
    row_count, checksum = _verify_result_tables_and_checksum(conn, is_stream=False)
    leftover = _count_leftover_staging_tables(conn)
    return _build_sample_record(
        path_name='native',
        repeat=repeat,
        elapsed_ms=elapsed_ms,
        rows_input=spec.join_input_rows,
        rows_output=row_count,
        bytes_moved=0,
        bytes_moved_source='worker_moves_zero_rows',
        engine_bytes_moved=source_rel_bytes,
        engine_bytes_moved_source='sum_source_pg_relation_size_bytes',
        result_row_count=row_count,
        result_checksum_sha256=checksum,
        leftover_tables=leftover,
        extra={
            'native_sources': list(result.native_sources),
            'staged_sources': [s.binding_name for s in result.staged_sources],
            'federated_sources': list(result.federated_sources),
            'output_relation_bytes': output_rel_bytes,
        },
    )


def _assert_native_plan(result: CrossEngineExecutionResult) -> None:
    if set(result.native_sources) != {'customers', 'orders', 'campaigns'}:
        raise _BenchmarkError(
            f'Expected all native sources in native path, got {result.native_sources}'
        )
    if result.staged_sources != ():
        raise _BenchmarkError(
            f'Expected zero staged sources in native path, got {result.staged_sources}'
        )
    if result.federated_sources != ():
        raise _BenchmarkError(
            f'Expected zero federated sources in native path, got {result.federated_sources}'
        )


def _run_staged_worker(
    conn: psycopg.Connection[Any],
    spec: _DatasetSpec,
    repeat: int,
) -> dict[str, Any]:
    from airsql import modes  # noqa: PLC0415
    from airsql.planner.capabilities import (  # noqa: PLC0415
        ConnectorCapabilities,
        EngineKind,
    )
    from airsql.planner.cross_engine_exec import (  # noqa: PLC0415
        execute_cross_engine_materialization,
    )
    from airsql.planner.policies import (  # noqa: PLC0415
        BoundedLocalPolicy,
        MovementMode,
        PlannerPolicy,
    )

    sources, dest = _build_sources_and_dest()
    caps = {
        _CRM_CONN: ConnectorCapabilities(conn_id=_CRM_CONN, engine=EngineKind.POSTGRES),
        _ORDERS_CONN: ConnectorCapabilities(
            conn_id=_ORDERS_CONN, engine=EngineKind.POSTGRES
        ),
        _MART_CONN: ConnectorCapabilities(
            conn_id=_MART_CONN, engine=EngineKind.POSTGRES
        ),
    }
    policy = PlannerPolicy(
        movement=MovementMode.ALLOW,
        allow_federation=False,
        allow_staging=False,
        bounded_local=BoundedLocalPolicy(
            enabled=True, max_rows=_BOUNDED_LOCAL_MAX_ROWS
        ),
    )

    with conn.cursor() as cur:
        cur.execute(f'DROP TABLE IF EXISTS {_JOIN_DEST_NAME}')
    conn.commit()

    t0 = time.perf_counter()
    result = execute_cross_engine_materialization(
        sql=_BENCH_JOIN_SQL,
        sources=sources,
        destination=dest,
        execution_engine=_MART_CONN,
        mode=modes.Replace(truncate=False),
        planner_policy=policy,
        source_schemas=_SOURCE_SCHEMAS,
        endpoint_capabilities=caps,
        batch_size=_BENCH_BATCH_SIZE,
        durable=False,
        task_id=f'rq_bench_staged_{repeat}',
    )
    elapsed_ms = (time.perf_counter() - t0) * _MS_PER_SECOND

    staged_names = {s.binding_name for s in result.staged_sources}
    if not {'customers', 'orders'}.issubset(staged_names):
        raise _BenchmarkError(
            f'Expected customers and orders in staged_sources, got {sorted(staged_names)}'
        )
    if len(result.cleaned_staging_tables) != _EXPECTED_STAGED_CLEANUP_COUNT:
        raise _BenchmarkError(
            'Expected exactly 2 cleaned staging tables, got '
            f'{len(result.cleaned_staging_tables)}: {result.cleaned_staging_tables}'
        )

    wire_by_source: dict[str, int] = {}
    spec_bytes_by_source: dict[str, int | None] = {}
    used_spec_bytes = True
    bytes_moved = 0
    for staged in result.staged_sources:
        wire_bytes = _measure_copy_csv_bytes(conn, staged.extract_sql)
        wire_by_source[staged.binding_name] = wire_bytes
        spec_bytes_by_source[staged.binding_name] = staged.bytes_staged
        if staged.bytes_staged is not None and staged.bytes_staged > 0:
            bytes_moved += staged.bytes_staged
        else:
            used_spec_bytes = False
            bytes_moved += wire_bytes

    if bytes_moved <= 0:
        raise _BenchmarkError(
            f'Expected non-zero staged bytes_moved, got {bytes_moved}'
        )

    bytes_source = (
        'staged_source_spec_bytes_staged'
        if used_spec_bytes
        else 'extract_sql_copy_csv_utf8_bytes'
    )
    row_count, checksum = _verify_result_tables_and_checksum(conn, is_stream=False)
    leftover = _count_leftover_staging_tables(conn)
    return _build_sample_record(
        path_name='staged',
        repeat=repeat,
        elapsed_ms=elapsed_ms,
        rows_input=spec.join_input_rows,
        rows_output=row_count,
        bytes_moved=bytes_moved,
        bytes_moved_source=bytes_source,
        engine_bytes_moved=0,
        engine_bytes_moved_source='worker_moves_staged_sources',
        result_row_count=row_count,
        result_checksum_sha256=checksum,
        leftover_tables=leftover,
        extra={
            'native_sources': list(result.native_sources),
            'staged_sources': [s.binding_name for s in result.staged_sources],
            'federated_sources': list(result.federated_sources),
            'cleaned_staging_tables_count': len(result.cleaned_staging_tables),
            'extract_wire_bytes_by_source': wire_by_source,
            'spec_bytes_staged_by_source': spec_bytes_by_source,
            'projected_columns_by_source': {
                s.binding_name: list(s.projected_columns) for s in result.staged_sources
            },
            'pushed_predicates_by_source': {
                s.binding_name: list(s.pushed_predicates) for s in result.staged_sources
            },
        },
    )


def _run_federated_worker(
    conn: psycopg.Connection[Any],
    spec: _DatasetSpec,
    repeat: int,
) -> dict[str, Any]:
    from airsql import modes  # noqa: PLC0415
    from airsql.backends.postgres import PostgresBackend  # noqa: PLC0415
    from airsql.planner.alloydb_fdw import ForeignTableMetadata  # noqa: PLC0415
    from airsql.planner.capabilities import (  # noqa: PLC0415
        ConnectorCapabilities,
        EngineKind,
        FederationMapping,
        FederationMechanism,
        FederationSourceType,
    )
    from airsql.planner.cross_engine_exec import (  # noqa: PLC0415
        execute_cross_engine_materialization,
    )
    from airsql.planner.policies import MovementMode, PlannerPolicy  # noqa: PLC0415

    sources, dest = _build_sources_and_dest()
    exec_caps = ConnectorCapabilities(
        conn_id=_MART_CONN, engine=EngineKind.ALLOYDB, region=_DEFAULT_REGION
    )
    endpoint_caps = {
        _CRM_CONN: ConnectorCapabilities(
            conn_id=_CRM_CONN, engine=EngineKind.POSTGRES, region=_DEFAULT_REGION
        ),
        _ORDERS_CONN: ConnectorCapabilities(
            conn_id=_ORDERS_CONN, engine=EngineKind.POSTGRES, region=_DEFAULT_REGION
        ),
        _MART_CONN: exec_caps,
    }
    fed_mappings = (
        FederationMapping(
            source_conn_id=_CRM_CONN,
            target_conn_id=_MART_CONN,
            federation_conn_id=_FDW_SERVER,
            mechanism=FederationMechanism.POSTGRES_FDW,
            region=_DEFAULT_REGION,
            approved=True,
            source_type=FederationSourceType.POSTGRES,
        ),
        FederationMapping(
            source_conn_id=_ORDERS_CONN,
            target_conn_id=_MART_CONN,
            federation_conn_id=_FDW_SERVER,
            mechanism=FederationMechanism.POSTGRES_FDW,
            region=_DEFAULT_REGION,
            approved=True,
            source_type=FederationSourceType.POSTGRES,
        ),
    )
    foreign_tables = {
        'customers': ForeignTableMetadata(
            foreign_table_name='fdw.customers',
            server_name=_FDW_SERVER,
            extension='postgres_fdw',
            remote_table='crm.customers',
            options={'schema_name': 'crm', 'table_name': 'customers'},
            location=_DEFAULT_REGION,
        ),
        'orders': ForeignTableMetadata(
            foreign_table_name='fdw.orders',
            server_name=_FDW_SERVER,
            extension='postgres_fdw',
            remote_table='orders.orders',
            options={'schema_name': 'orders', 'table_name': 'orders'},
            location=_DEFAULT_REGION,
        ),
    }
    policy = PlannerPolicy(movement=MovementMode.FEDERATED_ONLY, allow_federation=True)

    with conn.cursor() as cur:
        cur.execute(f'DROP TABLE IF EXISTS {_JOIN_DEST_NAME}')
    conn.commit()

    t0 = time.perf_counter()
    result = execute_cross_engine_materialization(
        sql=_BENCH_JOIN_SQL,
        sources=sources,
        destination=dest,
        execution_engine=exec_caps,
        mode=modes.Replace(truncate=False),
        planner_policy=policy,
        source_schemas=_SOURCE_SCHEMAS,
        endpoint_capabilities=endpoint_caps,
        federation_mappings=fed_mappings,
        alloydb_foreign_tables=foreign_tables,
        backend_resolver=PostgresBackend,
        batch_size=_BENCH_BATCH_SIZE,
        durable=False,
        task_id=f'rq_bench_federated_{repeat}',
    )
    elapsed_ms = (time.perf_counter() - t0) * _MS_PER_SECOND

    fed_names = set(result.federated_sources)
    if not {'customers', 'orders'}.issubset(fed_names):
        raise _BenchmarkError(
            f'Expected customers and orders in federated_sources, got {sorted(fed_names)}'
        )
    if result.staged_sources != ():
        raise _BenchmarkError(
            f'Expected zero staged sources in federated path, got {result.staged_sources}'
        )

    fdw_customers_bytes = _measure_copy_csv_bytes(conn, _FDW_CUSTOMERS_WIRE_SQL)
    fdw_orders_bytes = _measure_copy_csv_bytes(conn, _FDW_ORDERS_WIRE_SQL)
    row_count, checksum = _verify_result_tables_and_checksum(conn, is_stream=False)
    leftover = _count_leftover_staging_tables(conn)
    return _build_sample_record(
        path_name='federated',
        repeat=repeat,
        elapsed_ms=elapsed_ms,
        rows_input=spec.join_input_rows,
        rows_output=row_count,
        bytes_moved=0,
        bytes_moved_source='worker_moves_zero_rows',
        engine_bytes_moved=fdw_customers_bytes + fdw_orders_bytes,
        engine_bytes_moved_source='postgres_fdw_projected_copy_csv_utf8_bytes',
        result_row_count=row_count,
        result_checksum_sha256=checksum,
        leftover_tables=leftover,
        extra={
            'federation_scope': 'postgres_16_loopback_postgres_fdw',
            'native_sources': list(result.native_sources),
            'staged_sources': [s.binding_name for s in result.staged_sources],
            'federated_sources': list(result.federated_sources),
            'fdw_wire_bytes_by_source': {
                'customers': fdw_customers_bytes,
                'orders': fdw_orders_bytes,
            },
        },
    )


def _run_gcs_stream_copy_worker(
    conn: psycopg.Connection[Any],
    spec: _DatasetSpec,
    repeat: int,
) -> dict[str, Any]:
    from airsql.transfers import _common as cmn  # noqa: PLC0415
    from airsql.transfers import _pg_copy  # noqa: PLC0415
    from airsql.transfers.gcs_postgres import GCSToPostgresOperator  # noqa: PLC0415
    from airsql.transfers.postgres_gcs import PostgresToGCSOperator  # noqa: PLC0415

    with conn.cursor() as cur:
        cur.execute(f'DROP TABLE IF EXISTS {_STREAM_DEST_NAME}')
        cur.execute(f'CREATE TABLE {_STREAM_DEST_NAME} (LIKE orders.orders)')
    conn.commit()

    store = _InMemoryGCSStore()
    fake_hook = _InMemoryGCSHook(store)
    orig_cmn_hook = cmn.GCSHook
    orig_pg_copy_hook = _pg_copy.GCSHook
    orig_ntf = _pg_copy.tempfile.NamedTemporaryFile
    orig_mkstemp = tempfile.mkstemp

    def _fake_hook_factory(*_args: object, **_kwargs: object) -> _InMemoryGCSHook:
        return fake_hook

    def _forbid_temp(*_args: object, **_kwargs: object) -> Any:  # noqa: ANN401
        raise _BenchmarkError('Streaming copy must not create local temporary files')

    setattr(cmn, 'GCSHook', _fake_hook_factory)  # noqa: B010
    setattr(_pg_copy, 'GCSHook', _fake_hook_factory)  # noqa: B010
    setattr(_pg_copy.tempfile, 'NamedTemporaryFile', _forbid_temp)  # noqa: B010
    setattr(tempfile, 'mkstemp', _forbid_temp)  # noqa: B010
    try:
        t0 = time.perf_counter()
        PostgresToGCSOperator(
            task_id=f'rq_bench_stream_export_{repeat}',
            postgres_conn_id=_DEFAULT_PG_CONN,
            sql=_ORDER_EXPORT_SQL,
            bucket_name=_GCS_BUCKET,
            object_name=_GCS_STREAM_OBJECT,
            export_format='csv',
            use_temp_file=False,
        ).execute({})
        GCSToPostgresOperator(
            task_id=f'rq_bench_stream_load_{repeat}',
            target_table_name=_STREAM_DEST_NAME,
            bucket_name=_GCS_BUCKET,
            object_name=_GCS_STREAM_OBJECT,
            postgres_conn_id=_DEFAULT_PG_CONN,
        ).execute({})
        elapsed_ms = (time.perf_counter() - t0) * _MS_PER_SECOND
    finally:
        setattr(cmn, 'GCSHook', orig_cmn_hook)  # noqa: B010
        setattr(_pg_copy, 'GCSHook', orig_pg_copy_hook)  # noqa: B010
        setattr(_pg_copy.tempfile, 'NamedTemporaryFile', orig_ntf)  # noqa: B010
        setattr(tempfile, 'mkstemp', orig_mkstemp)  # noqa: B010

    stream_bytes = len(store.get(_GCS_BUCKET, _GCS_STREAM_OBJECT))
    row_count, checksum = _verify_result_tables_and_checksum(conn, is_stream=True)
    if row_count != spec.orders_rows:
        raise _BenchmarkError(
            f'Stream row count mismatch: expected {spec.orders_rows}, got {row_count}'
        )
    leftover = _count_leftover_staging_tables(conn)
    return _build_sample_record(
        path_name='staged_gcs_stream_copy',
        repeat=repeat,
        elapsed_ms=elapsed_ms,
        rows_input=spec.orders_rows,
        rows_output=row_count,
        bytes_moved=stream_bytes,
        bytes_moved_source='in_memory_gcs_stream_object_bytes',
        engine_bytes_moved=0,
        engine_bytes_moved_source='supplementary_copy_transfer',
        result_row_count=row_count,
        result_checksum_sha256=checksum,
        leftover_tables=leftover,
        extra={'temp_files_created': 0, 'stream_format': 'csv'},
    )


def _run_worker(args: argparse.Namespace) -> int:
    import psycopg  # noqa: PLC0415

    _configure_airflow_conns(args.pg_url)
    spec = _DatasetSpec(
        orders_rows=args.orders_rows,
        customers_rows=args.customers_rows,
        campaigns_rows=args.campaigns_rows,
    )
    runners = {
        'native': _run_native_worker,
        'staged': _run_staged_worker,
        'federated': _run_federated_worker,
        'staged_gcs_stream_copy': _run_gcs_stream_copy_worker,
    }
    runner = runners[args.path]
    with psycopg.connect(args.pg_url) as conn:
        sample = runner(conn, spec, args.repeat)
    sys.stdout.write(f'{_RESULT_PREFIX}{json.dumps(sample)}\n')
    sys.stdout.flush()
    return 0


def _invoke_worker_subprocess(
    *,
    path_name: str,
    pg_url: str,
    repeat: int,
    spec: _DatasetSpec,
) -> dict[str, Any]:
    cmd = [
        sys.executable,
        str(Path(__file__).resolve()),
        '--worker',
        '--path',
        path_name,
        '--pg-url',
        pg_url,
        '--repeat',
        str(repeat),
        '--orders-rows',
        str(spec.orders_rows),
        '--customers-rows',
        str(spec.customers_rows),
        '--campaigns-rows',
        str(spec.campaigns_rows),
    ]
    proc = subprocess.run(  # noqa: S603 - self-invocation with fixed flags
        cmd,
        capture_output=True,
        text=True,
        check=False,
        timeout=_WORKER_TIMEOUT_SECONDS,
    )
    if proc.returncode != 0:
        raise _BenchmarkError(
            f'Worker failed for path={path_name} repeat={repeat} '
            f'(exit={proc.returncode}): {proc.stderr[-2000:] or proc.stdout[-2000:]}'
        )
    for line in reversed(proc.stdout.splitlines()):
        if line.startswith(_RESULT_PREFIX):
            return cast('dict[str, Any]', json.loads(line.removeprefix(_RESULT_PREFIX)))
    raise _BenchmarkError(
        f'Worker produced no result marker for path={path_name} repeat={repeat}'
    )


def _summarize_path(
    path_name: str,
    samples: list[dict[str, Any]],
) -> dict[str, Any]:
    slot_values = [float(s['worker_slot_ms']) for s in samples]
    hwm_values = [
        float(s['peak_rss_vm_hwm_mib'])
        for s in samples
        if s['peak_rss_vm_hwm_mib'] is not None
    ]
    ru_values = [float(s['peak_rss_ru_maxrss_mib']) for s in samples]
    in_rates = [float(s['throughput_input_rows_per_sec']) for s in samples]
    out_rates = [float(s['throughput_output_rows_per_sec']) for s in samples]
    mib_rates = [float(s['throughput_mib_per_sec']) for s in samples]
    bytes_values = [int(s['bytes_moved']) for s in samples]
    engine_bytes_values = [int(s['engine_bytes_moved']) for s in samples]
    row_counts = {int(s['result_row_count']) for s in samples}
    checksums = {str(s['result_checksum_sha256']) for s in samples}
    if len(row_counts) != 1 or len(checksums) != 1:
        raise _BenchmarkError(
            f'Non-deterministic results across repeats for {path_name}: '
            f'row_counts={sorted(row_counts)}, checksums={sorted(checksums)}'
        )
    leftover_total = sum(int(s['leftover_staging_tables']) for s in samples)
    summary: dict[str, Any] = {
        'path_label': _PATH_LABELS[path_name],
        'comparable_group': (
            'primary_cross_engine_join'
            if path_name in _PRIMARY_PATHS
            else 'supplementary_streaming_copy'
        ),
        'throughput_basis': _THROUGHPUT_BASES[path_name],
        'repeats': len(samples),
        'worker_slot_ms': {
            'min': round(min(slot_values), _ROUND_MS),
            'median': round(statistics.median(slot_values), _ROUND_MS),
            'max': round(max(slot_values), _ROUND_MS),
        },
        'peak_rss_vm_hwm_mib': {
            'median': round(statistics.median(hwm_values), _ROUND_MIB)
            if hwm_values
            else None,
            'max': round(max(hwm_values), _ROUND_MIB) if hwm_values else None,
        },
        'peak_rss_ru_maxrss_mib': {
            'median': round(statistics.median(ru_values), _ROUND_MIB),
            'max': round(max(ru_values), _ROUND_MIB),
        },
        'rows_input': int(samples[0]['rows_input']),
        'rows_output': int(samples[0]['rows_output']),
        'throughput_input_rows_per_sec_median': round(
            statistics.median(in_rates), _ROUND_RATE
        ),
        'throughput_output_rows_per_sec_median': round(
            statistics.median(out_rates), _ROUND_RATE
        ),
        'bytes_moved': int(statistics.median(bytes_values)),
        'bytes_moved_mib': round(
            statistics.median(bytes_values) / _BYTES_PER_MIB, _ROUND_MIB
        ),
        'bytes_moved_source': samples[0]['bytes_moved_source'],
        'engine_bytes_moved': int(statistics.median(engine_bytes_values)),
        'engine_bytes_moved_mib': round(
            statistics.median(engine_bytes_values) / _BYTES_PER_MIB, _ROUND_MIB
        ),
        'engine_bytes_moved_source': samples[0]['engine_bytes_moved_source'],
        'throughput_mib_per_sec_median': round(
            statistics.median(mib_rates), _ROUND_RATE
        ),
        'result_row_count': next(iter(row_counts)),
        'result_checksum_sha256': next(iter(checksums)),
        'leftover_staging_tables': leftover_total,
        'samples': samples,
    }
    if path_name == 'federated':
        summary['federation_scope'] = 'postgres_16_loopback_postgres_fdw'
    return summary


def _verify_primary_parity(summaries: Mapping[str, Mapping[str, Any]]) -> bool:
    signatures = {
        path_name: (
            summaries[path_name]['result_row_count'],
            summaries[path_name]['result_checksum_sha256'],
        )
        for path_name in _PRIMARY_PATHS
    }
    unique_sigs = set(signatures.values())
    if len(unique_sigs) != 1:
        raise _BenchmarkError(f'Primary path result parity failed: {signatures}')
    return True


def _render_summary_table(report: Mapping[str, Any]) -> str:
    lines = [
        'AirSQL #74 Release Qualification Benchmark',
        f'PG: {report["postgres_server_version"]}',
        f'Parity verified: {report["parity_verified"]}',
        '',
        '| Path | Slot median (ms) | VmHWM max (MiB) | In rows/s | Bytes moved (MiB) | Engine bytes (MiB) | MiB/s | Leftover |',
        '| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |',
    ]
    for path_name in _ALL_PATHS:
        s = report['paths'][path_name]
        lines.append(
            f'| {path_name} '
            f'| {s["worker_slot_ms"]["median"]:.3f} '
            f'| {s["peak_rss_vm_hwm_mib"]["max"]} '
            f'| {s["throughput_input_rows_per_sec_median"]:.2f} '
            f'| {s["bytes_moved_mib"]:.4f} '
            f'| {s["engine_bytes_moved_mib"]:.4f} '
            f'| {s["throughput_mib_per_sec_median"]:.2f} '
            f'| {s["leftover_staging_tables"]} |'
        )
    lines.append('')
    return '\n'.join(lines)


def _run_parent(args: argparse.Namespace) -> int:
    import psycopg  # noqa: PLC0415
    from testcontainers.community.postgres import PostgresContainer  # noqa: PLC0415

    _validate_positive_int('orders_rows', args.orders_rows)
    _validate_positive_int('customers_rows', args.customers_rows)
    _validate_positive_int('campaigns_rows', args.campaigns_rows)
    _validate_positive_int('repeats', args.repeats)

    spec = _DatasetSpec(
        orders_rows=args.orders_rows,
        customers_rows=args.customers_rows,
        campaigns_rows=args.campaigns_rows,
    )
    with PostgresContainer(_DOCKER_IMAGE) as container:
        pg_url = container.get_connection_url().replace('+psycopg2', '')
        dbname = container.dbname
        username = container.username
        password = container.password
        with psycopg.connect(pg_url) as conn:
            with conn.cursor() as cur:
                cur.execute('SELECT version()')
                ver_row = cur.fetchone()
            pg_version = str(ver_row[0]) if ver_row is not None else 'unknown'
            _seed_schemas_and_data(
                conn,
                spec,
                dbname=dbname,
                username=username,
                password=password,
            )
            dataset_meta = _collect_dataset_metadata(conn, spec)

        summaries: dict[str, dict[str, Any]] = {}
        for path_name in _ALL_PATHS:
            samples = [
                _invoke_worker_subprocess(
                    path_name=path_name,
                    pg_url=pg_url,
                    repeat=rep,
                    spec=spec,
                )
                for rep in range(1, args.repeats + 1)
            ]
            summaries[path_name] = _summarize_path(path_name, samples)

    parity_verified = _verify_primary_parity(summaries)
    leftover_total = sum(int(s['leftover_staging_tables']) for s in summaries.values())
    if leftover_total != 0:
        raise _BenchmarkError(f'Non-zero leftover staging tables: {leftover_total}')

    report: dict[str, Any] = {
        'benchmark': 'airsql_release_qualification_74',
        'timestamp_utc': datetime.now(UTC).isoformat(),
        'environment_mode': 'live_postgres_16_docker',
        'docker_image': _DOCKER_IMAGE,
        'postgres_server_version': pg_version,
        'host': collect_host_metadata(),
        'cli_params': {
            'orders_rows': spec.orders_rows,
            'customers_rows': spec.customers_rows,
            'campaigns_rows': spec.campaigns_rows,
            'repeats': args.repeats,
            'output_json': str(args.output_json),
        },
        'dataset': dataset_meta,
        'parity_verified': parity_verified,
        'leftover_staging_tables': leftover_total,
        'paths': summaries,
        'unverified_live_cloud_combinations': list(_UNVERIFIED_LIVE_CLOUD_COMBINATIONS),
    }

    args.output_json.parent.mkdir(parents=True, exist_ok=True)
    args.output_json.write_text(
        json.dumps(report, indent=2, sort_keys=False) + '\n',
        encoding='utf-8',
    )
    sys.stdout.write(_render_summary_table(report))
    return 0


def _parse_args(argv: Sequence[str] | None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description='Run AirSQL #74 release qualification benchmark on live PostgreSQL 16.',
    )
    parser.add_argument(
        '--orders-rows',
        type=int,
        default=_DEFAULT_ORDERS_ROWS,
        help=f'Number of orders rows (default: {_DEFAULT_ORDERS_ROWS}).',
    )
    parser.add_argument(
        '--customers-rows',
        type=int,
        default=_DEFAULT_CUSTOMERS_ROWS,
        help=f'Number of customers rows (default: {_DEFAULT_CUSTOMERS_ROWS}).',
    )
    parser.add_argument(
        '--campaigns-rows',
        type=int,
        default=_DEFAULT_CAMPAIGNS_ROWS,
        help=f'Number of campaigns rows (default: {_DEFAULT_CAMPAIGNS_ROWS}).',
    )
    parser.add_argument(
        '--repeats',
        type=int,
        default=_DEFAULT_REPEATS,
        help=f'Number of repeats per path (default: {_DEFAULT_REPEATS}).',
    )
    parser.add_argument(
        '--output-json',
        type=Path,
        default=_DEFAULT_OUTPUT_JSON,
        help=f'Output JSON report path (default: {_DEFAULT_OUTPUT_JSON}).',
    )
    parser.add_argument(
        '--worker',
        action='store_true',
        help='Internal subprocess mode executing one (path, repeat).',
    )
    parser.add_argument(
        '--path',
        choices=_ALL_PATHS,
        default=None,
        help='Internal worker path selector.',
    )
    parser.add_argument(
        '--pg-url',
        type=str,
        default=None,
        help='Internal worker PostgreSQL connection URL.',
    )
    parser.add_argument(
        '--repeat',
        type=int,
        default=1,
        help='Internal worker repeat index.',
    )
    return parser.parse_args(argv)


def main(argv: Sequence[str] | None = None) -> int:
    """CLI entry point for the release qualification benchmark."""
    args = _parse_args(argv)
    if args.worker:
        if args.path is None or args.pg_url is None:
            raise ValueError('--worker requires both --path and --pg-url')
        return _run_worker(args)
    return _run_parent(args)


__all__ = ['main']

if __name__ == '__main__':
    raise SystemExit(main())
