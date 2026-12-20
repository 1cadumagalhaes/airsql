"""Shared pytest fixtures and lightweight in-memory fakes for AirSQL unit tests."""

from __future__ import annotations

import io
from contextlib import contextmanager
from pathlib import Path
from types import SimpleNamespace
from typing import TYPE_CHECKING, Any

import pandas as pd
import pytest
from airflow.sdk.bases.hook import BaseHook
from google.api_core.exceptions import Conflict, NotFound
from google.cloud import bigquery as bq
from psycopg.sql import Composable

from airsql.table import Table

if TYPE_CHECKING:
    import builtins
    from collections.abc import Generator


class FakeCopy:
    """In-memory psycopg3 Copy context manager supporting read() and write()."""

    def __init__(
        self,
        *,
        read_chunks: list[bytes] | None = None,
        on_close: Any = None,
    ) -> None:
        self._chunks = list(read_chunks or [])
        self.written = bytearray()
        self._on_close = on_close

    def __enter__(self) -> FakeCopy:
        return self

    def __exit__(self, *args: object) -> None:
        if self._on_close is not None:
            self._on_close(bytes(self.written))

    def write(self, data: bytes | bytearray | memoryview) -> None:
        self.written.extend(data)

    def read(self) -> bytes:
        return self._chunks.pop(0) if self._chunks else b''


class FakeCursor:
    """In-memory psycopg3 cursor recording executed SQL, params, and COPY payloads."""

    def __init__(self, conn: FakePGConn) -> None:
        self.conn = conn
        self.description: list[Any] | None = None
        self.rowcount: int = 0
        self.itersize: int = 1
        self.arraysize: int = 1
        self._rows: list[tuple[Any, ...]] = []
        self._idx = 0

    def __enter__(self) -> FakeCursor:
        return self

    def __exit__(self, *args: object) -> None:
        return None

    @staticmethod
    def _to_sql(stmt: Any) -> str:
        return stmt.as_string(None) if isinstance(stmt, Composable) else str(stmt)

    def execute(self, stmt: Any, params: Any = None) -> None:
        sql_text = self._to_sql(stmt)
        self.conn.executed.append((sql_text, params))
        handler = self.conn.query_handler
        if handler is not None:
            res = handler(sql_text, params)
            if isinstance(res, dict):
                self.description = res.get('description')
                self._rows = list(res.get('rows', []))
                self.rowcount = res.get('rowcount', len(self._rows))
                self._idx = 0
                return
        self.description = None
        self._rows = []
        self.rowcount = self.conn.default_rowcount
        self._idx = 0

    def fetchall(self) -> list[tuple[Any, ...]]:
        rows = self._rows[self._idx :]
        self._idx = len(self._rows)
        return rows

    def fetchmany(self, size: int = 0) -> list[tuple[Any, ...]]:
        n = size or self.arraysize
        rows = self._rows[self._idx : self._idx + n]
        self._idx += len(rows)
        return rows

    def fetchone(self) -> tuple[Any, ...] | None:
        if self._idx >= len(self._rows):
            return None
        row = self._rows[self._idx]
        self._idx += 1
        return row

    def copy(self, stmt: Any) -> FakeCopy:
        sql_text = self._to_sql(stmt)
        self.conn.copy_statements.append(sql_text)
        if 'TO STDOUT' in sql_text:
            chunks = list(self.conn.copy_out_chunks)
            self.rowcount = self.conn.copy_out_rowcount
            return FakeCopy(read_chunks=chunks)
        self.rowcount = self.conn.copy_in_rowcount
        return FakeCopy(on_close=self.conn.copy_in_data.append)


class FakePGConn:
    """In-memory psycopg3 connection recording commits, rollbacks, queries, and COPYs."""

    def __init__(self, query_handler: Any = None) -> None:
        self.query_handler = query_handler
        self.executed: list[tuple[str, Any]] = []
        self.copy_statements: list[str] = []
        self.copy_in_data: list[bytes] = []
        self.copy_out_chunks: list[bytes] = []
        self.copy_out_rowcount: int = 0
        self.copy_in_rowcount: int = -1
        self.default_rowcount: int = 0
        self.commits = 0
        self.rollbacks = 0
        self.closes = 0

    def __enter__(self) -> FakePGConn:
        return self

    def __exit__(self, *args: object) -> None:
        return None

    def cursor(self) -> FakeCursor:
        return FakeCursor(self)

    def commit(self) -> None:
        self.commits += 1

    def rollback(self) -> None:
        self.rollbacks += 1

    def close(self) -> None:
        self.closes += 1


class FakePostgresHook:
    """Lightweight PostgresHook replacement backed by FakePGConn."""

    def __init__(
        self,
        postgres_conn_id: str = 'postgres_default',
        conn: FakePGConn | None = None,
    ) -> None:
        self.postgres_conn_id = postgres_conn_id
        self.conn = conn or FakePGConn()

    def get_conn(self) -> FakePGConn:
        return self.conn


class FakeBQResult:
    """Result object returned by FakeBQJob.result()."""

    def __init__(
        self,
        rows: list[tuple[Any, ...]] | None = None,
        df: pd.DataFrame | None = None,
    ) -> None:
        self._rows = list(rows or [])
        self._df = df if df is not None else pd.DataFrame()

    def __iter__(self) -> Any:
        return iter(self._rows)

    def to_dataframe(self) -> pd.DataFrame:
        return self._df.copy()


class FakeBQJob:
    """In-memory BigQuery QueryJob / LoadJob."""

    def __init__(
        self,
        *,
        rows: list[tuple[Any, ...]] | None = None,
        df: pd.DataFrame | None = None,
        schema: list[bq.SchemaField] | None = None,
        total_bytes_processed: int = 1024,
        num_dml_affected_rows: int | None = None,
        error: Exception | None = None,
    ) -> None:
        self.schema = schema or []
        self.total_bytes_processed = total_bytes_processed
        self.num_dml_affected_rows = num_dml_affected_rows
        self._result = FakeBQResult(rows=rows, df=df)
        self._error = error

    def result(
        self, timeout: float | None = None, *, max_results: int | None = None
    ) -> FakeBQResult:
        _ = (timeout, max_results)
        if self._error is not None:
            raise self._error
        return self._result


def _arrow_type_to_bq_type(pa: Any, arrow_type: Any) -> str:
    types = pa.types
    for check, bq_type in (
        (types.is_boolean, 'BOOL'),
        (types.is_integer, 'INT64'),
        (types.is_floating, 'FLOAT64'),
        (types.is_decimal, 'NUMERIC'),
        (types.is_date, 'DATE'),
        (types.is_time, 'TIME'),
        (types.is_binary, 'BYTES'),
    ):
        if check(arrow_type):
            return bq_type
    if types.is_timestamp(arrow_type):
        return 'TIMESTAMP' if arrow_type.tz else 'DATETIME'
    return 'STRING'


class FakeBQClient:
    """In-memory BigQuery client recording queries, loads, datasets, and deletes."""

    def __init__(self, project: str = 'test-project') -> None:
        self.project = project
        self.queries: list[tuple[str, Any, str | None]] = []
        self.loads: list[tuple[pd.DataFrame, str, Any, str | None]] = []
        self.file_loads: list[Any] = []
        self.copies: list[Any] = []
        self.created_datasets: list[bq.Dataset] = []
        self.created_tables: list[bq.Table] = []
        self.deleted_tables: list[str] = []
        self.tables: dict[str, bq.Table] = {}
        self._table_rows: dict[str, list[tuple[Any, ...]]] = {}
        self.query_handler: Any = None
        self.default_rows: list[tuple[Any, ...]] = []
        self.default_df: pd.DataFrame = pd.DataFrame()
        self.default_schema: list[bq.SchemaField] = []
        self._creation_seq: int = 0

    def query(
        self,
        sql: str,
        job_config: Any = None,
        location: str | None = None,
        project: str | None = None,
    ) -> FakeBQJob:
        _ = project
        self.queries.append((sql, job_config, location))
        if self.query_handler is not None:
            res = self.query_handler(sql, job_config, location)
            if isinstance(res, FakeBQJob):
                return res
        return FakeBQJob(
            rows=self.default_rows,
            df=self.default_df,
            schema=self.default_schema,
        )

    def load_table_from_dataframe(
        self,
        df: pd.DataFrame,
        table_id: str,
        job_config: Any = None,
        location: str | None = None,
    ) -> FakeBQJob:
        self.loads.append((df.copy(), table_id, job_config, location))
        return FakeBQJob()

    def _store_parquet_load(self, key: str, raw: bytes, disp: str) -> Any:
        import pyarrow as pa  # noqa: PLC0415
        import pyarrow.parquet as pq  # noqa: PLC0415

        arrow_tbl = pq.read_table(io.BytesIO(raw))
        fields = [
            bq.SchemaField(f.name, _arrow_type_to_bq_type(pa, f.type))
            for f in arrow_tbl.schema
        ]
        cols = arrow_tbl.schema.names
        new_rows = [tuple(row[c] for c in cols) for row in arrow_tbl.to_pylist()]
        rows = (
            [*self._table_rows[key], *new_rows]
            if disp == 'WRITE_APPEND' and key in self._table_rows
            else new_rows
        )
        self._table_rows[key] = rows
        tbl = bq.Table(key, schema=fields)
        tbl._properties['numRows'] = str(len(rows))
        self._creation_seq += 1
        tbl._properties.setdefault(
            'creationTime', str(1700000000000 + self._creation_seq)
        )
        self.tables[key] = tbl
        return arrow_tbl

    def load_table_from_file(
        self,
        file_obj: Any,
        destination: str,
        job_config: Any = None,
        location: str | None = None,
    ) -> FakeBQJob:
        key = str(destination)
        raw = file_obj.read()
        disp = str(getattr(job_config, 'write_disposition', '') or '').upper()
        if disp == 'WRITE_EMPTY' and key in self.tables:
            raise Conflict(f'Table {key} already exists')
        src_fmt = str(getattr(job_config, 'source_format', '') or '').upper()
        payload = (
            self._store_parquet_load(key, raw, disp) if src_fmt == 'PARQUET' else raw
        )
        self.file_loads.append((payload, destination, job_config, location))
        return FakeBQJob(total_bytes_processed=len(raw))

    def copy_table(
        self,
        sources: Any,
        destination: Any,
        job_config: Any = None,
        location: str | None = None,
    ) -> FakeBQJob:
        src_key = str(sources)
        dst_key = str(destination)
        self.copies.append((src_key, dst_key, job_config, location))
        disp = str(getattr(job_config, 'write_disposition', '') or '').upper()
        if disp == 'WRITE_EMPTY' and dst_key in self.tables:
            raise Conflict(f'Table {dst_key} already exists')
        src_tbl = self.tables.get(src_key)
        dst_tbl = bq.Table(dst_key, schema=list(src_tbl.schema) if src_tbl else None)
        if src_tbl is not None:
            dst_tbl._properties['numRows'] = src_tbl._properties.get('numRows', '0')
        else:
            dst_tbl._properties['numRows'] = '0'
        self._creation_seq += 1
        dst_tbl._properties.setdefault(
            'creationTime', str(1700000000000 + self._creation_seq)
        )
        self.tables[dst_key] = dst_tbl
        if src_key in self._table_rows:
            if disp == 'WRITE_APPEND' and dst_key in self._table_rows:
                self._table_rows[dst_key] = [
                    *self._table_rows[dst_key],
                    *self._table_rows[src_key],
                ]
            else:
                self._table_rows[dst_key] = list(self._table_rows[src_key])
        return FakeBQJob(total_bytes_processed=0)

    def get_table(self, table_ref: Any) -> bq.Table:
        key = str(table_ref)
        if key in self.tables:
            return self.tables[key]
        raise NotFound(f'Table {key} not found')

    def dataset(
        self, dataset_id: str, project: str | None = None
    ) -> bq.DatasetReference:
        return bq.DatasetReference(project or self.project, dataset_id)

    def create_dataset(self, ds: bq.Dataset, exists_ok: bool = True) -> bq.Dataset:
        _ = exists_ok
        self.created_datasets.append(ds)
        return ds

    def create_table(self, tbl: bq.Table, exists_ok: bool = True) -> bq.Table:
        key = f'{tbl.project}.{tbl.dataset_id}.{tbl.table_id}'
        if not exists_ok and key in self.tables:
            raise Conflict(f'Table {key} already exists')
        self._creation_seq += 1
        tbl._properties.setdefault(
            'creationTime', str(1700000000000 + self._creation_seq)
        )
        tbl._properties.setdefault('numRows', '0')
        self.created_tables.append(tbl)
        self.tables[key] = tbl
        return tbl

    def delete_table(self, table_id: str, not_found_ok: bool = True) -> None:
        self.deleted_tables.append(table_id)
        if table_id not in self.tables and not not_found_ok:
            raise NotFound(f'Table {table_id} not found')
        self.tables.pop(table_id, None)
        self._table_rows.pop(table_id, None)


class FakeBigQueryHook:
    """Lightweight BigQueryHook replacement backed by FakeBQClient."""

    def __init__(
        self,
        gcp_conn_id: str = 'google_cloud_default',
        project_id: str = 'test-project',
        location: str = 'us-central1',
        client: FakeBQClient | None = None,
    ) -> None:
        self.gcp_conn_id = gcp_conn_id
        self.project_id = project_id
        self.location = location
        self.client = client or FakeBQClient(project=project_id)

    def get_client(
        self, project_id: str | None = None, location: str | None = None
    ) -> FakeBQClient:
        _ = (project_id, location)
        return self.client


class _GCSStream(io.BytesIO):
    """BytesIO that flushes written bytes back into FakeGCSHook's store on close."""

    def __init__(
        self,
        store: dict[tuple[str, str], bytes],
        key: tuple[str, str],
        mode: str,
    ) -> None:
        initial = store.get(key, b'') if 'r' in mode else b''
        super().__init__(initial)
        self._store = store
        self._key = key
        self._mode = mode

    def close(self) -> None:
        if 'w' in self._mode:
            self._store[self._key] = self.getvalue()
        super().close()


class FakeGCSBlob:
    """In-memory GCS blob."""

    def __init__(self, store: dict[tuple[str, str], bytes], bkt: str, obj: str) -> None:
        self._store = store
        self._bkt = bkt
        self._obj = obj

    @property
    def size(self) -> int:
        return len(self._store.get((self._bkt, self._obj), b''))

    def open(self, mode: str = 'rb') -> io.IOBase:
        if 'r' in mode and (self._bkt, self._obj) not in self._store:
            raise FileNotFoundError(f'gs://{self._bkt}/{self._obj}')
        return _GCSStream(self._store, (self._bkt, self._obj), mode)


class FakeGCSBucket:
    """In-memory GCS bucket."""

    def __init__(self, store: dict[tuple[str, str], bytes], name: str) -> None:
        self._store = store
        self.name = name

    def blob(self, obj: str) -> FakeGCSBlob:
        return FakeGCSBlob(self._store, self.name, obj)

    def get_blob(self, obj: str) -> FakeGCSBlob | None:
        if (self.name, obj) not in self._store:
            return None
        return FakeGCSBlob(self._store, self.name, obj)


class FakeGCSConn:
    """In-memory google.cloud.storage.Client stand-in."""

    def __init__(self, store: dict[tuple[str, str], bytes]) -> None:
        self._store = store

    def bucket(self, name: str) -> FakeGCSBucket:
        return FakeGCSBucket(self._store, name)


class FakeGCSHook:
    """In-memory GCSHook replacement supporting streaming, upload, download, list, delete."""

    def __init__(self, gcp_conn_id: str = 'google_cloud_default') -> None:
        self.gcp_conn_id = gcp_conn_id
        self.store: dict[tuple[str, str], bytes] = {}
        self.deleted: list[tuple[str, str]] = []
        self.uploads: list[tuple[str, str, str]] = []

    def get_conn(self) -> FakeGCSConn:
        return FakeGCSConn(self.store)

    def list(self, bucket_name: str, prefix: str = '') -> builtins.list[str]:
        return sorted(
            obj
            for (bkt, obj) in self.store
            if bkt == bucket_name and obj.startswith(prefix)
        )

    def get_size(self, bucket_name: str, object_name: str) -> int:
        return len(self.store.get((bucket_name, object_name), b''))

    def upload(
        self,
        bucket_name: str,
        object_name: str,
        filename: str | None = None,
        data: bytes | str | None = None,
        mime_type: str = '',
    ) -> None:
        self.uploads.append((bucket_name, object_name, mime_type))
        if data is not None:
            raw = data.encode('utf-8') if isinstance(data, str) else data
        elif filename is not None:
            raw = Path(filename).read_bytes()
        else:
            raw = b''
        self.store[(bucket_name, object_name)] = raw

    def download(
        self, bucket_name: str, object_name: str, filename: str | None = None
    ) -> bytes:
        raw = self.store[(bucket_name, object_name)]
        if filename is not None:
            Path(filename).write_bytes(raw)
        return raw

    def delete(self, bucket_name: str, object_name: str) -> None:
        self.deleted.append((bucket_name, object_name))
        self.store.pop((bucket_name, object_name), None)


@pytest.fixture
def conn_registry(monkeypatch: pytest.MonkeyPatch) -> dict[str, str]:
    """Map Airflow conn_id -> conn_type via BaseHook.get_connection."""
    mapping = {
        'postgres_conn': 'postgres',
        'postgres_default': 'postgres',
        'pg_src': 'postgresql',
        'pg_dst': 'postgres',
        'bigquery_conn': 'bigquery',
        'gcp_conn': 'google_cloud_platform',
        'gcpbq_conn': 'gcpbigquery',
        'analytics_sql_conn': 'bigquery',
    }

    def _get_conn(cls: Any, conn_id: str) -> SimpleNamespace:
        _ = cls
        if conn_id not in mapping:
            raise RuntimeError(f'Connection {conn_id!r} not found')
        return SimpleNamespace(conn_id=conn_id, conn_type=mapping[conn_id])

    monkeypatch.setattr(BaseHook, 'get_connection', classmethod(_get_conn))
    return mapping


@pytest.fixture
def sample_df() -> pd.DataFrame:
    """Return a standard 3-row sample DataFrame."""
    return pd.DataFrame({
        'id': [1, 2, 3],
        'name': ['alice', 'bob', 'charlie'],
        'value': [100, 200, 300],
    })


@pytest.fixture
def sample_table() -> Table:
    """Return a standard PostgreSQL Table reference."""
    return Table(conn_id='postgres_conn', table_name='public.test_table')


@contextmanager
def task_context(
    dag_id: str = 'test_dag', task_id: str = 'test_task'
) -> Generator[dict[str, Any]]:
    """Minimal Airflow context dictionary helper."""
    yield {
        'dag_id': dag_id,
        'task_id': task_id,
        'ds': '2026-01-15',
        'ts_nodash': '20260115T000000',
        'run_id': 'manual__2026-01-15T00:00:00+00:00',
        'params': {},
    }
