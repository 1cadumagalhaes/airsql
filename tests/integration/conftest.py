"""Consolidated PostgreSQL 16 + FakeGCS integration test fixtures."""

from __future__ import annotations

import io
import os
from pathlib import Path
from typing import TYPE_CHECKING, Any, cast

import psycopg
import pytest
from sqlalchemy import create_engine, text
from testcontainers.community.postgres import PostgresContainer

if TYPE_CHECKING:
    import builtins
    from collections.abc import Callable, Generator

    from sqlalchemy import Engine

pytestmark = pytest.mark.integration


class _FakeWriteBlobStream(io.BytesIO):
    """In-memory writable binary stream that persists to FakeGCSStore on close."""

    def __init__(self, store: FakeGCSStore, bucket: str, obj: str) -> None:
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


class FakeGCSStore:
    """In-memory GCS object store shared across FakeGCSHook and fake client calls."""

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
            for (b, obj) in self.objects
            if b == bucket and (prefix is None or obj.startswith(prefix))
        )

    def delete(self, bucket: str, obj: str) -> None:
        self.objects.pop((bucket, obj), None)

    def clear(self) -> None:
        self.objects.clear()


class _FakeBlob:
    def __init__(self, store: FakeGCSStore, bucket: str, obj: str) -> None:
        self._store = store
        self._bucket = bucket
        self._obj = obj

    @property
    def size(self) -> int:
        return len(self._store.get(self._bucket, self._obj))

    def open(self, mode: str = 'rb') -> io.IOBase:
        if mode == 'rb':
            return io.BytesIO(self._store.get(self._bucket, self._obj))
        if mode == 'wb':
            return _FakeWriteBlobStream(self._store, self._bucket, self._obj)
        raise ValueError(f'Unsupported blob open mode: {mode!r}')


class _FakeBucket:
    def __init__(self, store: FakeGCSStore, bucket: str) -> None:
        self._store = store
        self._bucket = bucket

    def blob(self, obj: str) -> _FakeBlob:
        return _FakeBlob(self._store, self._bucket, obj)

    def get_blob(self, obj: str) -> _FakeBlob | None:
        if self._store.exists(self._bucket, obj):
            return _FakeBlob(self._store, self._bucket, obj)
        return None


class _FakeGCSClient:
    def __init__(self, store: FakeGCSStore) -> None:
        self._store = store

    def bucket(self, bucket_name: str) -> _FakeBucket:
        return _FakeBucket(self._store, bucket_name)


class FakeGCSHook:
    """In-memory GCSHook drop-in supporting streaming blobs, uploads, and downloads."""

    def __init__(
        self,
        store: FakeGCSStore | None = None,
        gcp_conn_id: str = 'google_cloud_default',
    ) -> None:
        self.gcp_conn_id = gcp_conn_id
        self.store = store if store is not None else FakeGCSStore()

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

    def get_conn(self) -> _FakeGCSClient:
        return _FakeGCSClient(self.store)


class RealPostgresHook:
    """Real PostgresHook backed by psycopg v3 and a shared SQLAlchemy engine."""

    def __init__(
        self,
        postgres_conn_id: str,
        connection_url: str,
        engine: Engine,
    ) -> None:
        self.postgres_conn_id = postgres_conn_id
        self._connection_url = connection_url
        self._engine = engine

    def get_conn(self) -> psycopg.Connection[Any]:
        return psycopg.connect(self._connection_url)

    def get_sqlalchemy_engine(self) -> Engine:
        return self._engine

    def get_records(self, sql: str, parameters: Any = None) -> list[tuple[Any, ...]]:
        with psycopg.connect(self._connection_url) as conn, conn.cursor() as cur:
            q = cast('Any', sql)
            cur.execute(q, parameters) if parameters is not None else cur.execute(q)
            return cur.fetchall()

    def run(self, sql: str, parameters: Any = None) -> None:
        with psycopg.connect(self._connection_url) as conn, conn.cursor() as cur:
            q = cast('Any', sql)
            cur.execute(q, parameters) if parameters is not None else cur.execute(q)
            conn.commit()


@pytest.fixture(scope='session')
def postgres_container() -> Generator[PostgresContainer]:
    """Start a single PostgreSQL 16 Alpine container for the entire integration suite."""
    with PostgresContainer('postgres:16-alpine') as container:
        yield container


@pytest.fixture(scope='session')
def pg_conn_url(postgres_container: PostgresContainer) -> str:
    """Return a psycopg v3 compatible connection URI for the test container."""
    return postgres_container.get_connection_url().replace('+psycopg2', '')


@pytest.fixture(scope='session', autouse=True)
def _configure_airflow_postgres_conn(pg_conn_url: str) -> Generator[None]:
    """Expose real Airflow connection env vars for PostgresBackend & BaseHook."""
    prev_default = os.environ.get('AIRFLOW_CONN_POSTGRES_DEFAULT')
    prev_test = os.environ.get('AIRFLOW_CONN_POSTGRES_TEST')
    os.environ['AIRFLOW_CONN_POSTGRES_DEFAULT'] = pg_conn_url
    os.environ['AIRFLOW_CONN_POSTGRES_TEST'] = pg_conn_url
    try:
        yield
    finally:
        if prev_default is None:
            os.environ.pop('AIRFLOW_CONN_POSTGRES_DEFAULT', None)
        else:
            os.environ['AIRFLOW_CONN_POSTGRES_DEFAULT'] = prev_default
        if prev_test is None:
            os.environ.pop('AIRFLOW_CONN_POSTGRES_TEST', None)
        else:
            os.environ['AIRFLOW_CONN_POSTGRES_TEST'] = prev_test


@pytest.fixture(scope='session')
def pg_engine(pg_conn_url: str) -> Generator[Engine]:
    """Get a session-scoped SQLAlchemy engine using psycopg v3."""
    sa_url = pg_conn_url.replace('postgresql://', 'postgresql+psycopg://', 1)
    engine = create_engine(sa_url)
    yield engine
    engine.dispose()


@pytest.fixture
def real_postgres_hook(
    pg_conn_url: str, pg_engine: Engine
) -> Callable[[str], RealPostgresHook]:
    """Factory returning a RealPostgresHook bound to the test container."""

    def _factory(postgres_conn_id: str = 'postgres_default') -> RealPostgresHook:
        return RealPostgresHook(postgres_conn_id, pg_conn_url, pg_engine)

    return _factory


@pytest.fixture
def pg_hook(
    real_postgres_hook: Callable[[str], RealPostgresHook],
) -> RealPostgresHook:
    """Default RealPostgresHook instance for direct transfer/backend calls."""
    return real_postgres_hook('postgres_default')


@pytest.fixture
def gcs_store() -> FakeGCSStore:
    """Fresh in-memory GCS store per test."""
    return FakeGCSStore()


@pytest.fixture
def fake_gcs_hook(gcs_store: FakeGCSStore) -> FakeGCSHook:
    """FakeGCSHook backed by the per-test FakeGCSStore."""
    return FakeGCSHook(store=gcs_store)


@pytest.fixture
def pg_reset(pg_engine: Engine) -> Callable[[], None]:
    """Reset the public schema to a clean state."""

    def _reset() -> None:
        with pg_engine.begin() as conn:
            conn.execute(text('DROP SCHEMA IF EXISTS public CASCADE'))
            conn.execute(text('CREATE SCHEMA public'))
            conn.execute(text('GRANT ALL ON SCHEMA public TO public'))

    return _reset
