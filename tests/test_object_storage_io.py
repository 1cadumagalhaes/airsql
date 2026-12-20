"""Unit tests for portable ObjectStoragePath file I/O (Issue #43)."""

from __future__ import annotations

import ast
import gc
import io
import json
import subprocess
import sys
from pathlib import Path
from types import SimpleNamespace
from typing import TYPE_CHECKING, Any, ClassVar

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from airflow.sdk import ObjectStoragePath
from airflow.sdk.io import attach
from airflow.sdk.io import store as io_store
from fsspec.implementations.memory import MemoryFile, MemoryFileSystem

import airsql.storage as storage_mod
import airsql.transfers.bigquery_ops as bq_ops
from airsql.file import File
from airsql.storage import (
    _GENERATION_KEYS,
    MissingStorageProviderError,
    ObjectOwnershipToken,
    ObjectStorageHookAdapter,
    _OwnedWriteStream,
    build_write_adapter,
    delete_owned_object,
    expand_storage_paths,
    open_read,
    open_write,
    parse_storage_path,
    resolve_filesystem,
    verify_object_ownership,
)
from airsql.transfers.bigquery_ops import (
    BigQueryLoadRecordsOperator,
    _fingerprint_source_uri,
)
from airsql.transfers.gcs_postgres import GCSToPostgresOperator
from airsql.transfers.postgres_gcs import PostgresToGCSOperator
from tests.conftest import (
    FakeBigQueryHook,
    FakeBQClient,
    FakeBQJob,
    FakePGConn,
    FakePostgresHook,
)
from tests.test_job_recovery import FakeTI, RichStore

if TYPE_CHECKING:
    import builtins
    from collections.abc import Generator

_STORAGE_SRC = Path(__file__).resolve().parents[1] / 'src' / 'airsql' / 'storage.py'

_FORBIDDEN_STORAGE_IMPORTS = (
    'google',
    'gcsfs',
    's3fs',
    'adlfs',
    'boto3',
    'azure',
    'airflow.providers',
)

_FORBIDDEN_SUBPROCESS_MODULES = (
    'google.cloud',
    'gcsfs',
    's3fs',
    'adlfs',
    'boto3',
    'azure',
    'airflow.providers.google.cloud',
    'airflow.providers.amazon',
    'airflow.providers.microsoft',
)


@pytest.fixture(autouse=True)
def _isolate_store_cache() -> Generator[None]:
    """Snapshot and restore Airflow's _STORE_CACHE around every test."""
    snapshot = dict(io_store._STORE_CACHE)
    try:
        yield
    finally:
        io_store._STORE_CACHE.clear()
        io_store._STORE_CACHE.update(snapshot)


class _SpyMemoryFile(MemoryFile):
    """MemoryFile subclass recording discard() calls and tracking version bumps."""

    def __init__(
        self, fs: _VersionedMemoryFS, path: str, data: bytes | None = None
    ) -> None:
        super().__init__(fs=fs, path=path, data=data)
        self._spy_fs = fs
        self._discarded = False

    def discard(self) -> None:
        self._discarded = True
        path_str = str(self.path)
        self._spy_fs.discarded.append(path_str)
        self._spy_fs.store.pop(path_str, None)

    def commit(self) -> None:
        if self._discarded:
            return
        self._spy_fs.bump_version(str(self.path))
        super().commit()

    def close(self) -> None:
        if self._discarded:
            io.BytesIO.close(self)
            return
        super().close()


class _VersionedMemoryFS(MemoryFileSystem):
    """Isolated MemoryFileSystem with generation/version_id/etag and spies."""

    cachable = False

    def __init__(self, *, skip_instance_cache: bool = True) -> None:
        super().__init__(skip_instance_cache=skip_instance_cache)
        self.store: dict[str, Any] = {}
        self.pseudo_dirs = ['']
        self._versions: dict[str, int] = {}
        self.discarded: list[str] = []
        self.mv_calls: list[tuple[str, str]] = []
        self.glob_calls: list[str] = []

    def bump_version(self, path: str) -> int:
        norm = self._strip_protocol(path)
        if not norm.startswith('/'):
            norm = f'/{norm}'
        nxt = self._versions.get(norm, 0) + 1
        self._versions[norm] = nxt
        return nxt

    def _open(
        self,
        path: str,
        mode: str = 'rb',
        block_size: int | None = None,
        autocommit: bool = True,
        cache_options: dict[str, Any] | None = None,
        **kwargs: Any,
    ) -> Any:
        norm = self._strip_protocol(path)
        if not norm.startswith('/'):
            norm = f'/{norm}'
        if 'w' in mode:
            mem = _SpyMemoryFile(self, norm)
            self.bump_version(norm)
            self.store[norm] = mem
            return mem
        if norm not in self.store:
            raise FileNotFoundError(norm)
        mem = self.store[norm]
        mem.seek(0)
        return io.BytesIO(mem.getvalue())

    def info(self, path: str, **kwargs: Any) -> dict[str, Any]:
        info = dict(super().info(path, **kwargs))
        norm = info.get('name', self._strip_protocol(path))
        ver = self._versions.get(norm, 1)
        info['generation'] = ver
        info['version_id'] = f'v{ver}'
        info['etag'] = f'"etag-{ver}"'
        return info

    def glob(self, path: str, maxdepth: int | None = None, **kwargs: Any) -> Any:
        self.glob_calls.append(path)
        return super().glob(path, maxdepth=maxdepth, **kwargs)

    def mv(
        self,
        path1: str,
        path2: str,
        recursive: bool = False,
        maxdepth: int | None = None,
        **kwargs: Any,
    ) -> None:
        self.mv_calls.append((path1, path2))
        super().mv(path1, path2, recursive=recursive, maxdepth=maxdepth, **kwargs)


class _SpyBQClient(FakeBQClient):
    """FakeBQClient recording load_table_from_file/uri calls and stream states."""

    def __init__(self, project: str = 'test-project') -> None:
        super().__init__(project=project)
        self.file_loads: list[tuple[bytes, str, Any, str | None, str | None]] = []
        self.file_streams: list[Any] = []
        self.uri_loads: list[tuple[list[str], str, Any, str | None, str | None]] = []
        self.jobs: dict[str, Any] = {}
        self.get_job_calls: list[str] = []

    def load_table_from_file(
        self,
        file_obj: Any,
        destination: str,
        job_config: Any = None,
        location: str | None = None,
        job_id: str | None = None,
    ) -> Any:
        assert isinstance(file_obj, io.IOBase)
        assert not file_obj.closed
        payload = file_obj.read()
        self.file_streams.append(file_obj)
        self.file_loads.append((payload, destination, job_config, location, job_id))
        return _CompletedBQJob(
            job_id or f'file-job-{len(self.file_loads)}', self.project, location
        )

    def load_table_from_uri(
        self,
        source_uris: Any,
        destination: str,
        job_config: Any = None,
        location: str | None = None,
        job_id: str | None = None,
    ) -> Any:
        uri_list = [source_uris] if isinstance(source_uris, str) else list(source_uris)
        self.uri_loads.append((uri_list, destination, job_config, location, job_id))
        return _CompletedBQJob(
            job_id or f'uri-job-{len(self.uri_loads)}', self.project, location
        )

    def get_job(
        self,
        job_id: str,
        project: str | None = None,
        location: str | None = None,
    ) -> Any:
        _ = (project, location)
        self.get_job_calls.append(job_id)
        if job_id in self.jobs:
            return self.jobs[job_id]
        from google.api_core.exceptions import NotFound  # noqa: PLC0415

        raise NotFound(job_id)


class _CompletedBQJob(FakeBQJob):
    """FakeBQJob exposing DONE state metadata expected by _recovery."""

    def __init__(
        self,
        job_id: str,
        project: str = 'test-project',
        location: str | None = 'us-central1',
    ) -> None:
        super().__init__()
        self.job_id = job_id
        self.project = project
        self.location = location
        self.state = 'DONE'
        self.error_result = None


def _parquet_bytes(table: pa.Table) -> bytes:
    buf = io.BytesIO()
    pq.write_table(table, buf)
    return buf.getvalue()


def _attach_memory_s3(conn_id: str = 's3_mem') -> _VersionedMemoryFS:
    fs = _VersionedMemoryFS(skip_instance_cache=True)
    attach('s3', conn_id=conn_id, fs=fs)
    return fs


def _patch_pg_hook(
    monkeypatch: pytest.MonkeyPatch, conn: FakePGConn
) -> FakePostgresHook:
    hook = FakePostgresHook(conn=conn)
    monkeypatch.setattr('airsql.transfers._pg_copy.PostgresHook', lambda **kw: hook)
    return hook


def _patch_bq_hook(
    monkeypatch: pytest.MonkeyPatch, client: _SpyBQClient | None = None
) -> _SpyBQClient:
    cli = client or _SpyBQClient()
    hook = FakeBigQueryHook(project_id=cli.project, location='us-central1', client=cli)
    monkeypatch.setattr(bq_ops, 'BigQueryHook', lambda **kw: hook)
    return cli


def _bq_context(store: RichStore | None = None) -> Any:
    return {
        'task_state_store': store if store is not None else RichStore(),
        'ti': FakeTI(dag_id='obj_dag', run_id='run__1', task_id='obj_load'),
        'ds': '2026-01-15',
        'params': {},
    }


def _export_query_handler(sql_text: str, params: Any) -> dict[str, Any]:
    _ = params
    if 'pg_type' in sql_text:
        return {
            'description': [
                ('id', 23, None, None, None, None, None),
                ('name', 25, None, None, None, None, None),
            ],
            'rows': [(23, 'int4', None, 'b'), (25, 'text', None, 'b')],
        }
    return {
        'description': [
            ('id', 23, None, None, None, None, None),
            ('name', 25, None, None, None, None, None),
        ],
        'rows': [],
    }


def _load_query_handler(
    *,
    pg_cols: list[tuple[str, str]] | None = None,
    oid: int = 1234,
    insert_rowcount: int = 2,
) -> Any:
    cols = pg_cols or [('id', 'int8'), ('name', 'text')]

    def _handle(sql_text: str, params: Any) -> dict[str, Any]:
        _ = params
        if 'information_schema.tables' in sql_text:
            result: dict[str, Any] = {'rows': [(True,)]}
        elif 'information_schema.columns' in sql_text:
            result = {'rows': cols}
        elif 'FROM pg_class c' in sql_text:
            result = {'rows': [(oid, 'r')]}
        elif 'pg_try_advisory_xact_lock' in sql_text:
            result = {'rows': [(True,)]}
        elif 'pg_advisory_xact_lock' in sql_text:
            result = {'rows': []}
        elif sql_text.startswith('INSERT INTO'):
            result = {'rowcount': insert_rowcount}
        else:
            result = {'rowcount': 0}
        return result

    return _handle


class _GenBlobWriteStream(io.BytesIO):
    """BytesIO stream recording written bytes and allocating a generation on close."""

    def __init__(self, hook: _GenTrackingGCSHook, blob: _GenBlob) -> None:
        super().__init__()
        self._hook = hook
        self._blob = blob

    def close(self) -> None:
        key = (self._blob._bkt, self._blob._obj)
        self._hook.store[key] = self.getvalue()
        self._blob.generation = self._hook._alloc_gen(key)
        super().close()


class _GenBlob:
    """In-memory GCS blob with generation tracking and conditional delete."""

    def __init__(self, hook: _GenTrackingGCSHook, bkt: str, obj: str) -> None:
        self._hook = hook
        self._bkt = bkt
        self._obj = obj
        self.generation: int | None = hook.generations.get((bkt, obj))

    @property
    def size(self) -> int:
        return len(self._hook.store.get((self._bkt, self._obj), b''))

    def reload(self) -> None:
        self.generation = self._hook.generations.get((self._bkt, self._obj))

    def open(
        self, mode: str = 'rb', *, if_generation_match: int | None = None
    ) -> io.IOBase:
        key = (self._bkt, self._obj)
        self._hook.open_calls.append((self._bkt, self._obj, mode, if_generation_match))
        if 'r' in mode:
            if key not in self._hook.store:
                raise FileNotFoundError(f'gs://{self._bkt}/{self._obj}')
            return io.BytesIO(self._hook.store[key])
        if if_generation_match == 0 and key in self._hook.store:
            raise FileExistsError(f'gs://{self._bkt}/{self._obj}')
        return _GenBlobWriteStream(self._hook, self)

    def upload_from_file(
        self,
        file_obj: Any,
        *,
        content_type: str = '',
        if_generation_match: int | None = None,
    ) -> None:
        _ = content_type
        key = (self._bkt, self._obj)
        self._hook.upload_calls.append((self._bkt, self._obj, if_generation_match))
        if if_generation_match == 0 and key in self._hook.store:
            raise FileExistsError(f'gs://{self._bkt}/{self._obj}')
        self._hook.store[key] = file_obj.read()
        self.generation = self._hook._alloc_gen(key)

    def delete(self, *, if_generation_match: int | None = None) -> None:
        key = (self._bkt, self._obj)
        self._hook.delete_calls.append((self._bkt, self._obj, if_generation_match))
        if self._hook.generations.get(key) == if_generation_match:
            self._hook.store.pop(key, None)
            self._hook.generations.pop(key, None)


class _GenTrackingGCSHook:
    """In-memory GCSHook with generation checks, reload, and conditional delete."""

    def __init__(self, gcp_conn_id: str = 'google_cloud_default') -> None:
        self.gcp_conn_id = gcp_conn_id
        self.store: dict[tuple[str, str], bytes] = {}
        self.generations: dict[tuple[str, str], int] = {}
        self.open_calls: list[tuple[str, str, str, int | None]] = []
        self.upload_calls: list[tuple[str, str, int | None]] = []
        self.delete_calls: list[tuple[str, str, int | None]] = []
        self._next_gen = 100

    def _alloc_gen(self, key: tuple[str, str]) -> int:
        self._next_gen += 1
        self.generations[key] = self._next_gen
        return self._next_gen

    def list(self, bucket_name: str, prefix: str = '') -> builtins.list[str]:
        return sorted(
            obj
            for (bkt, obj) in self.store
            if bkt == bucket_name and obj.startswith(prefix)
        )

    def get_size(self, bucket_name: str, object_name: str) -> int:
        return len(self.store.get((bucket_name, object_name), b''))

    def get_conn(self) -> Any:
        hook = self

        class _Bucket:
            def __init__(self, bkt: str) -> None:
                self._bkt = bkt

            def blob(self, obj: str) -> _GenBlob:
                return _GenBlob(hook, self._bkt, obj)

            def get_blob(self, obj: str) -> _GenBlob | None:
                return (
                    _GenBlob(hook, self._bkt, obj)
                    if (self._bkt, obj) in hook.store
                    else None
                )

        return SimpleNamespace(bucket=_Bucket)


class _BoomCopy:
    def __init__(self) -> None:
        self._calls = 0

    def __enter__(self) -> _BoomCopy:
        return self

    def __exit__(self, *args: object) -> None:
        return None

    def read(self) -> bytes:
        self._calls += 1
        if self._calls == 1:
            return b'id,name\n1,alice\n'
        raise RuntimeError('pg copy failed')


class _BoomCursor:
    description: ClassVar[list[tuple[Any, ...]]] = [
        ('id', 23, None, None, None, None, None),
        ('name', 25, None, None, None, None, None),
    ]

    def __enter__(self) -> _BoomCursor:
        return self

    def __exit__(self, *args: object) -> None:
        return None

    def execute(self, *args: object, **kwargs: object) -> None:
        return None

    def fetchall(self) -> list[Any]:
        return [(23, 'int4', None, 'b'), (25, 'text', None, 'b')]

    def copy(self, *args: object) -> _BoomCopy:
        return _BoomCopy()


class _BoomConn:
    def __enter__(self) -> _BoomConn:
        return self

    def __exit__(self, *args: object) -> None:
        return None

    def cursor(self) -> _BoomCursor:
        return _BoomCursor()

    def commit(self) -> None:
        return None


class TestImportIsolationAndLaziness:
    """Verify storage.py stays free of eager cloud provider imports."""

    def test_storage_module_ast_has_no_cloud_imports(self) -> None:
        tree = ast.parse(_STORAGE_SRC.read_text(encoding='utf-8'))
        imported: list[str] = []
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                imported.extend(alias.name for alias in node.names)
            elif isinstance(node, ast.ImportFrom) and node.module:
                imported.append(node.module)
        bad = [
            mod
            for mod in imported
            if any(
                mod == prefix or mod.startswith(f'{prefix}.')
                for prefix in _FORBIDDEN_STORAGE_IMPORTS
            )
        ]
        assert bad == []

    def test_subprocess_lazy_import_and_parse_time_operators(self) -> None:
        script = f"""
import json
import sys
import airsql
before = set(sys.modules)
import airsql.storage as st
from airflow.sdk import ObjectStoragePath
from airsql.transfers.gcs_postgres import GCSToPostgresOperator
from airsql.transfers.postgres_gcs import PostgresToGCSOperator
from airsql.transfers.bigquery_ops import BigQueryLoadRecordsOperator

added = set(sys.modules) - before
forbidden = {list(_FORBIDDEN_SUBPROCESS_MODULES)!r}
leaked = sorted(
    m for m in added if any(m == f or m.startswith(f + '.') for f in forbidden)
)

parsed, conn_id = st.parse_storage_path('gs://my_conn@bkt/dir/file.csv')

GCSToPostgresOperator(
    task_id='g2p',
    target_table_name='public.dst',
    source_path='gs://c@bkt/{{{{ ds }}}}/a.csv',
    postgres_conn_id='postgres_conn',
)
PostgresToGCSOperator(
    task_id='p2g',
    postgres_conn_id='postgres_conn',
    source_table='public.src',
    destination_path='gs://c@bkt/{{{{ ds }}}}/a.csv',
)
BigQueryLoadRecordsOperator(
    task_id='bq_load',
    destination_table='proj.ds.tbl',
    source_uris=[ObjectStoragePath('gs://bkt/{{{{ ds }}}}/a.parquet')],
)

print(json.dumps({{
    'leaked': leaked,
    'gcsfs_loaded': 'gcsfs' in sys.modules,
    'parsed_uri': parsed.as_uri(),
    'conn_id': conn_id,
}}))
"""
        proc = subprocess.run(  # noqa: S603
            [sys.executable, '-c', script],
            check=True,
            capture_output=True,
            text=True,
        )
        data = json.loads(proc.stdout.strip().splitlines()[-1])
        assert data['leaked'] == []
        assert data['gcsfs_loaded'] is False
        assert data['parsed_uri'] == 'gs://bkt/dir/file.csv'
        assert data['conn_id'] == 'my_conn'

    def test_airsql_file_template_boundary_unchanged(self, tmp_path: Path) -> None:
        sql_path = tmp_path / 'sample.sql'
        sql_path.write_text(
            "SELECT * FROM {{ tbl }} WHERE ds = '{{ ds }}'", encoding='utf-8'
        )
        f = File(
            'sample.sql',
            variables={'tbl': 'public.events', 'ds': '2026-01-15'},
            base_path=tmp_path,
        )
        assert f.render() == "SELECT * FROM public.events WHERE ds = '2026-01-15'"


class TestLocalFileStreaming:
    """Verify local file:// streaming reads, writes, expansion, and operators."""

    def test_open_write_and_read_streams_no_rename_and_formats(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setattr(
            Path, 'rename', lambda *a, **kw: pytest.fail('rename must not be called')
        )
        monkeypatch.setattr(
            Path, 'replace', lambda *a, **kw: pytest.fail('replace must not be called')
        )
        nested = tmp_path / 'a' / 'b' / 'c'
        payloads = {
            'data.csv': b'id,name\n1,alice\n2,bob\n',
            'data.jsonl': b'{"id":1,"name":"alice"}\n',
            'data.parquet': _parquet_bytes(
                pa.table({'id': [1, 2], 'name': ['alice', 'bob']})
            ),
        }
        for name, raw in payloads.items():
            target = ObjectStoragePath(f'file://{nested / name}')
            receipts: dict[str, ObjectOwnershipToken] = {}
            with open_write(target, receipt_out=receipts) as writer:
                assert isinstance(writer, io.IOBase)
                writer.write(raw)
            assert target.as_uri() in receipts
            assert receipts[target.as_uri()].size == len(raw)
            with open_read(target) as reader:
                assert isinstance(reader, io.IOBase)
                assert reader.read() == raw

    def test_expand_storage_paths_wildcards_dirs_and_literal_bracket(
        self, tmp_path: Path
    ) -> None:
        (tmp_path / 'part-1.csv').write_bytes(b'id\n1\n')
        (tmp_path / 'part-2.csv').write_bytes(b'id\n2\n')
        (tmp_path / 'part-dir.csv').mkdir()
        bracket = tmp_path / 'data[1].csv'
        bracket.write_bytes(b'id\n9\n')

        expanded = expand_storage_paths(f'file://{tmp_path}/part-*.csv')
        assert [p.as_uri() for p in expanded] == [
            f'file://{tmp_path / "part-1.csv"}',
            f'file://{tmp_path / "part-2.csv"}',
        ]
        literal = expand_storage_paths(f'file://{bracket}')
        assert [p.as_uri() for p in literal] == [f'file://{bracket}']
        with pytest.raises(FileNotFoundError, match='No objects matched'):
            expand_storage_paths(f'file://{tmp_path}/missing-*.csv')

    @pytest.mark.parametrize(
        ('filename', 'content'),
        [
            ('input.csv', b'id,name\n1,alice\n2,bob\n'),
            ('input.jsonl', b'{"id":1,"name":"alice"}\n{"id":2,"name":"bob"}\n'),
            (
                'input.parquet',
                _parquet_bytes(pa.table({'id': [1, 2], 'name': ['alice', 'bob']})),
            ),
        ],
    )
    def test_gcs_to_postgres_local_formats_and_assets(
        self,
        tmp_path: Path,
        monkeypatch: pytest.MonkeyPatch,
        filename: str,
        content: bytes,
    ) -> None:
        src = tmp_path / filename
        src.write_bytes(content)
        pg_conn = FakePGConn(query_handler=_load_query_handler())
        _patch_pg_hook(monkeypatch, pg_conn)
        src_path = ObjectStoragePath(f'file://{src}')
        op = GCSToPostgresOperator(
            task_id='local_load',
            target_table_name='public.dst',
            source_path=src_path,
            postgres_conn_id='postgres_conn',
        )
        assert [a.uri for a in op.inlets] == [src_path.as_uri()]
        assert len(op.outlets) == 1
        assert op.execute({}) == 'public.dst'
        assert pg_conn.copy_in_data

    def test_gcs_to_postgres_local_wildcard_upsert_reader_safe_and_dry_run(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        (tmp_path / 'part-0.csv').write_bytes(b'id,name\n1,alice\n')
        (tmp_path / 'part-1.csv').write_bytes(b'id,name\n2,bob\n')
        pg_conn = FakePGConn(query_handler=_load_query_handler(insert_rowcount=2))
        _patch_pg_hook(monkeypatch, pg_conn)

        upsert_op = GCSToPostgresOperator(
            task_id='local_upsert',
            target_table_name='public.dst',
            source_path=ObjectStoragePath(f'file://{tmp_path}/part-*.csv'),
            postgres_conn_id='postgres_conn',
            conflict_columns=['id'],
        )
        assert upsert_op.execute({}) == 'public.dst'
        assert any('ON CONFLICT' in sql for sql, _ in pg_conn.executed)

        rs_conn = FakePGConn(query_handler=_load_query_handler(insert_rowcount=2))
        _patch_pg_hook(monkeypatch, rs_conn)
        rs_op = GCSToPostgresOperator(
            task_id='local_rs',
            target_table_name='public.dst',
            source_path=ObjectStoragePath(f'file://{tmp_path}/part-*.csv'),
            postgres_conn_id='postgres_conn',
            replace=True,
            replace_mode='reader_safe',
        )
        assert rs_op.execute({}) == 'public.dst'
        assert rs_conn.copy_in_data

        monkeypatch.setattr(
            'airsql.transfers._pg_copy.PostgresHook',
            lambda *a, **kw: pytest.fail('PostgresHook must not be called in dry_run'),
        )
        monkeypatch.setattr(
            'airsql.storage.resolve_filesystem',
            lambda *a, **kw: pytest.fail(
                'resolve_filesystem must not be called in dry_run'
            ),
        )
        dry_op = GCSToPostgresOperator(
            task_id='local_dry',
            target_table_name='public.dst',
            source_path=ObjectStoragePath(f'file://{tmp_path}/part-*.csv'),
            postgres_conn_id='postgres_conn',
            dry_run=True,
        )
        assert dry_op.execute({}) == 'public.dst'

    @pytest.mark.parametrize('fmt', ['csv', 'jsonl'])
    @pytest.mark.parametrize('use_temp_file', [False, True])
    def test_postgres_to_gcs_local_unsharded_and_schema_paths(
        self,
        tmp_path: Path,
        monkeypatch: pytest.MonkeyPatch,
        fmt: str,
        use_temp_file: bool,
    ) -> None:
        pg_conn = FakePGConn(query_handler=_export_query_handler)
        pg_conn.copy_out_chunks = (
            [b'id,name\n1,alice\n'] if fmt == 'csv' else [b'{"id":1,"name":"alice"}\n']
        )
        _patch_pg_hook(monkeypatch, pg_conn)
        dest_dir = tmp_path / 'out'
        schema_dir = tmp_path / 'schemas'
        same_schema = dest_dir / f'schema_{fmt}.json'
        diff_schema = schema_dir / f'schema_{fmt}.json'

        for schema_file in (same_schema, diff_schema):
            dest = dest_dir / f'export_{schema_file.parent.name}.{fmt}'
            op = PostgresToGCSOperator(
                task_id='local_export',
                postgres_conn_id='postgres_conn',
                source_table='public.src',
                export_format=fmt,
                use_temp_file=use_temp_file,
                destination_path=ObjectStoragePath(f'file://{dest}'),
                schema_path=ObjectStoragePath(f'file://{schema_file}'),
            )
            uri = op.execute({})
            assert uri == f'file://{dest}'
            assert uri.startswith('file://')
            assert not uri.startswith('gs://')
            assert dest.exists()
            assert schema_file.exists()
            assert op.last_uploaded_objects
            for key, receipt in op.last_uploaded_objects.items():
                assert key.startswith('file://')
                assert isinstance(receipt, (int, str))
                assert not isinstance(receipt, bool)

    def test_postgres_to_gcs_local_sharded_create_only_and_dry_run(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        pg_conn = FakePGConn(query_handler=_export_query_handler)
        rows = ''.join(f'{i},user_{i:04d}\n' for i in range(40)).encode('utf-8')
        pg_conn.copy_out_chunks = [b'id,name\n' + rows]
        _patch_pg_hook(monkeypatch, pg_conn)
        dest = tmp_path / 'sharded' / 'events.csv'
        op = PostgresToGCSOperator(
            task_id='local_sharded',
            postgres_conn_id='postgres_conn',
            source_table='public.src',
            shard_size_mb=0.0002,
            destination_path=ObjectStoragePath(f'file://{dest}'),
        )
        uri = op.execute({})
        assert uri.startswith('file://')
        assert '*' in uri
        parts = sorted(dest.parent.glob('events-*.csv'))
        assert len(parts) >= 2
        assert all(k.startswith('file://') for k in op.last_uploaded_objects)

        single = tmp_path / 'once.csv'
        single.write_bytes(b'existing\n')
        pg_conn2 = FakePGConn(query_handler=_export_query_handler)
        pg_conn2.copy_out_chunks = [b'id,name\n1,new\n']
        _patch_pg_hook(monkeypatch, pg_conn2)
        co_op = PostgresToGCSOperator(
            task_id='local_create_only',
            postgres_conn_id='postgres_conn',
            source_table='public.src',
            create_only=True,
            destination_path=ObjectStoragePath(f'file://{single}'),
        )
        with pytest.raises(FileExistsError):
            co_op.execute({})
        assert single.read_bytes() == b'existing\n'

        monkeypatch.setattr(
            'airsql.transfers._pg_copy.PostgresHook',
            lambda *a, **kw: pytest.fail('PostgresHook must not be called in dry_run'),
        )
        dry_op = PostgresToGCSOperator(
            task_id='local_dry_export',
            postgres_conn_id='postgres_conn',
            source_table='public.src',
            dry_run=True,
            destination_path=ObjectStoragePath(f'file://{tmp_path / "never.csv"}'),
        )
        assert dry_op.execute({}) == f'file://{tmp_path / "never.csv"}'
        assert dry_op.last_uploaded_objects == {}

    def test_bigquery_load_single_file_closes_stream_and_skips_reopen_on_reconnect(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        src = tmp_path / 'rows.jsonl'
        src.write_bytes(b'{"id":1}\n')
        client = _patch_bq_hook(monkeypatch)
        store = RichStore()
        op = BigQueryLoadRecordsOperator(
            task_id='bq_single_file',
            destination_table='proj.ds.tbl',
            source_paths=ObjectStoragePath(f'file://{src}'),
        )
        assert op.template_fields == ('destination_table_id', 'records', 'source_uris')
        dst = op.execute(_bq_context(store))
        assert dst == 'proj.ds.tbl'
        assert len(client.file_loads) == 1
        assert client.file_loads[0][0] == b'{"id":1}\n'
        assert client.file_streams[0].closed is True

        # Reconnect against already-completed job must not re-open the file stream.
        prior_job_id = client.file_loads[0][4]
        assert prior_job_id is not None
        client.jobs[prior_job_id] = _CompletedBQJob(
            prior_job_id, 'test-project', 'us-central1'
        )
        open_calls = 0
        orig_open = storage_mod.open_read

        def _counting_open(*args: Any, **kwargs: Any) -> Any:
            nonlocal open_calls
            open_calls += 1
            return orig_open(*args, **kwargs)

        monkeypatch.setattr(bq_ops, 'open_read', _counting_open)
        dst2 = op.execute(_bq_context(store))
        assert dst2 == 'proj.ds.tbl'
        assert open_calls == 0

    def test_bigquery_load_multi_file_wildcard_and_deferrable_rejection(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        (tmp_path / 'part-0.jsonl').write_bytes(b'{"id":1}\n')
        (tmp_path / 'part-1.jsonl').write_bytes(b'{"id":2}\n')
        client = _patch_bq_hook(monkeypatch)
        store = RichStore()
        op = BigQueryLoadRecordsOperator(
            task_id='bq_multi_file',
            destination_table='proj.ds.tbl',
            source_uris=[ObjectStoragePath(f'file://{tmp_path}/part-*.jsonl')],
            write_disposition='WRITE_TRUNCATE',
            create_disposition='CREATE_IF_NEEDED',
        )
        assert op.execute(_bq_context(store)) == 'proj.ds.tbl'
        assert len(client.file_loads) == 2
        assert client.file_loads[0][0] == b'{"id":1}\n'
        assert client.file_loads[0][2].write_disposition == 'WRITE_TRUNCATE'
        assert client.file_loads[1][0] == b'{"id":2}\n'
        assert client.file_loads[1][2].write_disposition == 'WRITE_APPEND'
        assert client.file_loads[1][2].create_disposition == 'CREATE_IF_NEEDED'
        assert all(stream.closed for stream in client.file_streams)
        phase_keys = {
            val['phase_key']
            for val in store.data.values()
            if isinstance(val, dict) and 'phase_key' in val
        }
        assert {'file_0', 'file_1'}.issubset(phase_keys)

        def_op = BigQueryLoadRecordsOperator(
            task_id='bq_multi_def',
            destination_table='proj.ds.tbl',
            source_uris=[ObjectStoragePath(f'file://{tmp_path}/part-*.jsonl')],
            deferrable=True,
        )
        with pytest.raises(ValueError, match='deferrable=True'):
            def_op.execute(_bq_context())


class TestCloudMemoryFilesystemAdapter:
    """Verify non-GCS cloud fsspec adapter flows using VersionedMemoryFS."""

    def test_end_to_end_s3_memory_streaming_and_no_path_doubling(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        fs = _attach_memory_s3('s3_e2e')
        p0 = ObjectStoragePath('s3://bkt/in/part-0.csv', conn_id='s3_e2e')
        p1 = ObjectStoragePath('s3://bkt/in/part-1.csv', conn_id='s3_e2e')
        with open_write(p0) as w0:
            w0.write(b'id,name\n1,alice\n')
        with open_write(p1) as w1:
            w1.write(b'id,name\n2,bob\n')

        expanded = expand_storage_paths(
            ObjectStoragePath('s3://bkt/in/part-*.csv', conn_id='s3_e2e')
        )
        assert [p.as_uri() for p in expanded] == [
            's3://bkt/in/part-0.csv',
            's3://bkt/in/part-1.csv',
        ]
        assert all('bkt/bkt' not in p.as_uri() for p in expanded)

        pg_conn = FakePGConn(query_handler=_load_query_handler())
        _patch_pg_hook(monkeypatch, pg_conn)
        load_op = GCSToPostgresOperator(
            task_id='s3_load',
            target_table_name='public.dst',
            source_path=ObjectStoragePath('s3://bkt/in/part-*.csv', conn_id='s3_e2e'),
            postgres_conn_id='postgres_conn',
        )
        assert load_op.execute({}) == 'public.dst'
        assert len(pg_conn.copy_in_data) == 2

        exp_conn = FakePGConn(query_handler=_export_query_handler)
        rows = ''.join(f'{i},row_{i:04d}\n' for i in range(40)).encode('utf-8')
        exp_conn.copy_out_chunks = [b'id,name\n' + rows]
        _patch_pg_hook(monkeypatch, exp_conn)
        unsharded = PostgresToGCSOperator(
            task_id='s3_exp_single',
            postgres_conn_id='postgres_conn',
            source_table='public.src',
            destination_path=ObjectStoragePath(
                's3://bkt/out/data.csv', conn_id='s3_e2e'
            ),
            schema_path=ObjectStoragePath(
                's3://bkt/schemas/data.json', conn_id='s3_e2e'
            ),
        )
        assert unsharded.execute({}) == 's3://bkt/out/data.csv'
        assert set(unsharded.last_uploaded_objects) == {
            's3://bkt/out/data.csv',
            's3://bkt/schemas/data.json',
        }

        sh_conn = FakePGConn(query_handler=_export_query_handler)
        sh_conn.copy_out_chunks = [b'id,name\n' + rows]
        _patch_pg_hook(monkeypatch, sh_conn)
        sharded = PostgresToGCSOperator(
            task_id='s3_exp_sharded',
            postgres_conn_id='postgres_conn',
            source_table='public.src',
            shard_size_mb=0.0002,
            destination_path=ObjectStoragePath(
                's3://bkt/sharded/part.csv', conn_id='s3_e2e'
            ),
        )
        sharded_uri = sharded.execute({})
        assert sharded_uri.startswith('s3://bkt/sharded/')
        assert '*' in sharded_uri
        assert len(sharded.last_uploaded_objects) >= 2
        assert fs.mv_calls == []

        client = _patch_bq_hook(monkeypatch)
        bq_op = BigQueryLoadRecordsOperator(
            task_id='s3_bq_load',
            destination_table='proj.ds.tbl',
            source_uris=[ObjectStoragePath('s3://bkt/in/part-0.csv', conn_id='s3_e2e')],
            source_format='CSV',
        )
        assert bq_op.execute(_bq_context()) == 'proj.ds.tbl'
        assert len(client.file_loads) == 1
        assert client.file_loads[0][0] == b'id,name\n1,alice\n'

    def test_discard_called_on_mid_write_interruption(self) -> None:
        fs = _attach_memory_s3('s3_discard')
        target = ObjectStoragePath('s3://bkt/tmp/abort.csv', conn_id='s3_discard')

        def _write_and_fail() -> None:
            with open_write(target) as writer:
                writer.write(b'partial')
                raise RuntimeError('boom')

        with pytest.raises(RuntimeError, match='boom'):
            _write_and_fail()
        assert fs.discarded == ['/bkt/tmp/abort.csv']
        assert '/bkt/tmp/abort.csv' not in fs.store

    def test_list_base_parent_refuses_unbounded_root_and_normalizes_gcs_uri(
        self, caplog: pytest.LogCaptureFixture
    ) -> None:
        fs = _attach_memory_s3('s3_root')
        root_adapter = ObjectStorageHookAdapter(
            base_parent=ObjectStoragePath('s3:///', conn_id='s3_root'),
            conn_id='s3_root',
        )
        with caplog.at_level('WARNING'):
            assert root_adapter._list_base_parent('') == []
        assert fs.glob_calls == []
        assert any(
            'Refusing unbounded root listing' in r.message for r in caplog.records
        )

        gcs_adapter = ObjectStorageHookAdapter(
            base_parent=ObjectStoragePath('gcs://my-bucket/prefix'),
        )
        assert (
            gcs_adapter.uri_for_key('part-0.csv') == 'gs://my-bucket/prefix/part-0.csv'
        )


class TestGCSNativePreservation:
    """Verify gs:// / gcs:// routes natively through GCSHook and BigQuery URI loads."""

    @pytest.mark.parametrize('scheme', ['gs', 'gcs'])
    def test_gcs_paths_use_native_gcs_hook_and_generation_checks(
        self, monkeypatch: pytest.MonkeyPatch, scheme: str
    ) -> None:
        hook = _GenTrackingGCSHook(gcp_conn_id='gcp_custom')
        hook.store[('bucket', 'in.csv')] = b'id,name\n1,alice\n'
        monkeypatch.setattr(
            'airsql.transfers._pg_copy.GCSHook',
            lambda gcp_conn_id='google_cloud_default': hook,
        )
        pg_conn = FakePGConn(query_handler=_load_query_handler())
        _patch_pg_hook(monkeypatch, pg_conn)

        load_op = GCSToPostgresOperator(
            task_id='native_load',
            target_table_name='public.dst',
            source_path=ObjectStoragePath(
                f'{scheme}://bucket/in.csv', conn_id='gcp_custom'
            ),
            postgres_conn_id='postgres_conn',
        )
        assert load_op.execute({}) == 'public.dst'
        assert hook.open_calls[0][:3] == ('bucket', 'in.csv', 'rb')

        exp_conn = FakePGConn(query_handler=_export_query_handler)
        exp_conn.copy_out_chunks = [b'id,name\n1,alice\n']
        _patch_pg_hook(monkeypatch, exp_conn)
        exp_op = PostgresToGCSOperator(
            task_id='native_export',
            postgres_conn_id='postgres_conn',
            source_table='public.src',
            create_only=True,
            destination_path=ObjectStoragePath(
                f'{scheme}://bucket/out.csv', conn_id='gcp_custom'
            ),
        )
        assert exp_op.execute({}) == 'gs://bucket/out.csv'
        assert hook.open_calls[-1] == ('bucket', 'out.csv', 'wb', 0)
        assert 'out.csv' in exp_op.last_uploaded_objects
        assert isinstance(exp_op.last_uploaded_objects['out.csv'], int)

    def test_gcs_failure_triggers_generation_matched_delete(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        hook = _GenTrackingGCSHook(gcp_conn_id='gcp_custom')
        monkeypatch.setattr(
            'airsql.transfers._pg_copy.GCSHook',
            lambda gcp_conn_id='google_cloud_default': hook,
        )
        monkeypatch.setattr(
            'airsql.transfers._pg_copy.PostgresHook',
            lambda **kw: SimpleNamespace(get_conn=_BoomConn),
        )
        op = PostgresToGCSOperator(
            task_id='native_fail',
            postgres_conn_id='postgres_conn',
            source_table='public.src',
            destination_path=ObjectStoragePath(
                'gs://bucket/fail.csv', conn_id='gcp_custom'
            ),
        )
        with pytest.raises(RuntimeError, match='pg copy failed'):
            op.execute({})
        assert len(hook.delete_calls) == 1
        assert hook.delete_calls[0][:2] == ('bucket', 'fail.csv')
        assert isinstance(hook.delete_calls[0][2], int)

    def test_legacy_positional_and_keyword_signatures_preserved(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        import inspect  # noqa: PLC0415

        hook = _GenTrackingGCSHook()
        hook.store[('legacy-bkt', 'legacy.csv')] = b'id,name\n1,alice\n'
        monkeypatch.setattr(
            'airsql.transfers._pg_copy.GCSHook',
            lambda gcp_conn_id='google_cloud_default': hook,
        )
        pg_conn = FakePGConn(query_handler=_load_query_handler())
        _patch_pg_hook(monkeypatch, pg_conn)

        raw_init = getattr(GCSToPostgresOperator.__init__, '__wrapped__', None)
        assert raw_init is not None
        sig_params = list(inspect.signature(raw_init).parameters)
        assert sig_params[1:5] == [
            'target_table_name',
            'bucket_name',
            'object_name',
            'postgres_conn_id',
        ]
        op_pos = GCSToPostgresOperator.__new__(GCSToPostgresOperator)
        raw_init(
            op_pos,
            'public.dst',
            'legacy-bkt',
            'legacy.csv',
            'postgres_conn',
            task_id='legacy_pos',
        )
        assert op_pos.execute({}) == 'public.dst'

        exp_conn = FakePGConn(query_handler=_export_query_handler)
        exp_conn.copy_out_chunks = [b'id,name\n1,alice\n']
        _patch_pg_hook(monkeypatch, exp_conn)
        op_kw = PostgresToGCSOperator(
            task_id='legacy_kw',
            postgres_conn_id='postgres_conn',
            bucket_name='legacy-bkt',
            object_name='out.csv',
            source_table='public.src',
        )
        assert op_kw.execute({}) == 'gs://legacy-bkt/out.csv'

    @pytest.mark.parametrize('scheme', ['gs', 'gcs'])
    def test_bigquery_native_gcs_object_storage_path_and_assets(
        self, monkeypatch: pytest.MonkeyPatch, scheme: str
    ) -> None:
        client = _patch_bq_hook(monkeypatch)
        op = BigQueryLoadRecordsOperator(
            task_id='bq_native_gcs',
            destination_table='proj.ds.tbl',
            source_uris=[
                ObjectStoragePath(
                    f'{scheme}://bucket/part-*.parquet', conn_id='gcp_custom'
                )
            ],
            source_format='PARQUET',
            durable=True,
        )
        assert [a.uri for a in op.inlets] == ['gs://bucket/part-*.parquet']
        assert op.execute(_bq_context()) == 'proj.ds.tbl'
        assert len(client.uri_loads) == 1
        assert client.uri_loads[0][0] == ['gs://bucket/part-*.parquet']
        assert client.file_loads == []

    def test_bigquery_native_gcs_supports_deferrable(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        class _RunningJob(FakeBQJob):
            def __init__(self, job_id: str) -> None:
                super().__init__()
                self.job_id = job_id
                self.project = 'test-project'
                self.location = 'us-central1'
                self.state = 'RUNNING'
                self.error_result = None

        class _RunningClient(_SpyBQClient):
            def load_table_from_uri(
                self,
                source_uris: Any,
                destination: str,
                job_config: Any = None,
                location: str | None = None,
                job_id: str | None = None,
            ) -> Any:
                uri_list = (
                    [source_uris] if isinstance(source_uris, str) else list(source_uris)
                )
                self.uri_loads.append((
                    uri_list,
                    destination,
                    job_config,
                    location,
                    job_id,
                ))
                return _RunningJob(job_id or 'running-job-1')

        client = _RunningClient()
        _patch_bq_hook(monkeypatch, client)
        op = BigQueryLoadRecordsOperator(
            task_id='bq_native_def',
            destination_table='proj.ds.tbl',
            source_uris=[
                ObjectStoragePath('gs://bucket/part-*.parquet', conn_id='gcp_custom')
            ],
            source_format='PARQUET',
            deferrable=True,
            durable=True,
        )
        from airflow.sdk.exceptions import TaskDeferred  # noqa: PLC0415

        with pytest.raises(TaskDeferred):
            op.execute(_bq_context())
        assert len(client.uri_loads) == 1
        assert client.uri_loads[0][0] == ['gs://bucket/part-*.parquet']

    def test_bigquery_mixed_gcs_and_non_gcs_raises_and_fingerprint_preservation(
        self,
    ) -> None:
        with pytest.raises(ValueError, match='Cannot mix native GCS'):
            BigQueryLoadRecordsOperator(
                task_id='bq_mixed',
                destination_table='proj.ds.tbl',
                source_uris=[
                    ObjectStoragePath('gs://bucket/a.parquet'),
                    ObjectStoragePath('file:///tmp/b.parquet'),
                ],
            )
        assert _fingerprint_source_uri('gs://bkt') == 'gs://bkt'
        assert _fingerprint_source_uri('gs://bkt/a/*.jsonl') == 'gs://bkt/a/*.jsonl'
        assert (
            _fingerprint_source_uri('gs://my_conn@bkt/a.parquet')
            == 'gs://bkt/a.parquet'
        )
        assert (
            _fingerprint_source_uri(
                ObjectStoragePath('gcs://bkt/a.parquet', conn_id='my_conn')
            )
            == 'gs://bkt/a.parquet'
        )


class TestMissingProviderErrors:
    """Verify missing provider exceptions vs non-provider runtime errors."""

    @pytest.mark.parametrize(
        ('uri', 'expected_scheme', 'expected_provider', 'expected_fs'),
        [
            ('s3://bkt/key.csv', 's3', 'apache-airflow-providers-amazon', 's3fs'),
            (
                'abfs://c@bkt/key.csv',
                'abfs',
                'apache-airflow-providers-microsoft-azure',
                'adlfs',
            ),
            (
                'wasbs://c@bkt/key.csv',
                'wasbs',
                'apache-airflow-providers-microsoft-azure',
                'adlfs',
            ),
            ('bogus://bkt/key.csv', 'bogus', None, None),
        ],
    )
    def test_unregistered_schemes_raise_missing_provider_error(
        self,
        uri: str,
        expected_scheme: str,
        expected_provider: str | None,
        expected_fs: str | None,
    ) -> None:
        def _resolve() -> None:
            parsed, conn = parse_storage_path(uri)
            resolve_filesystem(parsed, conn_id=conn)

        with pytest.raises(MissingStorageProviderError) as exc_info:
            _resolve()
        err = exc_info.value
        assert isinstance(err, ImportError)
        assert err.scheme == expected_scheme
        assert err.provider_package == expected_provider
        assert err.filesystem_package == expected_fs
        assert err.airsql_extra is None
        assert err.install_hint
        assert err.install_hint in str(err)

    @pytest.mark.parametrize(
        'exc_factory',
        [
            lambda: ImportError("No module named 's3fs'", name='s3fs'),
            lambda: type('AirflowOptionalProviderFeatureException', (Exception,), {})(
                'missing s3fs'
            ),
        ],
    )
    def test_simulated_import_errors_wrap_as_missing_storage_provider(
        self, monkeypatch: pytest.MonkeyPatch, exc_factory: Any
    ) -> None:
        def _boom_fs(self: Any) -> Any:
            raise exc_factory()

        monkeypatch.setattr(ObjectStoragePath, 'fs', property(_boom_fs))
        with pytest.raises(MissingStorageProviderError) as exc_info:
            resolve_filesystem('s3://bkt/a.csv')
        assert exc_info.value.scheme == 's3'
        assert exc_info.value.provider_package == 'apache-airflow-providers-amazon'
        assert exc_info.value.filesystem_package == 's3fs'

    @pytest.mark.parametrize(
        'exc_factory',
        [
            lambda: FileNotFoundError('missing object'),
            lambda: PermissionError('denied'),
            lambda: type('AirflowNotFoundException', (Exception,), {})('conn missing'),
        ],
    )
    def test_non_provider_errors_propagate_untouched(
        self, monkeypatch: pytest.MonkeyPatch, exc_factory: Any
    ) -> None:
        exc = exc_factory()

        def _boom_fs(self: Any) -> Any:
            raise exc

        monkeypatch.setattr(ObjectStoragePath, 'fs', property(_boom_fs))
        with pytest.raises(type(exc)) as caught:
            resolve_filesystem('s3://bkt/a.csv')
        assert caught.value is exc

    @pytest.mark.parametrize('scheme', ['gs', 'gcs'])
    def test_google_schemes_missing_gcsfs_reports_airsql_extra(
        self, monkeypatch: pytest.MonkeyPatch, scheme: str
    ) -> None:
        def _boom_fs(self: Any) -> Any:
            raise ImportError("No module named 'gcsfs'", name='gcsfs')

        monkeypatch.setattr(ObjectStoragePath, 'fs', property(_boom_fs))
        with pytest.raises(MissingStorageProviderError) as exc_info:
            resolve_filesystem(f'{scheme}://bkt/a.csv')
        err = exc_info.value
        assert err.scheme == scheme
        assert err.airsql_extra == 'google'
        assert err.provider_package == 'apache-airflow-providers-google'
        assert err.filesystem_package == 'gcsfs'
        assert 'airsql[google]' in str(err)


class TestTemplatedPaths:
    """Verify Jinja rendering, CWD non-leakage, and deferred mixed-source checks."""

    def test_render_template_fields_across_operators(self, tmp_path: Path) -> None:
        g2p = GCSToPostgresOperator(
            task_id='tpl_g2p',
            target_table_name='public.dst',
            source_path=f'file://{tmp_path}/{{{{ ds }}}}/in.csv',
            postgres_conn_id='postgres_conn',
        )
        g2p.render_template_fields({'ds': '2026-01-15'})
        assert g2p.source_path == f'file://{tmp_path}/2026-01-15/in.csv'

        p2g = PostgresToGCSOperator(
            task_id='tpl_p2g',
            postgres_conn_id='postgres_conn',
            source_table='public.src',
            destination_path=f'file://{tmp_path}/{{{{ ds }}}}/out.csv',
            schema_path=f'file://{tmp_path}/{{{{ ds }}}}/schema.json',
        )
        p2g.render_template_fields({'ds': '2026-01-15'})
        assert p2g.destination_path == f'file://{tmp_path}/2026-01-15/out.csv'
        assert p2g.schema_path == f'file://{tmp_path}/2026-01-15/schema.json'

        bq_uris = BigQueryLoadRecordsOperator(
            task_id='tpl_bq_uris',
            destination_table='proj.ds.tbl',
            source_uris=[f'file://{tmp_path}/{{{{ ds }}}}/a.jsonl'],
        )
        bq_uris.render_template_fields({'ds': '2026-01-15'})
        assert bq_uris.source_uris == [f'file://{tmp_path}/2026-01-15/a.jsonl']

        bq_paths = BigQueryLoadRecordsOperator(
            task_id='tpl_bq_paths',
            destination_table='proj.ds.tbl',
            source_paths=[f'file://{tmp_path}/{{{{ ds }}}}/a.jsonl'],
        )
        bq_paths.render_template_fields({'ds': '2026-01-15'})
        assert bq_paths.source_uris == [f'file://{tmp_path}/2026-01-15/a.jsonl']

    def test_schemeless_template_strings_do_not_leak_cwd_assets(self) -> None:
        g2p = GCSToPostgresOperator(
            task_id='cwd_g2p',
            target_table_name='public.dst',
            source_path='{{ params.path }}',
            postgres_conn_id='postgres_conn',
        )
        assert g2p.inlets == []

        p2g = PostgresToGCSOperator(
            task_id='cwd_p2g',
            postgres_conn_id='postgres_conn',
            source_table='public.src',
            destination_path='{{ params.path }}',
        )
        assert p2g.outlets == []

        bq_op = BigQueryLoadRecordsOperator(
            task_id='cwd_bq',
            destination_table='proj.ds.tbl',
            source_paths=['{{ params.uri }}'],
        )
        assert bq_op.inlets == []

    def test_bigquery_deferred_mixed_check_after_render(self, tmp_path: Path) -> None:
        op = BigQueryLoadRecordsOperator(
            task_id='bq_deferred_mix',
            destination_table='proj.ds.tbl',
            source_paths=['gs://b/a.csv', '{{ params.path }}'],
        )
        op.render_template_fields({'params': {'path': f'file://{tmp_path}/b.csv'}})
        with pytest.raises(ValueError, match='Cannot mix native GCS'):
            op.execute(_bq_context())

    def test_render_template_fields_with_object_storage_path_instances(
        self, tmp_path: Path
    ) -> None:
        g2p = GCSToPostgresOperator(
            task_id='tpl_osp_g2p',
            target_table_name='public.dst',
            source_path=ObjectStoragePath(f'file://{tmp_path}/data_{{{{ ds }}}}.csv'),
            postgres_conn_id='postgres_conn',
        )
        g2p.render_template_fields({'ds': '2026-01-15'})
        assert isinstance(g2p.source_path, ObjectStoragePath)
        assert '2026-01-15' in g2p.source_path.as_uri()
        assert '{{ ds }}' not in g2p.source_path.as_uri()

        p2g = PostgresToGCSOperator(
            task_id='tpl_osp_p2g',
            postgres_conn_id='postgres_conn',
            source_table='public.src',
            destination_path=ObjectStoragePath(
                f'file://{tmp_path}/out_{{{{ ds }}}}.csv'
            ),
            schema_path=ObjectStoragePath(f'file://{tmp_path}/sch_{{{{ ds }}}}.json'),
        )
        p2g.render_template_fields({'ds': '2026-01-15'})
        assert isinstance(p2g.destination_path, ObjectStoragePath)
        assert '2026-01-15' in p2g.destination_path.as_uri()
        assert '{{ ds }}' not in p2g.destination_path.as_uri()
        assert isinstance(p2g.schema_path, ObjectStoragePath)
        assert '2026-01-15' in p2g.schema_path.as_uri()
        assert '{{ ds }}' not in p2g.schema_path.as_uri()

        bq = BigQueryLoadRecordsOperator(
            task_id='tpl_osp_bq',
            destination_table='proj.ds.tbl',
            source_uris=[ObjectStoragePath('gs://bkt/{{ ds }}/data.parquet')],
        )
        bq.render_template_fields({'ds': '2026-01-15'})
        assert bq.source_uris is not None
        assert len(bq.source_uris) == 1
        rendered_uri = bq.source_uris[0]
        assert isinstance(rendered_uri, ObjectStoragePath)
        assert '2026-01-15' in rendered_uri.as_uri()
        assert '{{ ds }}' not in rendered_uri.as_uri()


class TestCleanupAndOwnershipProtection:
    """Verify interrupted write cleanup, exception preservation, and ownership checks."""

    def test_interrupted_local_write_cleans_up_even_on_size_mismatch_and_preserves_exc(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setattr(
            Path, 'rename', lambda *a, **kw: pytest.fail('rename must not be called')
        )
        monkeypatch.setattr(
            Path, 'replace', lambda *a, **kw: pytest.fail('replace must not be called')
        )
        target = tmp_path / 'partial.csv'

        class _CloseBoomWrapper:
            def __init__(self, inner: io.BufferedWriter) -> None:
                self._obj = inner
                self.closed = False

            def write(self, data: bytes) -> int:
                # Write extra bytes to simulate size mismatch vs reported count (e.g. ENOSPC).
                self._obj.write(data + b'EXTRA')
                return len(data)

            def flush(self) -> None:
                self._obj.flush()

            def close(self) -> None:
                self.closed = True
                self._obj.close()
                raise ValueError('close boom')

        raw_handle = target.open('wb')
        wrapper = _CloseBoomWrapper(raw_handle)
        _, fs = resolve_filesystem(f'file://{target}')
        stream = _OwnedWriteStream(
            wrapper,
            resolved=ObjectStoragePath(f'file://{target}'),
            fs=fs,
            created_by_attempt=True,
        )

        def _write_and_fail() -> None:
            with stream:
                stream.write(b'hello')
                raise RuntimeError('orig')

        with pytest.raises(RuntimeError, match='orig'):
            _write_and_fail()
        assert not target.exists()

    def test_gc_drop_aborts_unfinalized_owned_write_stream(
        self, tmp_path: Path
    ) -> None:
        target = tmp_path / 'gc_drop.csv'
        resolved, fs = resolve_filesystem(f'file://{target}')
        stream = _OwnedWriteStream(
            resolved.open('wb'),
            resolved=resolved,
            fs=fs,
            created_by_attempt=True,
        )
        stream.write(b'unfinished')
        assert target.exists()
        del stream
        gc.collect()
        assert not target.exists()

    def test_sharded_export_failure_cleans_first_shard(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        dest = tmp_path / 'sharded' / 'events.csv'
        rows = ''.join(f'{i},payload_{i:04d}\n' for i in range(40)).encode('utf-8')
        pg_conn = FakePGConn(query_handler=_export_query_handler)
        pg_conn.copy_out_chunks = [b'id,name\n' + rows]
        _patch_pg_hook(monkeypatch, pg_conn)

        orig_open_write = storage_mod._open_write_stream
        write_calls = 0

        def _fail_second_shard(*args: Any, **kwargs: Any) -> Any:
            nonlocal write_calls
            write_calls += 1
            if write_calls == 2:
                raise OSError('disk full on shard 1')
            return orig_open_write(*args, **kwargs)

        monkeypatch.setattr(storage_mod, '_open_write_stream', _fail_second_shard)
        op = PostgresToGCSOperator(
            task_id='shard_fail',
            postgres_conn_id='postgres_conn',
            source_table='public.src',
            shard_size_mb=0.0002,
            destination_path=ObjectStoragePath(f'file://{dest}'),
        )
        with pytest.raises(OSError, match='disk full on shard 1'):
            op.execute({})
        assert list(dest.parent.glob('events-*.csv')) == []

    def test_schema_and_data_export_failure_cleans_schema(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        dest = tmp_path / 'out' / 'events.csv'
        schema = tmp_path / 'schemas' / 'events.json'
        pg_conn = FakePGConn(query_handler=_export_query_handler)
        pg_conn.copy_out_chunks = [b'id,name\n1,alice\n']
        _patch_pg_hook(monkeypatch, pg_conn)

        orig_open_write = storage_mod._open_write_stream

        def _fail_data_write(path: Any, *args: Any, **kwargs: Any) -> Any:
            if str(path).endswith('.csv'):
                raise OSError('data write failed')
            return orig_open_write(path, *args, **kwargs)

        monkeypatch.setattr(storage_mod, '_open_write_stream', _fail_data_write)
        op = PostgresToGCSOperator(
            task_id='schema_cleanup',
            postgres_conn_id='postgres_conn',
            source_table='public.src',
            destination_path=ObjectStoragePath(f'file://{dest}'),
            schema_path=ObjectStoragePath(f'file://{schema}'),
        )
        with pytest.raises(OSError, match='data write failed'):
            op.execute({})
        assert not schema.exists()
        assert not dest.exists()

    def test_preexisting_object_not_deleted_on_mid_write_failure(
        self, tmp_path: Path
    ) -> None:
        target = tmp_path / 'existing.csv'
        target.write_bytes(b'original')

        def _overwrite_and_fail() -> None:
            with open_write(f'file://{target}', create_only=False) as w:
                w.write(b'new-partial')
                raise RuntimeError('mid-stream')

        with pytest.raises(RuntimeError, match='mid-stream'):
            _overwrite_and_fail()
        assert target.exists()

    def test_create_only_raises_file_exists_on_local_and_cloud_without_deleting(
        self, tmp_path: Path
    ) -> None:
        local = tmp_path / 'keep.csv'
        local.write_bytes(b'keep-local')
        with (
            pytest.raises(FileExistsError),
            open_write(f'file://{local}', create_only=True),
        ):
            pytest.fail('should not enter context')
        assert local.read_bytes() == b'keep-local'

        _attach_memory_s3('s3_co')
        cloud = ObjectStoragePath('s3://bkt/keep.csv', conn_id='s3_co')
        with open_write(cloud) as w:
            w.write(b'keep-cloud')
        with pytest.raises(FileExistsError), open_write(cloud, create_only=True):
            pytest.fail('should not enter context')
        with open_read(cloud) as r:
            assert r.read() == b'keep-cloud'

    def test_ownership_protection_refuses_delete_on_mismatch(
        self, tmp_path: Path, caplog: pytest.LogCaptureFixture
    ) -> None:
        # Local replacement (new inode/content).
        local = tmp_path / 'owned.csv'
        receipts: dict[str, ObjectOwnershipToken] = {}
        with open_write(f'file://{local}', receipt_out=receipts) as w:
            w.write(b'attempt-1')
        token = receipts[f'file://{local}']
        local_tmp = tmp_path / 'other.csv'
        local_tmp.write_bytes(b'attempt-2')
        local_tmp.replace(local)
        with caplog.at_level('WARNING'):
            assert delete_owned_object(f'file://{local}', token) is False
        assert local.read_bytes() == b'attempt-2'
        assert any('ownership mismatch' in r.message for r in caplog.records)

        # Wrong URI token.
        other_uri = f'file://{tmp_path / "different.csv"}'
        Path(tmp_path / 'different.csv').write_bytes(b'attempt-1')
        assert verify_object_ownership(ObjectStoragePath(other_uri), token) is False

        # Cloud generation mismatch and adapter blob.delete refusal.
        caplog.clear()
        _attach_memory_s3('s3_own')
        cloud = ObjectStoragePath('s3://bkt/dir/owned.csv', conn_id='s3_own')
        adapter, key, _ = build_write_adapter(cloud, conn_id='s3_own')
        blob1 = adapter.get_conn().bucket('object-storage').blob(key)
        with blob1.open('wb', if_generation_match=0) as w1:
            w1.write(b'gen-1')
        gen1 = blob1.generation
        assert gen1 is not None
        blob2 = adapter.get_conn().bucket('object-storage').blob(key)
        with blob2.open('wb') as w2:
            w2.write(b'gen-2')
        with caplog.at_level('WARNING'):
            blob1.delete(if_generation_match=gen1)
        assert any(
            'ownership mismatch' in r.message or 'generation mismatch' in r.message
            for r in caplog.records
        )
        with open_read(cloud) as r:
            assert r.read() == b'gen-2'

    def test_local_ownership_mismatch_identical_bytes_new_inode(
        self, tmp_path: Path, caplog: pytest.LogCaptureFixture
    ) -> None:
        payload = b'identical-payload'
        local = tmp_path / 'owned_same.csv'
        receipts: dict[str, ObjectOwnershipToken] = {}
        with open_write(f'file://{local}', receipt_out=receipts) as w:
            w.write(payload)
        token = receipts[f'file://{local}']
        old_inode = local.stat().st_ino

        # Create the replacement file before replacing so the OS allocates a distinct inode.
        sibling = tmp_path / 'owned_same_replacement.csv'
        sibling.write_bytes(payload)
        assert sibling.stat().st_ino != old_inode
        sibling.replace(local)
        assert local.stat().st_ino != old_inode
        assert local.read_bytes() == payload

        with caplog.at_level('WARNING'):
            assert delete_owned_object(f'file://{local}', token) is False
        assert local.read_bytes() == payload
        assert any('ownership mismatch' in r.message for r in caplog.records)

    def test_cloud_ownership_mismatch_identical_bytes_new_generation(
        self, caplog: pytest.LogCaptureFixture
    ) -> None:
        class _FixedGenMemoryFS(_VersionedMemoryFS):
            def __init__(self) -> None:
                super().__init__(skip_instance_cache=True)
                self.current_generation = 'gen-1'

            def info(self, path: str, **kwargs: Any) -> dict[str, Any]:
                info = dict(super().info(path, **kwargs))
                info['generation'] = self.current_generation
                return info

        payload = b'identical-payload'
        fs = _FixedGenMemoryFS()
        attach('s3', conn_id='s3_same_bytes', fs=fs)
        cloud = ObjectStoragePath('s3://bkt/dir/same.csv', conn_id='s3_same_bytes')

        receipts: dict[str, ObjectOwnershipToken] = {}
        with open_write(cloud, receipt_out=receipts) as w:
            w.write(payload)
        token = receipts[cloud.as_uri()]
        assert token.generation == 'gen-1'

        adapter, key, _ = build_write_adapter(cloud, conn_id='s3_same_bytes')
        blob = adapter.get_conn().bucket('object-storage').blob(key)

        # Live generation is gen-1; deleting with gen-2 must refuse with 'generation mismatch'.
        with caplog.at_level('WARNING'):
            blob.delete(if_generation_match='gen-2')
        assert any('generation mismatch' in r.message for r in caplog.records)
        with open_read(cloud) as r:
            assert r.read() == payload

        # Overwrite with identical bytes under a new generation gen-2.
        caplog.clear()
        fs.current_generation = 'gen-2'
        with open_write(cloud) as w:
            w.write(payload)
        assert fs.info(cloud.path)['generation'] == 'gen-2'

        with caplog.at_level('WARNING'):
            assert delete_owned_object(cloud, token) is False
        assert any('ownership mismatch' in r.message for r in caplog.records)
        with open_read(cloud) as r:
            assert r.read() == payload

        # Live generation is gen-2; deleting with gen-1 must refuse with 'generation mismatch'.
        caplog.clear()
        with caplog.at_level('WARNING'):
            blob.delete(if_generation_match='gen-1')
        assert any('generation mismatch' in r.message for r in caplog.records)
        with open_read(cloud) as r:
            assert r.read() == payload

    def test_generation_keys_priority_order(self) -> None:
        assert _GENERATION_KEYS.index('generation') < _GENERATION_KEYS.index('etag')
        assert _GENERATION_KEYS.index('version_id') < _GENERATION_KEYS.index('etag')
        assert _GENERATION_KEYS.index('versionId') < _GENERATION_KEYS.index('ETag')
        assert _GENERATION_KEYS.index('VersionId') < _GENERATION_KEYS.index('md5Hash')
        assert _GENERATION_KEYS[:4] == (
            'generation',
            'version_id',
            'versionId',
            'VersionId',
        )
        assert _GENERATION_KEYS[4:] == ('etag', 'ETag', 'md5Hash')
