"""Unit tests and real Airflow XCom round-trip tests for @sql.export and @sql.load."""

from __future__ import annotations

import ast
import io
import json
import os
import re
import subprocess
import sys
from contextlib import contextmanager
from datetime import UTC, date, datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path
from types import SimpleNamespace
from typing import TYPE_CHECKING, Any, cast

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from airflow.sdk import DAG, ObjectStoragePath
from airflow.sdk.bases.hook import BaseHook
from airflow.sdk.io import attach
from airflow.sdk.io import store as io_store
from airflow.serialization.serialized_objects import DagSerialization
from fsspec.implementations.memory import MemoryFile, MemoryFileSystem
from google.cloud import bigquery as bq

import airsql._file_io as file_io
import airsql.operators as ops_mod
from airsql import Table, sql
from airsql._file_io import (
    ExportOptions,
    LoadOptions,
    build_export_ref,
    export_sql_to_parquet,
    load_parquet_to_table,
)
from airsql.definition import (
    SQLTransformationDefinition,
    get_sql_definition,
    inspect_static,
)
from tests.conftest import FakeBQJob

if TYPE_CHECKING:
    from collections.abc import Generator, Sequence

_FILE_IO_SRC = Path(__file__).resolve().parents[1] / 'src' / 'airsql' / '_file_io.py'

_FORBIDDEN_FILE_IO_IMPORTS = (
    'pyarrow',
    'pandas',
    'psycopg',
    'google',
    'gcsfs',
    's3fs',
    'adlfs',
    'boto3',
    'azure',
    'airflow.providers',
)

_FORBIDDEN_SUBPROCESS_MODULES = (
    'pyarrow',
    'pandas',
    'psycopg',
    'gcsfs',
    's3fs',
    'adlfs',
    'boto3',
    'azure',
)

_SAO_PAULO = timezone(timedelta(hours=-3), name='America/Sao_Paulo')
_DST_PG = Table(conn_id='postgres_conn', table_name='public.dst', db_type='postgres')
_SRC_PG = Table(conn_id='postgres_conn', table_name='public.src', db_type='postgres')
_DST_BQ = Table(conn_id='bigquery_conn', table_name='proj.ds.dst', db_type='bigquery')


@pytest.fixture(autouse=True)
def _isolate_store_cache() -> Generator[None]:
    """Snapshot and restore Airflow's _STORE_CACHE around every test."""
    snapshot = dict(io_store._STORE_CACHE)
    try:
        yield
    finally:
        io_store._STORE_CACHE.clear()
        io_store._STORE_CACHE.update(snapshot)


def _op(arg: object) -> Any:
    return cast('Any', arg).operator


def _runtime_ctx(op: Any = None, **extra: Any) -> dict[str, Any]:
    ctx: dict[str, Any] = {
        'ti': SimpleNamespace(
            task=op,
            dag_id='test_dag',
            run_id='run__1',
            map_index=-1,
            xcom_pull=lambda **kw: extra.get('xcom_value'),
        ),
        'ds': '2026-01-15',
        'params': {},
    }
    ctx.update(extra)
    return ctx


class _TrackingMemoryFile(MemoryFile):
    def __init__(self, fs: _IsolatedMemoryFS, path: str) -> None:
        super().__init__(fs=fs, path=path)
        self._tfs = fs
        self._discarded = False
        self.bytes_written = 0

    def write(self, data: Any) -> int:
        written = super().write(data)
        self.bytes_written += written
        return written

    def discard(self) -> None:
        self._discarded = True
        self._tfs.store.pop(str(self.path), None)

    def commit(self) -> None:
        if not self._discarded:
            super().commit()

    def close(self) -> None:
        if self._discarded:
            io.BytesIO.close(self)
            return
        super().close()


class _IsolatedMemoryFS(MemoryFileSystem):
    cachable = False

    def __init__(self) -> None:
        super().__init__(skip_instance_cache=True)
        self.store: dict[str, Any] = {}
        self.pseudo_dirs = ['']

    def _norm(self, path: str) -> str:
        norm = self._strip_protocol(path)
        return norm if norm.startswith('/') else f'/{norm}'

    def _open(
        self,
        path: str,
        mode: str = 'rb',
        block_size: int | None = None,
        autocommit: bool = True,
        cache_options: dict[str, Any] | None = None,
        **kwargs: Any,
    ) -> Any:
        norm = self._norm(path)
        if 'w' in mode:
            mem = _TrackingMemoryFile(self, norm)
            self.store[norm] = mem
            return mem
        if norm not in self.store:
            raise FileNotFoundError(norm)
        mem = self.store[norm]
        return io.BytesIO(mem.getvalue())

    def info(self, path: str, **kwargs: Any) -> dict[str, Any]:
        info = dict(super().info(path, **kwargs))
        info.setdefault('generation', 1)
        info.setdefault('version_id', 'v1')
        return info


def _attach_memory(conn_id: str = 'mem_conn') -> _IsolatedMemoryFS:
    fs = _IsolatedMemoryFS()
    attach('memory', conn_id=conn_id, fs=fs)
    return fs


def _attach_gcs(conn_id: str = 'gcs_custom') -> _IsolatedMemoryFS:
    fs = _IsolatedMemoryFS()
    attach('gs', conn_id=conn_id, fs=fs)
    return fs


class _RecordingCopy:
    def __init__(
        self,
        conn: _StreamingPGConn,
        *,
        fail_on_write: int | None = None,
    ) -> None:
        self._conn = conn
        self._fail_on_write = fail_on_write
        self._writes = 0
        self.buf = bytearray()

    def __enter__(self) -> _RecordingCopy:
        return self

    def __exit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        if exc_type is None:
            self._conn.copy_in_payloads.append(bytes(self.buf))

    def write(self, data: bytes | bytearray | memoryview) -> None:
        self._writes += 1
        if self._fail_on_write is not None and self._writes == self._fail_on_write:
            raise RuntimeError('injected copy failure')
        self.buf.extend(data)


class _StreamingCursor:
    def __init__(
        self,
        conn: _StreamingPGConn,
        *,
        name: str | None = None,
    ) -> None:
        self.conn = conn
        self.name = name
        self.description: list[tuple[Any, ...]] | None = None
        self.rowcount = 0
        self._rows: list[tuple[Any, ...]] = []
        self._idx = 0

    def __enter__(self) -> _StreamingCursor:
        return self

    def __exit__(self, *args: object) -> None:
        return None

    def execute(self, stmt: Any, params: Any = None) -> None:
        sql_text = stmt.as_string(None) if hasattr(stmt, 'as_string') else str(stmt)
        self.conn.executed.append((sql_text, params, self.name))
        if self.conn.schema_probe_description is not None and 'WHERE 1 = 0' in sql_text:
            self.description = list(self.conn.schema_probe_description)
            self._rows = []
            self._idx = 0
            return
        if self.conn.query_handler is not None:
            res = self.conn.query_handler(sql_text, params)
            if isinstance(res, dict):
                self.description = res.get('description')
                self._rows = list(res.get('rows', []))
                self.rowcount = res.get('rowcount', len(self._rows))
                self._idx = 0
                return
        self.description = (
            list(self.conn.result_description)
            if self.conn.result_description is not None
            else None
        )
        self._rows = list(self.conn.result_rows)
        self.rowcount = len(self._rows)
        self._idx = 0

    def fetchmany(self, size: int) -> list[tuple[Any, ...]]:
        self.conn.fetchmany_sizes.append(size)
        chunk = self._rows[self._idx : self._idx + size]
        self._idx += len(chunk)
        return chunk

    def fetchall(self) -> list[tuple[Any, ...]]:
        self.conn.fetchall_calls += 1
        raise AssertionError('fetchall() must not be called for streaming export')

    def fetchone(self) -> tuple[Any, ...] | None:
        if self._idx >= len(self._rows):
            return None
        row = self._rows[self._idx]
        self._idx += 1
        return row

    def copy(self, stmt: Any) -> _RecordingCopy:
        sql_text = stmt.as_string(None) if hasattr(stmt, 'as_string') else str(stmt)
        self.conn.copy_statements.append(sql_text)
        return _RecordingCopy(self.conn, fail_on_write=self.conn.fail_copy_on_write)


class _StreamingPGConn:
    def __init__(
        self,
        *,
        rows: Sequence[tuple[Any, ...]] = (),
        description: Sequence[tuple[Any, ...]] | None = None,
        schema_probe_description: Sequence[tuple[Any, ...]] | None = None,
        query_handler: Any = None,
        fail_copy_on_write: int | None = None,
        support_named_cursor: bool = True,
    ) -> None:
        self.result_rows = list(rows)
        self.result_description = description
        self.schema_probe_description = schema_probe_description
        self.query_handler = query_handler
        self.fail_copy_on_write = fail_copy_on_write
        self._support_named_cursor = support_named_cursor
        self.executed: list[tuple[str, Any, str | None]] = []
        self.cursor_names: list[str | None] = []
        self.fetchmany_sizes: list[int] = []
        self.fetchall_calls = 0
        self.copy_statements: list[str] = []
        self.copy_in_payloads: list[bytes] = []
        self.commits = 0
        self.rollbacks = 0

    def __enter__(self) -> _StreamingPGConn:
        return self

    def __exit__(self, *args: object) -> None:
        return None

    def cursor(self, name: str | None = None) -> _StreamingCursor:
        self.cursor_names.append(name)
        return _StreamingCursor(self, name=name)

    def commit(self) -> None:
        self.commits += 1

    def rollback(self) -> None:
        self.rollbacks += 1


class _UnnamedPGConn:
    def __init__(
        self, rows: Sequence[tuple[Any, ...]], description: Sequence[tuple[Any, ...]]
    ) -> None:
        self._inner = _StreamingPGConn(rows=rows, description=description)

    def __enter__(self) -> _UnnamedPGConn:
        return self

    def __exit__(self, *args: object) -> None:
        return None

    def cursor(self) -> _StreamingCursor:
        self._inner.cursor_names.append(None)
        return _StreamingCursor(self._inner, name=None)

    def commit(self) -> None:
        self._inner.commit()

    def rollback(self) -> None:
        self._inner.rollback()


class _FakePGBackend:
    dialect = 'postgres'

    def __init__(
        self,
        conn: _StreamingPGConn,
        *,
        exists: bool = False,
        schema: dict[str, str] | None = None,
        session_conn: _StreamingPGConn | None = None,
    ) -> None:
        self._conn = conn
        self._session_conn = session_conn
        self._table_exists = exists
        self._table_schema = dict(schema or {})
        self.timeouts_applied = 0
        self.rollback_cur_calls = 0

    def _get_hook(self) -> SimpleNamespace:
        return SimpleNamespace(get_conn=lambda: self._conn)

    def _apply_timeouts(self, cur: Any) -> None:
        self.timeouts_applied += 1

    def _exists(self, cur: Any, target: Table) -> bool:
        return self._table_exists

    def _schema(self, cur: Any, target: Table) -> dict[str, str]:
        return dict(self._table_schema)

    @contextmanager
    def _cur(self, *, commit: bool = False) -> Generator[_StreamingCursor]:
        with self._conn.cursor() as cur:
            try:
                yield cur
                if commit:
                    self._conn.commit()
            except BaseException:
                self._conn.rollback()
                raise

    @contextmanager
    def _rollback_cur(self) -> Generator[_StreamingCursor]:
        self.rollback_cur_calls += 1
        with self._conn.cursor() as cur:
            try:
                yield cur
            finally:
                self._conn.rollback()


class _FakeLoadJob:
    def __init__(
        self,
        *,
        output_rows: int = 0,
        error: Exception | None = None,
    ) -> None:
        self.output_rows = output_rows
        self._error = error
        self.result_calls = 0

    def result(self, timeout: float | None = None) -> _FakeLoadJob:
        self.result_calls += 1
        if self._error is not None:
            raise self._error
        return self


class _FakeBQClient:
    def __init__(
        self,
        *,
        project: str = 'proj',
        query_job: Any = None,
        table_schemas: dict[str, list[bq.SchemaField]] | None = None,
        fail_load_call: int | None = None,
        fail_copy: Exception | None = None,
    ) -> None:
        self.project = project
        self.query_job = query_job
        self.table_schemas: dict[str, list[bq.SchemaField]] = dict(table_schemas or {})
        self.fail_load_call = fail_load_call
        self.fail_copy = fail_copy
        self.queries: list[tuple[str, Any, str | None]] = []
        self.uri_loads: list[tuple[list[str], str, Any, str | None]] = []
        self.file_loads: list[tuple[bytes, str, Any, str | None]] = []
        self.copy_calls: list[tuple[str, str, Any, str | None]] = []
        self.deleted_tables: list[tuple[str, bool]] = []
        self.updated_tables: list[tuple[str, list[str]]] = []

    def query(
        self,
        sql_text: str,
        job_config: Any = None,
        location: str | None = None,
    ) -> Any:
        self.queries.append((sql_text, job_config, location))
        return self.query_job

    def load_table_from_uri(
        self,
        source_uris: Sequence[str],
        destination: str,
        job_config: Any = None,
        location: str | None = None,
    ) -> _FakeLoadJob:
        uris = list(source_uris)
        self.uri_loads.append((uris, destination, job_config, location))
        return _FakeLoadJob(output_rows=len(uris))

    def load_table_from_file(
        self,
        file_obj: io.IOBase,
        destination: str,
        job_config: Any = None,
        location: str | None = None,
    ) -> _FakeLoadJob:
        payload = file_obj.read()
        self.file_loads.append((payload, destination, job_config, location))
        if (
            self.fail_load_call is not None
            and len(self.file_loads) == self.fail_load_call
        ):
            raise RuntimeError('injected bq load failure')
        pf = pq.ParquetFile(io.BytesIO(payload))
        cols = [bq.SchemaField(f.name, 'STRING') for f in pf.schema_arrow]
        if destination not in self.table_schemas:
            self.table_schemas[destination] = cols
        elif (
            job_config is not None
            and getattr(job_config, 'schema_update_options', None)
            and bq.SchemaUpdateOption.ALLOW_FIELD_ADDITION
            in job_config.schema_update_options
        ):
            existing = {f.name.lower() for f in self.table_schemas[destination]}
            self.table_schemas[destination] = [
                *self.table_schemas[destination],
                *[f for f in cols if f.name.lower() not in existing],
            ]
        return _FakeLoadJob(output_rows=int(pf.metadata.num_rows))

    def get_table(self, table_id: str) -> SimpleNamespace:
        return SimpleNamespace(
            table_id=table_id,
            schema=list(self.table_schemas.get(table_id, [])),
        )

    def update_table(self, table: Any, fields: list[str]) -> Any:
        self.table_schemas[table.table_id] = list(table.schema)
        self.updated_tables.append((table.table_id, list(fields)))
        return table

    def copy_table(
        self,
        source: str,
        destination: str,
        job_config: Any = None,
        location: str | None = None,
    ) -> _FakeLoadJob:
        self.copy_calls.append((source, destination, job_config, location))
        if self.fail_copy is not None:
            raise self.fail_copy
        return _FakeLoadJob(output_rows=7)

    def delete_table(self, table_id: str, *, not_found_ok: bool = False) -> None:
        self.deleted_tables.append((table_id, not_found_ok))


class _FakeBQBackend:
    dialect = 'bigquery'

    def __init__(
        self,
        client: _FakeBQClient,
        *,
        exists: bool = False,
        location: str = 'US',
        job_timeout_ms: int | None = 15_000,
    ) -> None:
        self._client = client
        self._exists = exists
        self._location = location
        self.job_timeout_ms = job_timeout_ms
        self.last_dry: bool | None = None

    def _read_ctx(self) -> tuple[_FakeBQClient, str]:
        return self._client, self._location

    def _ctx(self, target: Table) -> tuple[_FakeBQClient, str, str]:
        return (
            self._client,
            target.bigquery_table_id(default_project='proj'),
            self._location,
        )

    def _qcfg(self, qp: Any = None, *, dry: bool = False) -> SimpleNamespace:
        self.last_dry = dry
        return SimpleNamespace(query_parameters=qp, dry_run=dry)

    def table_exists(self, target: Table) -> bool:
        return self._exists


def _write_parquet_file(path: Path, table: pa.Table) -> ObjectStoragePath:
    path.parent.mkdir(parents=True, exist_ok=True)
    pq.write_table(table, path)
    return ObjectStoragePath(f'file://{path}')


def _read_parquet_tables(paths: Sequence[str | Path]) -> list[pa.Table]:
    return [pq.read_table(str(p).removeprefix('file://')) for p in paths]


def _run_python_subprocess(
    code: str,
    *,
    env: dict[str, str] | None = None,
    timeout: int = 120,
) -> subprocess.CompletedProcess[str]:
    merged_env = os.environ.copy()
    merged_env.update(env or {})
    result = subprocess.run(  # noqa: S603
        [sys.executable, '-c', code],
        capture_output=True,
        text=True,
        env=merged_env,
        timeout=timeout,
        check=False,
    )
    if result.returncode != 0:
        pytest.fail(
            f'Subprocess exited with {result.returncode}\n'
            f'STDOUT tail:\n{result.stdout[-2000:]}\n'
            f'STDERR tail:\n{result.stderr[-4000:]}'
        )
    return result


class TestImportIsolation:
    """Verify _file_io.py keeps heavy and cloud dependencies lazy."""

    def test_file_io_ast_has_no_top_level_heavy_or_cloud_imports(self) -> None:
        tree = ast.parse(_FILE_IO_SRC.read_text(encoding='utf-8'))
        imported: list[str] = []
        for node in tree.body:
            if isinstance(node, ast.Import):
                imported.extend(alias.name for alias in node.names)
            elif isinstance(node, ast.ImportFrom) and node.module:
                imported.append(node.module)
        bad = [
            mod
            for mod in imported
            if any(
                mod == prefix or mod.startswith(f'{prefix}.')
                for prefix in _FORBIDDEN_FILE_IO_IMPORTS
            )
        ]
        assert bad == []

    def test_subprocess_import_isolation(self) -> None:
        script = f"""
import json, sys
import airsql
import airsql.decorators
import airsql.operators
import airsql._file_io

forbidden = {list(_FORBIDDEN_SUBPROCESS_MODULES)!r}
leaked = sorted(
    m for m in sys.modules
    if any(m == f or m.startswith(f + '.') for f in forbidden)
)
print(json.dumps({{'leaked': leaked}}))
"""
        proc = _run_python_subprocess(script)
        data = json.loads(proc.stdout.strip().splitlines()[-1])
        assert data['leaked'] == []

    def test_missing_pyarrow_raises_missing_extra_error(self) -> None:
        script = """
import sys
from pathlib import Path
from airsql._extras import MissingExtraError
from airsql._file_io import ExportOptions, LoadOptions, export_sql_to_parquet, load_parquet_to_table
from airsql.table import Table

class _BlockPyArrow:
    def find_spec(self, fullname, path, target=None):
        if fullname == 'pyarrow' or fullname.startswith('pyarrow.'):
            raise ModuleNotFoundError("No module named 'pyarrow'", name='pyarrow')
        return None

sys.meta_path.insert(0, _BlockPyArrow())

class _StubBQ:
    dialect = 'bigquery'

try:
    export_sql_to_parquet(_StubBQ(), 'SELECT 1', 'file:///tmp/x.parquet', options=ExportOptions())
except MissingExtraError as exc:
    assert 'airsql[dataframe]' in str(exc), str(exc)
else:
    raise AssertionError('export_sql_to_parquet did not raise MissingExtraError')

try:
    load_parquet_to_table(
        _StubBQ(),
        Table(conn_id='c', table_name='p.d.t', db_type='bigquery'),
        'file:///tmp/x.parquet',
        options=LoadOptions(dry_run=True),
    )
except MissingExtraError:
    raise AssertionError('dry_run load should not require pyarrow')

print('MISSING_PYARROW_OK')
"""
        proc = _run_python_subprocess(script)
        assert 'MISSING_PYARROW_OK' in proc.stdout


class TestDecoratorLifecycleAndMetadata:
    """Parse-time safety, serialization, mapping, definition, assets, and rendering."""

    def test_parse_time_safety(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        calls: list[str] = []
        reads: list[str] = []
        conns: list[str] = []
        sql_file = tmp_path / 'query.sql'
        sql_file.write_text('SELECT 1 AS id', encoding='utf-8')
        orig_read_text = Path.read_text

        def _spy_read(self: Path, *args: Any, **kwargs: Any) -> str:
            if str(self).endswith('.sql'):
                reads.append(str(self))
            return orig_read_text(self, *args, **kwargs)

        def _refuse_conn(cls: Any, conn_id: str) -> Any:
            conns.append(conn_id)
            raise RuntimeError(f'unexpected connection lookup: {conn_id}')

        monkeypatch.setattr(Path, 'read_text', _spy_read)
        monkeypatch.setattr(BaseHook, 'get_connection', classmethod(_refuse_conn))

        with DAG(dag_id='parse_safe', schedule=None, catchup=False):

            @sql.export(
                path=f'file://{tmp_path}/out.parquet',
                source_conn='postgres_conn',
                sql_file=str(sql_file),
            )
            def exp_fn() -> str:
                calls.append('exp')
                return 'SELECT 1'

            @sql.load(output_table=_DST_PG)
            def load_via_arg(src: Any) -> Any:
                calls.append('load_arg')
                return src

            ref = exp_fn()

            @sql.load(output_table=_DST_PG, path=ref)
            def load_via_kwarg() -> Any:
                calls.append('load_kwarg')
                return 'never'

            load_via_arg(ref)
            load_via_kwarg()

        assert calls == []
        assert reads == []
        assert conns == []

    def test_upstream_task_ids_before_and_after_serialization(
        self, tmp_path: Path
    ) -> None:
        with DAG(dag_id='serde_deps', schedule=None, catchup=False) as dag:

            @sql.export(
                path=f'file://{tmp_path}/orders.parquet',
                source_conn='postgres_conn',
            )
            def export_task() -> str:
                return 'SELECT 1 AS id'

            @sql.load(output_table=_DST_PG)
            def load_arg(src: Any) -> Any:
                return src

            exported = export_task()

            @sql.load(output_table=_DST_PG, path=exported)
            def load_kwarg() -> None:
                return None

            la = load_arg(exported)
            lk = load_kwarg()

        assert _op(la).upstream_task_ids == {'export_task'}
        assert _op(lk).upstream_task_ids == {'export_task'}

        blob = DagSerialization.to_dict(dag)
        restored = DagSerialization.from_dict(blob)
        assert restored.task_dict['load_arg'].upstream_task_ids == {'export_task'}
        assert restored.task_dict['load_kwarg'].upstream_task_ids == {'export_task'}

    def test_op_args_op_kwargs_and_dynamic_task_mapping(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        captured: list[tuple[str, int, str]] = []
        target_file = _write_parquet_file(
            tmp_path / 'sample.parquet',
            pa.table({'id': [1]}),
        )
        fake_bk = _FakePGBackend(_StreamingPGConn())
        monkeypatch.setattr(ops_mod, 'resolve_backend', lambda *a, **kw: fake_bk)

        with DAG(dag_id='args_and_map', schedule=None, catchup=False):

            @sql.load(output_table=_DST_PG)
            def load_task(region: str, *, b: int) -> ObjectStoragePath:
                captured.append((region, b, target_file.as_uri()))
                return target_file

            @sql.export(
                path=f'file://{tmp_path}/part_{{{{ ds }}}}.parquet',
                source_conn='postgres_conn',
            )
            def mapped_export(region: str) -> str:
                return f"SELECT '{region}' AS region"

            @sql.load(output_table=_DST_PG)
            def mapped_load(src: str) -> str:
                return src

            called = load_task('A', b=3)
            m_exp = mapped_export.partial().expand(region=['us', 'eu'])
            m_load = mapped_load.partial().expand(src=['a.parquet', 'b.parquet'])

        load_op = _op(called)
        assert load_op.op_args == ('A',)
        assert load_op.op_kwargs == {'b': 3}
        assert load_op.execute(_runtime_ctx(load_op)) == str(_DST_PG)
        assert captured == [('A', 3, target_file.as_uri())]

        assert _op(m_exp).is_mapped
        assert _op(m_load).is_mapped

    def test_definition_and_inspect_static(self, tmp_path: Path) -> None:
        with DAG(dag_id='defs_dag', schedule=None, catchup=False):

            @sql.export(
                path=f'file://{tmp_path}/out.parquet',
                source_conn='postgres_conn',
                source_table=_SRC_PG,
            )
            def exp_fn(region: str) -> str:
                return f"SELECT '{region}' AS region"

            @sql.load(
                output_table=_DST_PG,
                if_exists='truncate',
                timestamp_column='loaded_at',
            )
            def load_fn(src: Any) -> Any:
                return src

            called_exp = exp_fn('br')
            called_load = load_fn(called_exp)
            mapped_exp = exp_fn.partial().expand(region=['br', 'us'])
            mapped_load = load_fn.partial().expand(src=['a.parquet', 'b.parquet'])

        exp_def = _op(called_exp).definition
        load_def = _op(called_load).definition
        assert isinstance(exp_def, SQLTransformationDefinition)
        assert isinstance(load_def, SQLTransformationDefinition)
        assert exp_def.operation == 'export'
        assert load_def.operation == 'load'
        assert load_def.timestamp_column == 'loaded_at'
        assert json.loads(json.dumps(exp_def.to_dict()))['operation'] == 'export'
        assert json.loads(json.dumps(load_def.to_dict()))['operation'] == 'load'

        assert get_sql_definition(exp_fn).operation == 'export'
        assert get_sql_definition(load_fn).operation == 'load'
        for target, expected_op in (
            (called_exp, 'export'),
            (called_load, 'load'),
            (exp_fn, 'export'),
            (load_fn, 'load'),
            (mapped_exp, 'export'),
            (mapped_load, 'load'),
        ):
            insp = inspect_static(target)
            insp_dict = json.loads(json.dumps(insp.to_dict()))
            assert insp_dict['operation'] == expected_op
            assert insp_dict['provider_kind'] == 'callable'
            assert insp_dict['sql_status'] == 'unresolved'

    def test_openlineage_inlets_and_outlets_clean_and_no_cwd_leak(self) -> None:
        with DAG(dag_id='lineage_dag', schedule=None, catchup=False):

            @sql.export(
                path=ObjectStoragePath('gs://my_conn@bucket/dir/out.parquet'),
                source_conn='postgres_conn',
            )
            def exp_static() -> str:
                return 'SELECT 1'

            @sql.export(
                path='gs://bkt/{{ ds }}/a.parquet',
                source_conn='postgres_conn',
            )
            def exp_templated() -> str:
                return 'SELECT 1'

            @sql.export(
                path='{{ params.path }}',
                source_conn='postgres_conn',
            )
            def exp_schemeless() -> str:
                return 'SELECT 1'

            @sql.load(
                output_table=_DST_PG,
                path=ObjectStoragePath('gs://my_conn@bucket/dir/in.parquet'),
            )
            def load_static() -> None:
                return None

            @sql.load(
                output_table=_DST_PG,
                path='gs://bkt/{{ ds }}/a.parquet',
            )
            def load_templated() -> None:
                return None

            @sql.load(
                output_table=_DST_PG,
                path='{{ params.path }}',
            )
            def load_schemeless() -> None:
                return None

            es, et, esc = exp_static(), exp_templated(), exp_schemeless()
            ls, lt, lsc = load_static(), load_templated(), load_schemeless()

        assert [a.uri for a in _op(es).outlets] == ['gs://bucket/dir/out.parquet']
        assert _op(et).outlets == []
        assert _op(esc).outlets == []
        assert [a.uri for a in _op(ls).inlets] == ['gs://bucket/dir/in.parquet']
        assert _op(lt).inlets == []
        assert _op(lsc).inlets == []
        assert len(_op(ls).outlets) == 1

    def test_templated_object_storage_path_and_no_double_render(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        static_path = ObjectStoragePath(
            f'file://{tmp_path}/static.parquet',
            conn_id='mem_conn',
            custom_opt='keep',
        )
        rendered_static = ops_mod._render_storage_path(static_path, lambda s: s)
        assert rendered_static is static_path

        templated_path = ObjectStoragePath(
            f'file://{tmp_path}/{{{{ ds }}}}/{{{{ region }}}}.parquet',
            conn_id='mem_conn',
            custom_opt='keep',
        )
        rendered_dyn = ops_mod._render_storage_path(
            templated_path,
            lambda s: s.replace('{{ ds }}', '2026-01-15').replace('{{ region }}', 'br'),
        )
        assert isinstance(rendered_dyn, ObjectStoragePath)
        assert rendered_dyn.conn_id == 'mem_conn'
        assert rendered_dyn.storage_options.get('custom_opt') == 'keep'
        assert rendered_dyn.as_uri() == f'file://{tmp_path}/2026-01-15/br.parquet'

        render_calls: list[str] = []
        orig_render = ops_mod._render_storage_path

        def _spy_render(value: Any, render_fn: Any) -> Any:
            render_calls.append(str(value))
            return orig_render(value, render_fn)

        monkeypatch.setattr(ops_mod, '_render_storage_path', _spy_render)
        monkeypatch.setattr(
            file_io,
            'export_sql_to_parquet',
            lambda bk, q, p, **kw: SimpleNamespace(
                ref=build_export_ref(
                    path=str(p),
                    sharded=False,
                    shard_count=1,
                    row_count=1,
                    storage_conn_id=None,
                    dry_run=False,
                ),
                summary=SimpleNamespace(to_log_summary=lambda: 'ok'),
                written_uris=(str(p),),
            ),
        )
        monkeypatch.setattr(
            ops_mod,
            'resolve_backend',
            lambda *a, **kw: _FakePGBackend(_StreamingPGConn()),
        )

        with DAG(dag_id='render_once', schedule=None, catchup=False):

            @sql.export(
                path=f'file://{tmp_path}/{{{{ env }}}}/{{{{ ds }}}}/{{{{ region }}}}.parquet',
                source_conn='postgres_conn',
                env='prod',
            )
            def exp_fn(region: str) -> str:
                return f"SELECT '{region}' AS region"

            handle = exp_fn('latam')

        op = _op(handle)
        ctx = _runtime_ctx(op)
        op.render_template_fields(ctx)
        ref = op.execute(ctx)
        assert ref['path'] == f'file://{tmp_path}/prod/2026-01-15/latam.parquet'
        assert len(render_calls) == 1

    def test_load_with_explicit_path_never_calls_decorated_body(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        src = _write_parquet_file(tmp_path / 'explicit.parquet', pa.table({'id': [1]}))
        monkeypatch.setattr(
            ops_mod,
            'resolve_backend',
            lambda *a, **kw: _FakePGBackend(_StreamingPGConn()),
        )
        invoked: list[bool] = []

        with DAG(dag_id='skip_body', schedule=None, catchup=False):

            @sql.load(output_table=_DST_PG, path=src)
            def load_fn() -> str:
                invoked.append(True)
                raise AssertionError('decorated body must not run when path= is given')

            handle = load_fn()

        assert _op(handle).execute(_runtime_ctx(_op(handle))) == str(_DST_PG)
        assert invoked == []


class TestIncrementalExportAndSharding:
    """Streaming fetches, shard rotation, storage portability, BQ, and edge cases."""

    def test_postgres_multi_batch_streaming_and_named_cursor(
        self, tmp_path: Path
    ) -> None:
        rows = [(i, f'row-{i}') for i in range(7)]
        desc = [
            ('id', 20, None, None, None, None, None),
            ('name', 25, None, None, None, None, None),
        ]
        conn = _StreamingPGConn(rows=rows, description=desc)
        backend = _FakePGBackend(conn)
        out = tmp_path / 'stream.parquet'

        res = export_sql_to_parquet(
            cast('Any', backend),
            'SELECT id, name FROM public.items',
            f'file://{out}',
            options=ExportOptions(batch_size=2),
        )

        assert res.ref['row_count'] == 7
        assert res.ref['shard_count'] == 1
        assert conn.fetchall_calls == 0
        assert conn.fetchmany_sizes == [2, 2, 2, 2, 2]
        assert any(
            name and name.startswith('_airsql_exp_') for name in conn.cursor_names
        )
        assert any(
            sql_text == 'SET LOCAL TRANSACTION READ ONLY'
            for sql_text, _, _ in conn.executed
        )
        assert conn.rollbacks == 1
        assert pq.read_table(out).to_pydict() == {
            'id': [0, 1, 2, 3, 4, 5, 6],
            'name': [f'row-{i}' for i in range(7)],
        }

        unnamed_conn = _UnnamedPGConn(rows=rows[:2], description=desc)
        unnamed_bk = _FakePGBackend(cast('Any', unnamed_conn))
        export_sql_to_parquet(
            cast('Any', unnamed_bk),
            'SELECT id, name FROM public.items',
            f'file://{tmp_path / "unnamed.parquet"}',
            options=ExportOptions(batch_size=2),
        )
        assert unnamed_conn._inner.cursor_names[-1] is None

    def test_postgres_session_conn_skips_set_local_readonly(
        self, tmp_path: Path
    ) -> None:
        rows = [(1, 'a')]
        desc = [
            ('id', 20, None, None, None, None, None),
            ('name', 25, None, None, None, None, None),
        ]
        session_conn = _StreamingPGConn(rows=rows, description=desc)
        unused_conn = _StreamingPGConn()
        backend = _FakePGBackend(unused_conn, session_conn=session_conn)
        out = tmp_path / 'session.parquet'

        export_sql_to_parquet(
            cast('Any', backend),
            'SELECT id, name FROM public.items',
            f'file://{out}',
            options=ExportOptions(batch_size=5),
        )

        executed_sql = [s for s, _, _ in session_conn.executed]
        assert 'SET LOCAL TRANSACTION READ ONLY' not in executed_sql
        assert any(s.startswith('SAVEPOINT _airsql_exp_sp_') for s in executed_sql)
        assert any(
            s.startswith('RELEASE SAVEPOINT _airsql_exp_sp_') for s in executed_sql
        )
        assert unused_conn.executed == []

    def test_multi_shard_max_rows_and_size_and_patterns(self, tmp_path: Path) -> None:
        desc = [
            ('id', 20, None, None, None, None, None),
            ('payload', 25, None, None, None, None, None),
        ]
        rows = [(i, f'payload-{i:04d}-' + ('x' * 80)) for i in range(10)]
        backend = _FakePGBackend(_StreamingPGConn(rows=rows, description=desc))

        res_rows = export_sql_to_parquet(
            cast('Any', backend),
            'SELECT id, payload FROM public.orders',
            f'file://{tmp_path / "by_rows" / "orders.parquet"}',
            options=ExportOptions(batch_size=2, max_rows_per_file=3),
        )
        assert res_rows.ref['sharded'] is True
        assert res_rows.ref['shard_count'] == 4
        assert res_rows.ref['row_count'] == 10
        assert '/orders-' in res_rows.ref['path']
        assert res_rows.ref['path'].endswith('-*.parquet')
        assert list(res_rows.written_uris) == sorted(res_rows.written_uris)
        assert [t.num_rows for t in _read_parquet_tables(res_rows.written_uris)] == [
            3,
            3,
            3,
            1,
        ]

        res_size = export_sql_to_parquet(
            cast('Any', backend),
            'SELECT id, payload FROM public.orders',
            f'file://{tmp_path / "by_size" / "orders.parquet"}',
            options=ExportOptions(batch_size=2, shard_size_mb=0.0001),
        )
        assert res_size.ref['sharded'] is True
        assert res_size.ref['shard_count'] > 1
        assert res_size.ref['row_count'] == 10

        res_dir = export_sql_to_parquet(
            cast('Any', backend),
            'SELECT id, payload FROM public.orders',
            f'file://{tmp_path / "dir_prefix"}/',
            options=ExportOptions(batch_size=5, max_rows_per_file=5),
        )
        assert '/part-' in res_dir.ref['path']
        assert res_dir.ref['path'].endswith('-*.parquet')
        assert '/part-' in res_dir.written_uris[0]
        assert res_dir.written_uris[0].endswith('-00000.parquet')

        res_glob = export_sql_to_parquet(
            cast('Any', backend),
            'SELECT id, payload FROM public.orders',
            f'file://{tmp_path / "glob_tpl"}/orders-*.parquet',
            options=ExportOptions(batch_size=5, max_rows_per_file=5),
        )
        assert '/orders-' in res_glob.ref['path']
        assert res_glob.ref['path'].endswith('-*.parquet')
        assert '/orders-' in res_glob.written_uris[0]
        assert res_glob.written_uris[0].endswith('-00000.parquet')

    def test_storage_portability_file_and_memory_fs(self, tmp_path: Path) -> None:
        desc = [
            ('id', 20, None, None, None, None, None),
            ('name', 25, None, None, None, None, None),
        ]
        rows = [(1, 'alice'), (2, 'bob')]
        exp_bk = _FakePGBackend(_StreamingPGConn(rows=rows, description=desc))

        file_res = export_sql_to_parquet(
            cast('Any', exp_bk),
            'SELECT id, name FROM public.u',
            f'file://{tmp_path / "local.parquet"}',
            options=ExportOptions(batch_size=2),
        )
        load_file_conn = _StreamingPGConn()
        load_parquet_to_table(
            cast('Any', _FakePGBackend(load_file_conn)),
            _DST_PG,
            file_res.ref,
            options=LoadOptions(if_exists='replace'),
        )
        assert load_file_conn.copy_in_payloads

        _attach_memory('mem_conn')
        mem_dest = ObjectStoragePath('memory://mem_conn@bucket/exports/u.parquet')
        mem_res = export_sql_to_parquet(
            cast('Any', exp_bk),
            'SELECT id, name FROM public.u',
            mem_dest,
            options=ExportOptions(batch_size=2),
        )
        assert 'mem_conn@' not in mem_res.ref['path']
        assert mem_res.ref['storage_conn_id'] == 'mem_conn'
        assert mem_res.ref['row_count'] == 2

        load_mem_conn = _StreamingPGConn()
        load_res = load_parquet_to_table(
            cast('Any', _FakePGBackend(load_mem_conn)),
            _DST_PG,
            mem_res.ref,
            options=LoadOptions(if_exists='replace'),
        )
        assert load_res.summary.rows_extracted == 2
        assert load_mem_conn.copy_in_payloads

    def test_bigquery_streaming_pages_arrow_iterable_and_fallback_job(
        self, tmp_path: Path
    ) -> None:
        bq_schema = [
            bq.SchemaField('num_col', 'NUMERIC', precision=38, scale=9),
            bq.SchemaField('bignum_col', 'BIGNUMERIC', precision=76, scale=38),
            bq.SchemaField('ts_col', 'TIMESTAMP'),
            bq.SchemaField('dt_col', 'DATETIME'),
            bq.SchemaField('date_col', 'DATE'),
            bq.SchemaField('tags', 'STRING', mode='REPEATED'),
        ]
        sample_row = (
            Decimal('12345678901234567890123.123456789'),
            Decimal('1.25'),
            datetime(2026, 1, 15, 12, 0, tzinfo=UTC),
            datetime(2026, 1, 15, 9, 0),  # noqa: DTZ001
            date(2026, 1, 15),
            ['a', 'b'],
        )
        null_row = (None, None, None, None, None, None)

        class _PagesIter:
            schema = bq_schema
            pages = ([sample_row], [null_row])

        class _PagesJob:
            schema = bq_schema

            def result(
                self, page_size: int | None = None, timeout: float | None = None
            ) -> _PagesIter:
                assert page_size == 1
                assert timeout is not None
                return _PagesIter()

        res_pages = export_sql_to_parquet(
            cast('Any', _FakeBQBackend(_FakeBQClient(query_job=_PagesJob()))),
            'SELECT * FROM ds.t',
            f'file://{tmp_path / "bq_pages.parquet"}',
            options=ExportOptions(batch_size=1),
        )
        tbl_pages = pq.read_table(res_pages.written_uris[0].removeprefix('file://'))
        assert tbl_pages.num_rows == 2
        assert tbl_pages.column('num_col').to_pylist() == [
            Decimal('12345678901234567890123.123456789'),
            None,
        ]
        assert tbl_pages.column('tags').to_pylist() == ['["a", "b"]', None]

        arrow_batch = pa.record_batch({
            'num_col': pa.array([Decimal('1.5'), None], type=pa.decimal128(38, 9)),
            'bignum_col': pa.array([Decimal('2.5'), None], type=pa.decimal256(76, 38)),
            'ts_col': pa.array(
                [datetime(2026, 1, 15, 12, 0, tzinfo=UTC), None],
                type=pa.timestamp('us', tz='UTC'),
            ),
            'dt_col': pa.array(
                [datetime(2026, 1, 15, 9, 0), None],  # noqa: DTZ001
                type=pa.timestamp('us'),
            ),
            'date_col': pa.array([date(2026, 1, 15), None], type=pa.date32()),
            'tags': pa.array([['x', 'y'], None], type=pa.list_(pa.string())),
        })

        class _ArrowIter:
            schema = bq_schema

            def to_arrow_iterable(self) -> list[pa.RecordBatch]:
                return [arrow_batch]

        class _ArrowJob:
            schema = bq_schema

            def result(
                self, page_size: int | None = None, timeout: float | None = None
            ) -> _ArrowIter:
                return _ArrowIter()

        res_arrow = export_sql_to_parquet(
            cast('Any', _FakeBQBackend(_FakeBQClient(query_job=_ArrowJob()))),
            'SELECT * FROM ds.t',
            f'file://{tmp_path / "bq_arrow.parquet"}',
            options=ExportOptions(batch_size=10),
        )
        tbl_arrow = pq.read_table(res_arrow.written_uris[0].removeprefix('file://'))
        assert tbl_arrow.column('tags').to_pylist() == ['["x", "y"]', None]

        fallback_job = FakeBQJob(rows=[sample_row, null_row], schema=bq_schema)
        res_fallback = export_sql_to_parquet(
            cast('Any', _FakeBQBackend(_FakeBQClient(query_job=fallback_job))),
            'SELECT * FROM ds.t',
            f'file://{tmp_path / "bq_fallback.parquet"}',
            options=ExportOptions(batch_size=1),
        )
        assert res_fallback.ref['row_count'] == 2

    def test_high_precision_decimal_non_finite_and_bad_schemas(
        self, tmp_path: Path
    ) -> None:
        hi_val = Decimal('12345678901234567890123.123456789')
        desc_num = [('amt', 1700, None, None, None, None, None)]
        res = export_sql_to_parquet(
            cast(
                'Any',
                _FakePGBackend(
                    _StreamingPGConn(rows=[(hi_val,)], description=desc_num)
                ),
            ),
            'SELECT amt FROM public.t',
            f'file://{tmp_path / "dec.parquet"}',
            options=ExportOptions(),
        )
        tbl = pq.read_table(res.written_uris[0].removeprefix('file://'))
        assert tbl.schema.field('amt').type == pa.decimal128(38, 9)
        assert tbl.column('amt').to_pylist() == [hi_val]

        with pytest.raises(ValueError, match='Non-finite Decimal'):
            export_sql_to_parquet(
                cast(
                    'Any',
                    _FakePGBackend(
                        _StreamingPGConn(rows=[(Decimal('NaN'),)], description=desc_num)
                    ),
                ),
                'SELECT amt FROM public.t',
                f'file://{tmp_path / "nan.parquet"}',
                options=ExportOptions(),
            )

        dup_desc = [
            ('id', 20, None, None, None, None, None),
            ('id', 20, None, None, None, None, None),
        ]
        with pytest.raises(ValueError, match='duplicate column'):
            export_sql_to_parquet(
                cast(
                    'Any',
                    _FakePGBackend(
                        _StreamingPGConn(rows=[(1, 2)], description=dup_desc)
                    ),
                ),
                'SELECT 1 AS id, 2 AS id',
                f'file://{tmp_path / "dup.parquet"}',
                options=ExportOptions(),
            )

        with pytest.raises(ValueError, match='no columns'):
            export_sql_to_parquet(
                cast('Any', _FakePGBackend(_StreamingPGConn(rows=[], description=[]))),
                'SELECT 1',
                f'file://{tmp_path / "nocols.parquet"}',
                options=ExportOptions(),
            )

    def test_dry_run_postgres_and_bigquery(self, tmp_path: Path) -> None:
        pg_conn = _StreamingPGConn()
        pg_bk = _FakePGBackend(pg_conn)
        pg_out = tmp_path / 'dry_pg.parquet'
        pg_res = export_sql_to_parquet(
            cast('Any', pg_bk),
            'SELECT 1 AS id',
            f'file://{pg_out}',
            options=ExportOptions(dry_run=True),
        )
        assert pg_res.ref['dry_run'] is True
        assert pg_res.written_uris == ()
        assert not pg_out.exists()
        assert pg_bk.rollback_cur_calls == 1
        assert any(s.startswith('EXPLAIN ') for s, _, _ in pg_conn.executed)

        bq_client = _FakeBQClient()
        bq_bk = _FakeBQBackend(bq_client)
        bq_out = tmp_path / 'dry_bq.parquet'
        bq_res = export_sql_to_parquet(
            cast('Any', bq_bk),
            'SELECT 1 AS id',
            f'file://{bq_out}',
            options=ExportOptions(dry_run=True),
        )
        assert bq_res.ref['dry_run'] is True
        assert bq_res.written_uris == ()
        assert bq_bk.last_dry is True
        assert len(bq_client.queries) == 1
        assert not bq_out.exists()


class TestLoadSemanticsAndRetries:
    """Load modes, empty exports, schema evolution, BQ paths, and retry safety."""

    @pytest.mark.parametrize('if_exists', ['append', 'replace', 'truncate'])
    def test_load_modes_postgres_and_bigquery(
        self, tmp_path: Path, if_exists: str
    ) -> None:
        src = _write_parquet_file(
            tmp_path / f'{if_exists}.parquet', pa.table({'id': [1, 2]})
        )
        pg_conn = _StreamingPGConn()
        pg_bk = _FakePGBackend(pg_conn, exists=True, schema={'id': 'bigint'})
        load_parquet_to_table(
            cast('Any', pg_bk),
            _DST_PG,
            src,
            options=LoadOptions(if_exists=if_exists),
        )
        sqls = [s for s, _, _ in pg_conn.executed]
        if if_exists == 'replace':
            assert any(s.startswith('DROP TABLE IF EXISTS') for s in sqls)
        elif if_exists == 'truncate':
            assert any(s.startswith('TRUNCATE TABLE') for s in sqls)
        assert pg_conn.copy_in_payloads

        bq_client = _FakeBQClient()
        bq_bk = _FakeBQBackend(bq_client, exists=True)
        load_parquet_to_table(
            cast('Any', bq_bk),
            _DST_BQ,
            src,
            options=LoadOptions(if_exists=if_exists),
        )
        expected_wd = 'WRITE_APPEND' if if_exists == 'append' else 'WRITE_TRUNCATE'
        assert bq_client.file_loads[0][2].write_disposition == expected_wd

    def test_load_fail_mode_and_input_forms_and_rejections(
        self, tmp_path: Path
    ) -> None:
        p1 = _write_parquet_file(tmp_path / 'a.parquet', pa.table({'id': [1]}))
        p2 = _write_parquet_file(tmp_path / 'b.parquet', pa.table({'id': [2]}))

        pg_fail = _FakePGBackend(
            _StreamingPGConn(), exists=True, schema={'id': 'bigint'}
        )
        with pytest.raises(ValueError, match='already exists'):
            load_parquet_to_table(
                cast('Any', pg_fail), _DST_PG, p1, options=LoadOptions(if_exists='fail')
            )

        bq_fail = _FakeBQBackend(_FakeBQClient(), exists=True)
        with pytest.raises(ValueError, match='already exists'):
            load_parquet_to_table(
                cast('Any', bq_fail), _DST_BQ, p1, options=LoadOptions(if_exists='fail')
            )

        valid_ref = build_export_ref(
            path=p1.as_uri(),
            sharded=False,
            shard_count=1,
            row_count=1,
            storage_conn_id=None,
            dry_run=False,
        )
        for source in (
            valid_ref,
            p1,
            p1.as_uri(),
            f'file://{tmp_path}/*.parquet',
            [p1, p2],
        ):
            conn = _StreamingPGConn()
            load_parquet_to_table(
                cast('Any', _FakePGBackend(conn)),
                _DST_PG,
                source,
                options=LoadOptions(if_exists='replace'),
            )
            assert conn.copy_in_payloads

        with pytest.raises(ValueError, match='Directory-only'):
            load_parquet_to_table(
                cast('Any', _FakePGBackend(_StreamingPGConn())),
                _DST_PG,
                f'file://{tmp_path}/',
                options=LoadOptions(),
            )
        with pytest.raises(ValueError, match='must not be empty'):
            load_parquet_to_table(
                cast('Any', _FakePGBackend(_StreamingPGConn())),
                _DST_PG,
                [],
                options=LoadOptions(),
            )
        with pytest.raises(ValueError, match='Unsupported export reference version'):
            load_parquet_to_table(
                cast('Any', _FakePGBackend(_StreamingPGConn())),
                _DST_PG,
                {**valid_ref, 'version': 99},
                options=LoadOptions(),
            )
        with pytest.raises(ValueError, match='dry-run export reference'):
            load_parquet_to_table(
                cast('Any', _FakePGBackend(_StreamingPGConn())),
                _DST_PG,
                {**valid_ref, 'dry_run': True},
                options=LoadOptions(),
            )

    def test_empty_parquet_export_and_load_matrix(self, tmp_path: Path) -> None:
        desc = [
            ('id', 20, None, None, None, None, None),
            ('name', 25, None, None, None, None, None),
        ]
        exp_conn = _StreamingPGConn(
            rows=[], description=[], schema_probe_description=desc
        )
        exp_res = export_sql_to_parquet(
            cast('Any', _FakePGBackend(exp_conn)),
            'SELECT id, name FROM public.empty_src',
            f'file://{tmp_path / "empty.parquet"}',
            options=ExportOptions(),
        )
        assert exp_res.ref['empty'] is True
        assert exp_res.ref['shard_count'] == 1
        assert exp_res.ref['row_count'] == 0
        pf = pq.ParquetFile(exp_res.written_uris[0].removeprefix('file://'))
        assert pf.schema_arrow.names == ['id', 'name']

        c_noop = _StreamingPGConn()
        load_parquet_to_table(
            cast(
                'Any',
                _FakePGBackend(
                    c_noop, exists=True, schema={'id': 'bigint', 'name': 'text'}
                ),
            ),
            _DST_PG,
            exp_res.ref,
            options=LoadOptions(if_exists='append'),
        )
        assert not any('CREATE TABLE' in s for s, _, _ in c_noop.executed)
        assert c_noop.copy_in_payloads == []

        c_create = _StreamingPGConn()
        load_parquet_to_table(
            cast('Any', _FakePGBackend(c_create, exists=False)),
            _DST_PG,
            exp_res.ref,
            options=LoadOptions(if_exists='append', create_if_empty=True),
        )
        assert any('CREATE TABLE' in s for s, _, _ in c_create.executed)

        c_skip = _StreamingPGConn()
        load_parquet_to_table(
            cast('Any', _FakePGBackend(c_skip, exists=False)),
            _DST_PG,
            exp_res.ref,
            options=LoadOptions(if_exists='append', create_if_empty=False),
        )
        assert not any('CREATE TABLE' in s for s, _, _ in c_skip.executed)

        with pytest.raises(ValueError, match='does not exist'):
            load_parquet_to_table(
                cast('Any', _FakePGBackend(_StreamingPGConn(), exists=False)),
                _DST_PG,
                exp_res.ref,
                options=LoadOptions(if_exists='append', create_if_missing=False),
            )

        c_replace = _StreamingPGConn()
        load_parquet_to_table(
            cast(
                'Any',
                _FakePGBackend(
                    c_replace, exists=True, schema={'id': 'bigint', 'name': 'text'}
                ),
            ),
            _DST_PG,
            exp_res.ref,
            options=LoadOptions(if_exists='replace'),
        )
        sqls_rep = [s for s, _, _ in c_replace.executed]
        assert any('DROP TABLE IF EXISTS' in s for s in sqls_rep)
        assert any('CREATE TABLE' in s for s in sqls_rep)

        c_trunc = _StreamingPGConn()
        load_parquet_to_table(
            cast(
                'Any',
                _FakePGBackend(
                    c_trunc, exists=True, schema={'id': 'bigint', 'name': 'text'}
                ),
            ),
            _DST_PG,
            exp_res.ref,
            options=LoadOptions(if_exists='truncate'),
        )
        assert any('TRUNCATE TABLE' in s for s, _, _ in c_trunc.executed)

        with pytest.raises(ValueError, match='already exists'):
            load_parquet_to_table(
                cast(
                    'Any',
                    _FakePGBackend(
                        _StreamingPGConn(), exists=True, schema={'id': 'bigint'}
                    ),
                ),
                _DST_PG,
                exp_res.ref,
                options=LoadOptions(if_exists='fail'),
            )

    def test_schema_evolution_incompatibility_jsonb_and_timestamp_column(
        self, tmp_path: Path
    ) -> None:
        src = _write_parquet_file(
            tmp_path / 'evo.parquet',
            pa.table({'id': [1, 2], 'extra': ['x', 'y']}),
        )
        c_evo = _StreamingPGConn()
        load_parquet_to_table(
            cast('Any', _FakePGBackend(c_evo, exists=True, schema={'id': 'bigint'})),
            _DST_PG,
            src,
            options=LoadOptions(
                if_exists='append',
                evolve_schema=True,
                timestamp_column='loaded_at',
            ),
        )
        assert any(
            'ALTER TABLE' in s and 'ADD COLUMN IF NOT EXISTS' in s
            for s, _, _ in c_evo.executed
        )
        assert 'loaded_at' in c_evo.copy_statements[0]

        c_incompat = _StreamingPGConn()
        with pytest.raises(ValueError, match='Incompatible type'):
            load_parquet_to_table(
                cast(
                    'Any',
                    _FakePGBackend(
                        c_incompat,
                        exists=True,
                        schema={'id': 'boolean', 'extra': 'text'},
                    ),
                ),
                _DST_PG,
                src,
                options=LoadOptions(if_exists='truncate'),
            )
        assert not any('TRUNCATE TABLE' in s for s, _, _ in c_incompat.executed)

        json_desc = [('payload', 3802, None, None, None, None, None)]
        json_res = export_sql_to_parquet(
            cast(
                'Any',
                _FakePGBackend(
                    _StreamingPGConn(
                        rows=[('abc',), (True,), ({'k': 1},), (None,)],
                        description=json_desc,
                    )
                ),
            ),
            'SELECT payload FROM public.j',
            f'file://{tmp_path / "jsonb.parquet"}',
            options=ExportOptions(),
        )
        json_tbl = pq.read_table(json_res.written_uris[0].removeprefix('file://'))
        assert json_tbl.column('payload').to_pylist() == [
            '"abc"',
            'true',
            '{"k": 1}',
            None,
        ]
        c_json = _StreamingPGConn()
        load_parquet_to_table(
            cast(
                'Any', _FakePGBackend(c_json, exists=True, schema={'payload': 'jsonb'})
            ),
            _DST_PG,
            json_res.ref,
            options=LoadOptions(if_exists='append'),
        )
        assert c_json.copy_in_payloads

        bq_client = _FakeBQClient()
        load_parquet_to_table(
            cast('Any', _FakeBQBackend(bq_client, exists=True)),
            _DST_BQ,
            src,
            options=LoadOptions(
                if_exists='append',
                evolve_schema=True,
                timestamp_column='loaded_at',
            ),
        )
        payload, _, job_cfg, _ = bq_client.file_loads[0]
        assert (
            bq.SchemaUpdateOption.ALLOW_FIELD_ADDITION in job_cfg.schema_update_options
        )
        assert 'loaded_at' in pq.ParquetFile(io.BytesIO(payload)).schema_arrow.names

    def test_bigquery_native_gcs_single_and_multi_shard_cleanup(
        self, tmp_path: Path
    ) -> None:
        gcs_fs = _attach_gcs('gcs_custom')
        _ = gcs_fs
        p_native = ObjectStoragePath('gs://bkt/native.parquet')
        with pytest.MonkeyPatch.context() as mp:
            mp.setattr(
                file_io,
                '_expand_all_paths',
                lambda resolved: [p_native],
            )
            mp.setattr(
                file_io,
                '_inspect_parquet_sources',
                lambda expanded, **kw: (
                    pa.schema([('id', pa.int64())]),
                    5,
                    100,
                    list(expanded),
                ),
            )
            native_cl = _FakeBQClient()
            load_parquet_to_table(
                cast('Any', _FakeBQBackend(native_cl, exists=True)),
                _DST_BQ,
                p_native,
                options=LoadOptions(if_exists='append'),
            )
            assert native_cl.uri_loads
            assert native_cl.uri_loads[0][0] == ['gs://bkt/native.parquet']
            assert native_cl.file_loads == []

        s1 = _write_parquet_file(tmp_path / 's1.parquet', pa.table({'id': [1]}))
        s2 = _write_parquet_file(
            tmp_path / 's2.parquet', pa.table({'id': [2], 'new_col': ['v']})
        )

        ok_cl = _FakeBQClient(
            table_schemas={'proj.ds.dst': [bq.SchemaField('id', 'INT64')]}
        )
        load_parquet_to_table(
            cast('Any', _FakeBQBackend(ok_cl, exists=True)),
            _DST_BQ,
            [s1, s2],
            options=LoadOptions(if_exists='append', evolve_schema=True),
        )
        assert len(ok_cl.file_loads) == 2
        assert len(ok_cl.copy_calls) == 1
        assert ok_cl.updated_tables
        assert len(ok_cl.deleted_tables) == 1
        assert ok_cl.deleted_tables[0][1] is True

        fail_cl = _FakeBQClient(fail_copy=RuntimeError('copy boom'))
        with pytest.raises(RuntimeError, match='copy boom'):
            load_parquet_to_table(
                cast('Any', _FakeBQBackend(fail_cl, exists=True)),
                _DST_BQ,
                [s1, s2],
                options=LoadOptions(if_exists='replace'),
            )
        assert len(fail_cl.deleted_tables) == 1
        assert fail_cl.deleted_tables[0][1] is True

    def test_bigquery_empty_result_load_matrix(self, tmp_path: Path) -> None:
        empty_tbl = pa.table({
            'id': pa.array([], type=pa.int64()),
            'name': pa.array([], type=pa.string()),
        })
        empty_path = _write_parquet_file(tmp_path / 'empty_bq.parquet', empty_tbl)

        cl_replace_existing = _FakeBQClient()
        res_rep = load_parquet_to_table(
            cast('Any', _FakeBQBackend(cl_replace_existing, exists=True)),
            _DST_BQ,
            empty_path,
            options=LoadOptions(if_exists='replace'),
        )
        assert res_rep.summary.rows_loaded == 0
        assert len(cl_replace_existing.file_loads) == 1
        assert (
            cl_replace_existing.file_loads[0][2].write_disposition == 'WRITE_TRUNCATE'
        )

        cl_append_existing = _FakeBQClient()
        res_app = load_parquet_to_table(
            cast('Any', _FakeBQBackend(cl_append_existing, exists=True)),
            _DST_BQ,
            empty_path,
            options=LoadOptions(if_exists='append'),
        )
        assert res_app.summary.rows_loaded == 0
        assert cl_append_existing.file_loads == []
        assert cl_append_existing.uri_loads == []

        cl_skip_missing = _FakeBQClient()
        res_skip = load_parquet_to_table(
            cast('Any', _FakeBQBackend(cl_skip_missing, exists=False)),
            _DST_BQ,
            empty_path,
            options=LoadOptions(if_exists='append', create_if_empty=False),
        )
        assert res_skip.summary.rows_loaded == 0
        assert cl_skip_missing.file_loads == []
        assert cl_skip_missing.uri_loads == []

        cl_create_missing = _FakeBQClient()
        load_parquet_to_table(
            cast('Any', _FakeBQBackend(cl_create_missing, exists=False)),
            _DST_BQ,
            empty_path,
            options=LoadOptions(if_exists='append', create_if_empty=True),
        )
        assert len(cl_create_missing.file_loads) == 1
        assert cl_create_missing.file_loads[0][2].write_disposition == 'WRITE_APPEND'
        assert (
            cl_create_missing.file_loads[0][2].create_disposition == 'CREATE_IF_NEEDED'
        )

        cl_fail = _FakeBQClient()
        with pytest.raises(ValueError, match='already exists'):
            load_parquet_to_table(
                cast('Any', _FakeBQBackend(cl_fail, exists=True)),
                _DST_BQ,
                empty_path,
                options=LoadOptions(if_exists='fail'),
            )
        assert cl_fail.file_loads == []

    def test_bigquery_custom_attached_gcs_falls_back_to_file_load(self) -> None:
        gcs_fs = _attach_gcs('gcs_custom')
        buf = io.BytesIO()
        pq.write_table(pa.table({'id': [1, 2, 3]}), buf)
        with gcs_fs._open('bkt/custom.parquet', 'wb') as handle:
            handle.write(buf.getvalue())

        cl = _FakeBQClient()
        load_parquet_to_table(
            cast('Any', _FakeBQBackend(cl, exists=True)),
            _DST_BQ,
            ObjectStoragePath('gs://bkt/custom.parquet'),
            options=LoadOptions(if_exists='append', storage_conn_id='gcs_custom'),
        )
        assert cl.uri_loads == []
        assert len(cl.file_loads) == 1

    def test_mid_export_failure_cleans_owned_shards_and_closes_generator(
        self, tmp_path: Path
    ) -> None:
        sentinel = tmp_path / 'keep.parquet'
        sentinel.write_bytes(b'keep-me')
        closed: list[bool] = []
        schema = pa.schema([('id', pa.int64())])

        def _gen() -> Generator[tuple[pa.Schema, pa.RecordBatch]]:
            try:
                yield schema, pa.record_batch({'id': [1, 2]})
                yield schema, pa.record_batch({'id': [3, 4]})
                raise RuntimeError('boom on shard 2')
            finally:
                closed.append(True)

        with pytest.raises(RuntimeError, match='boom on shard 2'):
            file_io._write_export_stream(
                _gen(),
                clean_uri=f'file://{tmp_path / "orders.parquet"}',
                sharded=True,
                options=ExportOptions(max_rows_per_file=2),
                conn_id=None,
                log=None,
            )

        assert closed == [True]
        assert sentinel.exists()
        assert sentinel.read_bytes() == b'keep-me'
        assert sorted(p.name for p in tmp_path.glob('*.parquet')) == ['keep.parquet']

    def test_retried_sharded_export_fresh_nonce_ignores_orphans(
        self, tmp_path: Path
    ) -> None:
        orphan = _write_parquet_file(
            tmp_path / 'orders-deadbeef0000-00000.parquet',
            pa.table({'id': [999]}),
        )
        _ = orphan
        desc = [('id', 20, None, None, None, None, None)]
        bk = _FakePGBackend(_StreamingPGConn(rows=[(1,), (2,), (3,)], description=desc))
        res = export_sql_to_parquet(
            cast('Any', bk),
            'SELECT id FROM public.orders',
            f'file://{tmp_path / "orders.parquet"}',
            options=ExportOptions(batch_size=2, max_rows_per_file=2),
        )
        assert 'deadbeef0000' not in res.ref['path']
        assert all('deadbeef0000' not in uri for uri in res.written_uris)
        load_res = load_parquet_to_table(
            cast('Any', _FakePGBackend(_StreamingPGConn())),
            _DST_PG,
            res.ref,
            options=LoadOptions(if_exists='replace'),
        )
        assert load_res.summary.rows_extracted == 3
        assert all('deadbeef0000' not in uri for uri in load_res.loaded_uris)

    def test_missing_or_extra_shard_raises_before_touching_target(
        self, tmp_path: Path
    ) -> None:
        desc = [('id', 20, None, None, None, None, None)]
        bk = _FakePGBackend(_StreamingPGConn(rows=[(1,), (2,), (3,)], description=desc))
        res = export_sql_to_parquet(
            cast('Any', bk),
            'SELECT id FROM public.orders',
            f'file://{tmp_path / "orders.parquet"}',
            options=ExportOptions(batch_size=2, max_rows_per_file=2),
        )
        extra_uri = res.written_uris[0].replace('00000', '99999')
        Path(extra_uri.removeprefix('file://')).write_bytes(
            Path(res.written_uris[0].removeprefix('file://')).read_bytes()
        )
        conn_extra = _StreamingPGConn()
        with pytest.raises(ValueError, match='Expected 2 Parquet shard'):
            load_parquet_to_table(
                cast('Any', _FakePGBackend(conn_extra)),
                _DST_PG,
                res.ref,
                options=LoadOptions(if_exists='replace'),
            )
        assert conn_extra.executed == []

        Path(extra_uri.removeprefix('file://')).unlink()
        Path(res.written_uris[1].removeprefix('file://')).unlink()
        conn_missing = _StreamingPGConn()
        with pytest.raises(ValueError, match='Expected 2 Parquet shard'):
            load_parquet_to_table(
                cast('Any', _FakePGBackend(conn_missing)),
                _DST_PG,
                res.ref,
                options=LoadOptions(if_exists='replace'),
            )
        assert conn_missing.executed == []

    def test_mid_load_failure_rolls_back_pg_transaction(self, tmp_path: Path) -> None:
        src = _write_parquet_file(
            tmp_path / 'fail.parquet', pa.table({'id': [1, 2, 3]})
        )
        conn = _StreamingPGConn(fail_copy_on_write=1)
        with pytest.raises(RuntimeError, match='injected copy failure'):
            load_parquet_to_table(
                cast('Any', _FakePGBackend(conn, exists=True, schema={'id': 'bigint'})),
                _DST_PG,
                src,
                options=LoadOptions(if_exists='truncate', batch_size=2),
            )
        assert conn.rollbacks >= 1
        assert conn.commits == 0


_ROUNDTRIP_DAG_MODULE = '''"""Real Airflow DAG exercising multi-shard @sql.export -> @sql.load XCom round trip."""

from __future__ import annotations

import csv
import io
import json
import os
from contextlib import contextmanager
from datetime import UTC, datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path
from types import SimpleNamespace

from airflow.sdk import DAG
from airflow.sdk.bases.hook import BaseHook

from airsql import Table, sql
from airsql.backends.postgres import PostgresBackend

SAO_PAULO = timezone(timedelta(hours=-3), name='America/Sao_Paulo')
EXPORT_TARGET = Path(os.environ['AIRSQL_EXP_TARGET'])
CAPTURED_JSON = Path(os.environ['AIRSQL_LOAD_CAPTURED'])

EXPECTED_ROWS = [
    (
        1,
        'secret-row-alpha',
        Decimal('12345678901234567890123.123456789'),
        datetime(2026, 1, 15, 10, 0, 0, tzinfo=UTC),
        datetime(2026, 1, 15, 7, 0, 0, tzinfo=SAO_PAULO),
        datetime(2026, 1, 15, 8, 30, 0),
    ),
    (
        2,
        'secret-row-bravo',
        Decimal('-98765432109876543210987.987654321'),
        datetime(2026, 6, 20, 23, 45, 12, tzinfo=UTC),
        datetime(2026, 6, 20, 20, 45, 12, tzinfo=SAO_PAULO),
        datetime(2026, 6, 20, 21, 0, 0),
    ),
    (None, None, None, None, None, None),
    (
        4,
        'secret-row-delta',
        Decimal('0.000000001'),
        datetime(2026, 2, 1, 0, 0, 0, tzinfo=UTC),
        datetime(2026, 1, 31, 21, 0, 0, tzinfo=SAO_PAULO),
        datetime(2026, 2, 1, 0, 0, 1),
    ),
    (
        5,
        'secret-row-echo',
        Decimal('-0.000000001'),
        datetime(2026, 3, 10, 5, 15, 30, tzinfo=UTC),
        datetime(2026, 3, 10, 2, 15, 30, tzinfo=SAO_PAULO),
        datetime(2026, 3, 10, 5, 15, 30),
    ),
    (
        6,
        'secret-row-foxtrot',
        Decimal('42.500000000'),
        datetime(2026, 4, 1, 12, 0, 0, tzinfo=UTC),
        datetime(2026, 4, 1, 9, 0, 0, tzinfo=SAO_PAULO),
        datetime(2026, 4, 1, 12, 0, 0),
    ),
    (
        7,
        'secret-row-golf',
        Decimal('10000000000000000000000.000000001'),
        datetime(2026, 5, 5, 18, 20, 40, tzinfo=UTC),
        datetime(2026, 5, 5, 15, 20, 40, tzinfo=SAO_PAULO),
        datetime(2026, 5, 5, 18, 20, 40),
    ),
    (
        8,
        'secret-row-hotel',
        Decimal('-1.234567890'),
        datetime(2026, 7, 7, 7, 7, 7, tzinfo=UTC),
        datetime(2026, 7, 7, 4, 7, 7, tzinfo=SAO_PAULO),
        datetime(2026, 7, 7, 7, 7, 7),
    ),
    (
        9,
        'secret-row-india',
        Decimal('0.000000000'),
        datetime(2026, 8, 8, 8, 8, 8, tzinfo=UTC),
        datetime(2026, 8, 8, 5, 8, 8, tzinfo=SAO_PAULO),
        datetime(2026, 8, 8, 8, 8, 8),
    ),
    (
        10,
        'secret-row-juliet',
        Decimal('99999999999999999999999.999999999'),
        datetime(2026, 12, 31, 23, 59, 59, tzinfo=UTC),
        datetime(2026, 12, 31, 20, 59, 59, tzinfo=SAO_PAULO),
        datetime(2026, 12, 31, 23, 59, 59),
    ),
]

DESC = [
    ('id', 20, None, None, None, None, None),
    ('label', 25, None, None, None, None, None),
    ('amount', 1700, None, None, None, None, None),
    ('ts_utc', 1184, None, None, None, None, None),
    ('ts_sp', 1184, None, None, None, None, None),
    ('ts_naive', 1114, None, None, None, None, None),
]


class _CopyCap:
    def __init__(self, sink: list[bytes]) -> None:
        self._sink = sink
        self._buf = bytearray()

    def __enter__(self):
        return self

    def __exit__(self, *args):
        self._sink.append(bytes(self._buf))

    def write(self, data):
        self._buf.extend(data)


class _Cursor:
    def __init__(self, conn):
        self.conn = conn
        self.description = None
        self.rowcount = 0
        self._idx = 0

    def __enter__(self):
        return self

    def __exit__(self, *args):
        return None

    def execute(self, stmt, params=None):
        self.description = DESC
        self._idx = 0

    def fetchmany(self, size):
        chunk = EXPECTED_ROWS[self._idx : self._idx + size]
        self._idx += len(chunk)
        return chunk

    def copy(self, stmt):
        return _CopyCap(self.conn.payloads)


class _Conn:
    def __init__(self):
        self.payloads = []

    def __enter__(self):
        return self

    def __exit__(self, *args):
        return None

    def cursor(self, name=None):
        return _Cursor(self)

    def commit(self):
        return None

    def rollback(self):
        return None


_CONN = _Conn()


def _fake_get_connection(cls, conn_id):
    return SimpleNamespace(conn_id=conn_id, conn_type='postgres')


@contextmanager
def _fake_cur(self, *, commit=False):
    with _CONN.cursor() as cur:
        yield cur
        if commit:
            csv_text = b''.join(_CONN.payloads).decode('utf-8')
            parsed = list(csv.reader(io.StringIO(csv_text)))
            CAPTURED_JSON.write_text(json.dumps(parsed), encoding='utf-8')


BaseHook.get_connection = classmethod(_fake_get_connection)
PostgresBackend._get_hook = lambda self: SimpleNamespace(get_conn=lambda: _CONN)
PostgresBackend._apply_timeouts = lambda self, cur: None
PostgresBackend._exists = lambda self, cur, target: False
PostgresBackend._cur = _fake_cur


with DAG(dag_id='export_load_xcom_dag', schedule=None, catchup=False) as dag:

    @sql.export(
        path=f'file://{EXPORT_TARGET}',
        source_conn='postgres_conn',
        batch_size=3,
        max_rows_per_file=4,
    )
    def export_orders() -> str:
        return 'SELECT id, label, amount, ts_utc, ts_sp, ts_naive FROM public.orders'

    @sql.load(
        output_table=Table(conn_id='postgres_conn', table_name='public.orders_dst'),
        if_exists='replace',
    )
    def load_orders(ref):
        return ref

    exported = export_orders()
    load_orders(exported)
'''

_ROUNDTRIP_WORKER_SCRIPT = """
import json
import os
import sqlite3
from datetime import UTC, datetime
from decimal import Decimal
from pathlib import Path

import airflow.sdk.execution_time.xcom as sdk_xcom
from airflow.models import DagBag
from airflow.sdk import DagRunState
from airflow.sdk.bases.xcom import BaseXCom
from airflow.utils.db import initdb

initdb()

dags_dir = Path(os.environ['AIRFLOW__CORE__DAGS_FOLDER'])
bag = DagBag(dag_folder=str(dags_dir))
assert not bag.import_errors, bag.import_errors
dag = bag.get_dag('export_load_xcom_dag')
assert dag is not None
assert sdk_xcom.XCom is BaseXCom, (sdk_xcom.XCom, BaseXCom)

dr = dag.test()
assert dr.state == DagRunState.SUCCESS, dr.state
states = {ti.task_id: str(getattr(ti.state, 'value', ti.state)) for ti in dr.get_task_instances()}
assert states == {'export_orders': 'success', 'load_orders': 'success'}, states

conn = sqlite3.connect(os.environ['XCOM_SQLITE_PATH'])
try:
    row = conn.execute(
        "SELECT x.value FROM xcom_v2 AS x "
        "JOIN task_instance AS ti ON ti.id = x.task_instance_id "
        "WHERE ti.dag_id = ? AND ti.task_id = ? AND x.key = ? "
        "ORDER BY x.timestamp DESC LIMIT 1",
        ('export_load_xcom_dag', 'export_orders', 'return_value'),
    ).fetchone()
finally:
    conn.close()

assert row is not None
raw = row[0]
raw_bytes = len(raw.encode('utf-8'))
assert raw_bytes < 1024, f'XCom payload too large: {raw_bytes} bytes'
assert 'secret-row-' not in raw, raw

payload = json.loads(raw)
assert payload['kind'] == 'airsql.parquet_export', payload
assert payload['sharded'] is True, payload
assert payload['shard_count'] >= 2, payload
assert payload['row_count'] == 10, payload

captured = json.loads(Path(os.environ['AIRSQL_LOAD_CAPTURED']).read_text(encoding='utf-8'))
assert len(captured) == 10, len(captured)

expected_rows = [
    ('1', 'secret-row-alpha', '12345678901234567890123.123456789', datetime(2026, 1, 15, 10, 0, 0, tzinfo=UTC), datetime(2026, 1, 15, 10, 0, 0, tzinfo=UTC), datetime(2026, 1, 15, 8, 30, 0)),
    ('2', 'secret-row-bravo', '-98765432109876543210987.987654321', datetime(2026, 6, 20, 23, 45, 12, tzinfo=UTC), datetime(2026, 6, 20, 23, 45, 12, tzinfo=UTC), datetime(2026, 6, 20, 21, 0, 0)),
    None,
    ('4', 'secret-row-delta', '0.000000001', datetime(2026, 2, 1, 0, 0, 0, tzinfo=UTC), datetime(2026, 2, 1, 0, 0, 0, tzinfo=UTC), datetime(2026, 2, 1, 0, 0, 1)),
    ('5', 'secret-row-echo', '-0.000000001', datetime(2026, 3, 10, 5, 15, 30, tzinfo=UTC), datetime(2026, 3, 10, 5, 15, 30, tzinfo=UTC), datetime(2026, 3, 10, 5, 15, 30)),
    ('6', 'secret-row-foxtrot', '42.500000000', datetime(2026, 4, 1, 12, 0, 0, tzinfo=UTC), datetime(2026, 4, 1, 12, 0, 0, tzinfo=UTC), datetime(2026, 4, 1, 12, 0, 0)),
    ('7', 'secret-row-golf', '10000000000000000000000.000000001', datetime(2026, 5, 5, 18, 20, 40, tzinfo=UTC), datetime(2026, 5, 5, 18, 20, 40, tzinfo=UTC), datetime(2026, 5, 5, 18, 20, 40)),
    ('8', 'secret-row-hotel', '-1.234567890', datetime(2026, 7, 7, 7, 7, 7, tzinfo=UTC), datetime(2026, 7, 7, 7, 7, 7, tzinfo=UTC), datetime(2026, 7, 7, 7, 7, 7)),
    ('9', 'secret-row-india', '0.000000000', datetime(2026, 8, 8, 8, 8, 8, tzinfo=UTC), datetime(2026, 8, 8, 8, 8, 8, tzinfo=UTC), datetime(2026, 8, 8, 8, 8, 8)),
    ('10', 'secret-row-juliet', '99999999999999999999999.999999999', datetime(2026, 12, 31, 23, 59, 59, tzinfo=UTC), datetime(2026, 12, 31, 23, 59, 59, tzinfo=UTC), datetime(2026, 12, 31, 23, 59, 59)),
]

for idx, (row_vals, exp) in enumerate(zip(captured, expected_rows, strict=True)):
    if exp is None:
        assert row_vals == ['', '', '', '', '', ''], (idx, row_vals)
        continue
    exp_id, exp_label, exp_dec, exp_utc, exp_sp_utc, exp_naive = exp
    assert row_vals[0] == exp_id, (idx, row_vals[0], exp_id)
    assert row_vals[1] == exp_label, (idx, row_vals[1], exp_label)
    exp_decimal = Decimal(exp_dec)
    actual_decimal = Decimal(row_vals[2])
    assert row_vals[2] == str(exp_decimal), (idx, row_vals[2], str(exp_decimal))
    assert actual_decimal == exp_decimal, (idx, row_vals[2], exp_dec)
    assert actual_decimal.as_tuple().exponent == exp_decimal.as_tuple().exponent, (idx, row_vals[2], exp_dec)
    assert datetime.fromisoformat(row_vals[3]).astimezone(UTC) == exp_utc, (idx, row_vals[3], exp_utc)
    assert datetime.fromisoformat(row_vals[4]).astimezone(UTC) == exp_sp_utc, (idx, row_vals[4], exp_sp_utc)
    naive_val = datetime.fromisoformat(row_vals[5])
    assert naive_val.tzinfo is None, (idx, row_vals[5])
    assert naive_val == exp_naive, (idx, naive_val, exp_naive)

print('ROUNDTRIP_SUMMARY_JSON:' + json.dumps({
    'xcom_bytes': raw_bytes,
    'shard_count': payload['shard_count'],
    'row_count': payload['row_count'],
}))
"""


class TestRealAirflowDefaultXComRoundTrip:
    """Real multi-task Airflow DAG verifying bounded default XCom ref and fidelity."""

    def test_default_xcom_multi_shard_round_trip(self, tmp_path: Path) -> None:
        dags_dir = tmp_path / 'dags'
        dags_dir.mkdir(parents=True, exist_ok=True)
        (dags_dir / 'export_load_xcom_dag.py').write_text(
            _ROUNDTRIP_DAG_MODULE, encoding='utf-8'
        )
        export_target = tmp_path / 'exports' / 'orders.parquet'
        captured_json = tmp_path / 'captured.json'
        env = {
            'AIRFLOW_HOME': str(tmp_path),
            'AIRFLOW__DATABASE__SQL_ALCHEMY_CONN': f'sqlite:///{tmp_path}/airflow.db',
            'AIRFLOW__CORE__DAGS_FOLDER': str(dags_dir),
            'AIRFLOW__CORE__LOAD_EXAMPLES': 'False',
            'AIRFLOW__CORE__UNIT_TEST_MODE': 'True',
            'XCOM_SQLITE_PATH': str(tmp_path / 'airflow.db'),
            'AIRSQL_EXP_TARGET': str(export_target),
            'AIRSQL_LOAD_CAPTURED': str(captured_json),
        }
        proc = _run_python_subprocess(_ROUNDTRIP_WORKER_SCRIPT, env=env, timeout=240)
        summary_line = next(
            line.removeprefix('ROUNDTRIP_SUMMARY_JSON:')
            for line in proc.stdout.splitlines()
            if line.startswith('ROUNDTRIP_SUMMARY_JSON:')
        )
        summary = json.loads(summary_line)
        assert summary['xcom_bytes'] < 1024
        assert summary['shard_count'] == 3
        assert summary['row_count'] == 10


_PYTHON_BLOCK_RE = re.compile(r'```python\n(.*?)```', re.DOTALL)


def _execute_docs_dag_block(doc_path: Path, dag_fn_name: str) -> DAG:
    text = doc_path.read_text(encoding='utf-8')
    block = next(
        (
            m.group(1)
            for m in _PYTHON_BLOCK_RE.finditer(text)
            if f'def {dag_fn_name}()' in m.group(1)
        ),
        None,
    )
    assert block is not None, f'Missing {dag_fn_name} code block in {doc_path}'
    cleaned = block.rstrip()
    call = f'{dag_fn_name}()'
    assert cleaned.endswith(call), f'{doc_path} block does not end with {call}'
    source = cleaned[: -len(call)] + f'_parsed_dag = {call}\n'
    namespace: dict[str, object] = {'__name__': f'docs_example_{dag_fn_name}'}
    exec(compile(source, f'<{doc_path.name}>', 'exec'), namespace)  # noqa: S102
    dag = namespace['_parsed_dag']
    assert isinstance(dag, DAG)
    return dag


class TestDocsExamples:
    """Executable docs DAG examples parse and serialize without connections."""

    @pytest.mark.parametrize(
        'rel_path',
        [
            'docs/examples/index.md',
            'docs/pt/examples/index.md',
        ],
    )
    def test_parquet_file_pipeline_example_parses_and_serializes(
        self, rel_path: str
    ) -> None:
        repo_root = Path(__file__).resolve().parents[1]
        doc_path = repo_root / rel_path
        dag = _execute_docs_dag_block(doc_path, 'parquet_file_pipeline')
        expected_tasks = {'export_orders', 'load_orders', 'load_manual_archive'}
        assert set(dag.task_ids) == expected_tasks
        assert 'export_orders' in dag.get_task('load_orders').upstream_task_ids
        assert dag.get_task('load_manual_archive').upstream_task_ids == set()

        blob = DagSerialization.to_dict(dag)
        assert isinstance(blob, dict)
        restored = DagSerialization.from_dict(blob)
        assert set(restored.task_dict) == expected_tasks
