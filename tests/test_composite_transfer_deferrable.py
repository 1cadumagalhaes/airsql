"""Behavioral unit tests for deferrable composite BQ/Postgres transfers (#57)."""

from __future__ import annotations

import asyncio
import importlib
import io
import json
import re
import time
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import TYPE_CHECKING, Any, cast

import pytest
from airflow.sdk.exceptions import (
    AirflowException,
    AirflowTaskTimeout,
    TaskDeferred,
)
from google.api_core.exceptions import (
    GoogleAPICallError,
    NotFound,
    PreconditionFailed,
)
from google.cloud import bigquery as bq

import airsql._recovery as recovery
from airsql import modes
from airsql.transfers import _common as cmn
from airsql.transfers.bigquery_postgres import BigQueryToPostgresOperator
from airsql.transfers.gcs_postgres import GCSToPostgresOperator
from airsql.transfers.postgres_bigquery import PostgresToBigQueryOperator
from airsql.transfers.postgres_gcs import PostgresToGCSOperator
from tests.test_bigquery_deferrable import (
    TRIGGER_CLASSPATH,
    InMemoryAsyncBQHook,
    InMemoryBQClient,
    InMemoryBQHook,
    InMemoryBQJob,
    _assert_no_credentials,
    _drain_trigger,
    _install_fake_openlineage,
)
from tests.test_job_recovery import FakeTI, RichStore

if TYPE_CHECKING:
    from collections.abc import Callable

    from airflow.sdk import Context

TRANSFER_KEY = 'airsql:recovery:v1:transfer'
BQ_EXPORT_KEY = 'airsql:recovery:v1:bq_export'
BQ_LOAD_KEY = 'airsql:recovery:v1:bq_load'
TASK_ID = 'composite_task'
DAG_ID = 'composite_dag'
RUN_ID = 'run_1'


class SimulatedCrash(BaseException):
    """Process-death style interruption that bypasses Exception handlers."""


class GenGCSStore:
    """Generation-aware in-memory GCS object store."""

    def __init__(self) -> None:
        self.objects: dict[tuple[str, str], bytes] = {}
        self.generations: dict[tuple[str, str], int] = {}
        self.deleted: list[tuple[str, str]] = []
        self.delete_attempts: list[tuple[str, str, int | None]] = []
        self.upload_attempts: list[tuple[str, str, int | None]] = []
        self._seq = 0

    def put(
        self,
        bucket: str,
        obj: str,
        data: bytes,
        *,
        generation: int | None = None,
        if_generation_match: int | None = None,
    ) -> int:
        key = (bucket, obj)
        if if_generation_match == 0 and key in self.objects:
            raise PreconditionFailed('object already exists')
        if (
            if_generation_match is not None
            and if_generation_match != 0
            and self.generations.get(key) != if_generation_match
        ):
            raise PreconditionFailed('generation mismatch')
        if generation is None:
            self._seq += 1
            generation = self._seq
        else:
            self._seq = max(self._seq, int(generation))
        self.objects[key] = bytes(data)
        self.generations[key] = int(generation)
        return int(generation)

    def get(self, bucket: str, obj: str) -> bytes:
        key = (bucket, obj)
        if key not in self.objects:
            raise NotFound(f'gs://{bucket}/{obj} not found')
        return self.objects[key]

    def exists(self, bucket: str, obj: str) -> bool:
        return (bucket, obj) in self.objects

    def list_objects(self, bucket: str, prefix: str = '') -> list[str]:
        return sorted(
            obj for (b, obj) in self.objects if b == bucket and obj.startswith(prefix)
        )

    def delete(
        self,
        bucket: str,
        obj: str,
        *,
        if_generation_match: int | None = None,
    ) -> None:
        key = (bucket, obj)
        self.delete_attempts.append((bucket, obj, if_generation_match))
        if key not in self.objects:
            raise NotFound(f'gs://{bucket}/{obj} not found')
        if (
            if_generation_match is not None
            and self.generations.get(key) != if_generation_match
        ):
            raise PreconditionFailed('generation mismatch')
        self.objects.pop(key)
        self.generations.pop(key)
        self.deleted.append((bucket, obj))

    def set_generation(
        self,
        bucket: str,
        obj: str,
        generation: int,
        *,
        data: bytes | None = None,
    ) -> None:
        key = (bucket, obj)
        if key not in self.objects:
            raise NotFound(f'gs://{bucket}/{obj} not found')
        self.generations[key] = generation
        self._seq = max(self._seq, generation)
        if data is not None:
            self.objects[key] = data

    def generation_of(self, bucket: str, obj: str) -> int | None:
        return self.generations.get((bucket, obj))


class _GenWriter(io.BytesIO):
    def __init__(
        self,
        store: GenGCSStore,
        bucket: str,
        obj: str,
    ) -> None:
        super().__init__()
        self._store = store
        self._bucket = bucket
        self._obj = obj

    def close(self) -> None:
        if not self.closed:
            self._store.put(self._bucket, self._obj, self.getvalue())
        super().close()


class GenGCSBlob:
    """Generation-aware blob used by cleanup and streaming helpers."""

    def __init__(self, store: GenGCSStore, bucket: str, obj: str) -> None:
        self._store = store
        self._bucket = bucket
        self._obj = obj

    @property
    def generation(self) -> int | None:
        return self._store.generation_of(self._bucket, self._obj)

    @property
    def size(self) -> int:
        return len(self._store.objects.get((self._bucket, self._obj), b''))

    def open(
        self,
        mode: str = 'rb',
        *,
        if_generation_match: int | None = None,
    ) -> io.IOBase:
        key = (self._bucket, self._obj)
        if 'r' in mode:
            if key not in self._store.objects:
                raise FileNotFoundError(f'gs://{self._bucket}/{self._obj}')
            return io.BytesIO(self._store.objects[key])
        if if_generation_match == 0 and key in self._store.objects:
            raise PreconditionFailed('object exists')
        if (
            if_generation_match is not None
            and if_generation_match != 0
            and self._store.generations.get(key) != if_generation_match
        ):
            raise PreconditionFailed('generation mismatch')
        return _GenWriter(self._store, self._bucket, self._obj)

    def upload_from_file(
        self,
        file_obj: Any,
        *,
        content_type: str | None = None,
        if_generation_match: int | None = None,
    ) -> None:
        _ = content_type
        self._store.upload_attempts.append((
            self._bucket,
            self._obj,
            if_generation_match,
        ))
        self._store.put(
            self._bucket,
            self._obj,
            file_obj.read(),
            if_generation_match=if_generation_match,
        )

    def delete(self, *, if_generation_match: int | None = None) -> None:
        self._store.delete(
            self._bucket, self._obj, if_generation_match=if_generation_match
        )

    def reload(self) -> None:
        if (self._bucket, self._obj) not in self._store.objects:
            raise NotFound('object missing')

    def download_as_bytes(self) -> bytes:
        return self._store.get(self._bucket, self._obj)


class _GenBucket:
    def __init__(self, store: GenGCSStore, bucket: str) -> None:
        self._store = store
        self._bucket = bucket

    def blob(self, obj: str) -> GenGCSBlob:
        return GenGCSBlob(self._store, self._bucket, obj)

    def get_blob(self, obj: str) -> GenGCSBlob | None:
        if self._store.exists(self._bucket, obj):
            return GenGCSBlob(self._store, self._bucket, obj)
        return None


class _GenClient:
    def __init__(self, store: GenGCSStore) -> None:
        self._store = store

    def bucket(self, bucket: str) -> _GenBucket:
        return _GenBucket(self._store, bucket)


class GenGCSHook:
    """In-memory GCSHook double backed by a generation-aware store."""

    def __init__(
        self,
        store: GenGCSStore | None = None,
        gcp_conn_id: str = 'google_cloud_default',
    ) -> None:
        self.store = store if store is not None else GenGCSStore()
        self.gcp_conn_id = gcp_conn_id

    def get_conn(self) -> _GenClient:
        return _GenClient(self.store)

    def list(self, bucket_name: str, prefix: str = '') -> Any:
        return self.store.list_objects(bucket_name, prefix)

    def exists(self, bucket_name: str, object_name: str) -> bool:
        return self.store.exists(bucket_name, object_name)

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
        elif filename is not None:
            payload = Path(filename).read_bytes()
        else:
            raise ValueError('data or filename required')
        self.store.put(bucket_name, object_name, payload)

    def get_size(self, bucket_name: str, object_name: str) -> int:
        return len(self.store.get(bucket_name, object_name))

    def delete(self, bucket_name: str, object_name: str) -> None:
        self.store.delete(bucket_name, object_name)


@dataclass
class CompositeBQJob(InMemoryBQJob):
    timeout_on_result: bool = False

    def result(
        self,
        timeout: float | None = None,
        *,
        max_results: int | None = None,
    ) -> Any:
        if self.timeout_on_result:
            self.result_calls += 1
            raise TimeoutError('job timed out')
        return super().result(timeout, max_results=max_results)


class CompositeBQClient(InMemoryBQClient):
    """In-memory BQ client that runs extract/exports against a GCS store."""

    def __init__(
        self,
        gcs_store: GenGCSStore,
        *,
        project: str = 'test-project',
        default_location: str = 'us-central1',
    ) -> None:
        super().__init__(project=project, default_location=default_location)
        self.gcs_store = gcs_store
        self.extracts: list[dict[str, Any]] = []
        self.query_schema: list[bq.SchemaField] | None = None
        self.export_payload: bytes = b'id,name\n1,a\n2,b\n'
        self.submit_delay: float = 0.0
        self.partial_write: bool = False
        self.default_result_timeout_error: bool = False
        self.cancel_behavior: str = 'done'
        self.crash_load_once: bool = False
        self.written_objects: list[tuple[str, str, int]] = []

    def _make_job(
        self,
        *,
        job_id: str | None,
        location: str | None,
        project: str | None = None,
        schema: list[bq.SchemaField] | None = None,
        rows: list[tuple[Any, ...]] | None = None,
        df: Any = None,
        num_dml_affected_rows: int | None = None,
        output_rows: int | None = None,
        on_done: Callable[[], None] | None = None,
        force_state: str | None = None,
    ) -> CompositeBQJob:
        resolved_id = self._next_job_id(job_id)
        poll_seq = (
            list(self.default_poll_states)
            if self.default_poll_states is not None and force_state is None
            else None
        )
        job = CompositeBQJob(
            job_id=resolved_id,
            project=project or self.project,
            location=location or self.default_location,
            state=force_state or self.default_job_state,
            error_result=self.default_error_result,
            num_dml_affected_rows=num_dml_affected_rows,
            output_rows=output_rows,
            schema=list(schema if schema is not None else self.default_schema),
            rows=list(rows if rows is not None else self.default_rows),
            df=df.copy() if df is not None else self.default_df.copy(),
            poll_states=poll_seq,
            on_done=on_done,
            timeout_on_result=self.default_result_timeout_error,
        )
        if job.state == 'DONE':
            job._apply_done()
        self.jobs[resolved_id] = job
        return job

    def _write_payload(self, uri: str, *, marker: str = '000000000000') -> None:
        path = uri.removeprefix('gs://')
        bucket, _, obj = path.partition('/')
        concrete = obj.replace('*', marker, 1)
        gen = self.gcs_store.put(bucket, concrete, self.export_payload)
        self.written_objects.append((bucket, concrete, gen))

    def _write_partial_uri(self, uri: str) -> None:
        path = uri.removeprefix('gs://')
        bucket, _, obj = path.partition('/')
        if '*' in obj:
            partial = obj.replace('*', 'partial', 1)
        else:
            parent, sep, name = obj.rpartition('/')
            partial = f'{parent}/{name}.partial' if sep else f'{name}.partial'
        self.gcs_store.put(bucket, partial, b'partial')

    def _export_on_done(self, sql_text: str) -> Callable[[], None] | None:
        if 'EXPORT DATA' not in sql_text.upper():
            return None
        match = re.search(r"uri='([^']+)'", sql_text)
        if match is None:
            return None
        uri = match.group(1)
        return lambda: self._write_payload(uri)

    def query(
        self,
        sql_text: str,
        job_config: Any = None,
        location: str | None = None,
        project: str | None = None,
        job_id: str | None = None,
        *,
        job_retry: Any = None,
    ) -> CompositeBQJob:
        is_dry = bool(getattr(job_config, 'dry_run', False))
        self.queries.append({
            'sql': sql_text,
            'job_config': job_config,
            'location': location,
            'project': project,
            'job_id': job_id,
            'dry_run': is_dry,
            'job_retry': job_retry,
        })
        if self.submit_delay:
            time.sleep(self.submit_delay)
        if is_dry:
            return self._make_job(
                job_id=f'dry_{self._job_seq + 1}',
                location=location,
                project=project,
                schema=self.query_schema or self.default_schema,
                force_state='DONE',
            )
        if self.partial_write and 'EXPORT DATA' in sql_text.upper():
            match = re.search(r"uri='([^']+)'", sql_text)
            if match is not None:
                self._write_partial_uri(match.group(1))
        on_done = self._export_on_done(sql_text)
        if on_done is None:
            on_done = self._query_on_done(job_config)
        return self._make_job(
            job_id=job_id,
            location=location,
            project=project,
            num_dml_affected_rows=self.default_dml_rows,
            on_done=on_done,
        )

    def extract_table(
        self,
        table: str,
        destination_uris: list[str],
        job_config: Any = None,
        location: str | None = None,
        project: str | None = None,
        job_id: str | None = None,
    ) -> CompositeBQJob:
        self.extracts.append({
            'table': table,
            'destination_uris': list(destination_uris),
            'job_config': job_config,
            'location': location,
            'project': project,
            'job_id': job_id,
        })
        if self.submit_delay:
            time.sleep(self.submit_delay)
        if self.partial_write:
            for uri in destination_uris:
                self._write_partial_uri(uri)

        def _on_done() -> None:
            for uri in destination_uris:
                self._write_payload(uri)

        return self._make_job(
            job_id=job_id,
            location=location,
            project=project,
            on_done=_on_done,
        )

    def load_table_from_uri(
        self,
        source_uris: Any,
        destination: str,
        job_config: Any = None,
        location: str | None = None,
        job_id: str | None = None,
    ) -> CompositeBQJob:
        if self.crash_load_once:
            self.crash_load_once = False
            raise SimulatedCrash('load submit crash')
        return cast(
            'CompositeBQJob',
            super().load_table_from_uri(
                source_uris,
                destination,
                job_config=job_config,
                location=location,
                job_id=job_id,
            ),
        )

    def cancel_job(
        self,
        job_id: str,
        project: str | None = None,
        location: str | None = None,
    ) -> None:
        self.cancel_job_calls.append((job_id, project, location))
        job = self.jobs.get(job_id)
        if job is None:
            raise NotFound(f'Job {job_id} not found')
        job.cancelled = True
        behavior = self.cancel_behavior
        if behavior == 'leave_active':
            return
        if behavior == 'raise_api_error':
            raise GoogleAPICallError('cancel failed')
        if behavior in {'mark_failed', 'mark_failed_and_raise'}:
            job.error_result = {'reason': 'cancelled', 'message': 'cancelled'}
            job.state = 'DONE'
        else:
            job.state = 'DONE'
        if behavior == 'mark_failed_and_raise':
            raise GoogleAPICallError('cancel failed after marking')


class CrashStore(RichStore):
    """RichStore that raises a simulated interruption on matching saves."""

    def __init__(
        self,
        matcher: Callable[[str, Any], bool],
        *,
        error: type[BaseException] = SimulatedCrash,
    ) -> None:
        super().__init__()
        self.matcher = matcher
        self.error = error
        self.enabled = True

    def set(
        self,
        key: str,
        value: Any,
        *,
        retention: timedelta | None = None,
    ) -> None:
        if self.enabled and self.matcher(key, value):
            self.enabled = False
            raise self.error('simulated store failure')
        super().set(key, value, retention=retention)


class HistoryStore(RichStore):
    """RichStore that records every stage written to the transfer checkpoint."""

    def __init__(self) -> None:
        super().__init__()
        self.stages: list[str] = []

    def set(
        self,
        key: str,
        value: Any,
        *,
        retention: timedelta | None = None,
    ) -> None:
        super().set(key, value, retention=retention)
        if key == TRANSFER_KEY and isinstance(value, dict):
            meta = value.get('metadata')
            if isinstance(meta, dict):
                stage = meta.get('stage')
                if isinstance(stage, str):
                    self.stages.append(stage)


def _trigger_cls() -> type[Any]:
    mod_name, cls_name = TRIGGER_CLASSPATH.rsplit('.', 1)
    return getattr(importlib.import_module(mod_name), cls_name)


def _context(
    store: RichStore,
    *,
    task_id: str = TASK_ID,
    try_number: int = 1,
    dag_id: str = DAG_ID,
    run_id: str = RUN_ID,
) -> Any:
    ti = FakeTI(
        dag_id=dag_id,
        run_id=run_id,
        task_id=task_id,
        try_number=try_number,
    )
    return cast(
        'Context',
        {
            'task_state_store': store,
            'ti': ti,
            'ds': '2026-01-15',
            'ts_nodash': '20260115T000000',
            'params': {},
        },
    )


def _patch_bq(
    monkeypatch: pytest.MonkeyPatch,
    client: CompositeBQClient,
) -> InMemoryAsyncBQHook:
    hook_factory = lambda *a, **kw: InMemoryBQHook(  # noqa: E731
        client,
        gcp_conn_id=str(kw.get('gcp_conn_id', 'bigquery_conn')),
        project_id=client.project,
        location=str(kw.get('location') or client.default_location),
        use_legacy_sql=bool(kw.get('use_legacy_sql', False)),
    )
    async_hook = InMemoryAsyncBQHook(client)
    monkeypatch.setattr(cmn, 'BigQueryHook', hook_factory)
    monkeypatch.setattr(
        _trigger_cls(),
        '_get_async_hook',
        lambda self: async_hook,
    )
    monkeypatch.setattr(recovery, '_read_airflow_version', lambda: '3.4.1')
    return async_hook


def _patch_gcs(
    monkeypatch: pytest.MonkeyPatch,
    hook: GenGCSHook,
) -> None:
    monkeypatch.setattr(cmn, 'GCSHook', lambda *a, **kw: hook)


def _patch_sensor(
    monkeypatch: pytest.MonkeyPatch,
) -> list[tuple[tuple[Any, ...], dict[str, Any]]]:
    calls: list[tuple[tuple[Any, ...], dict[str, Any]]] = []

    def _run(*args: Any, **kwargs: Any) -> None:
        calls.append((args, kwargs))

    monkeypatch.setattr(cmn, 'run_source_sensor', _run)
    return calls


def _start_defer(
    op: Any,
    ctx: Any,
    client: CompositeBQClient,
) -> tuple[TaskDeferred, dict[str, Any], dict[str, Any], Any]:
    with pytest.raises(TaskDeferred) as exc_info:
        op.execute(ctx)
    exc = exc_info.value
    assert exc.method_name == 'execute_complete'
    classpath, raw_kwargs = exc.trigger.serialize()
    assert classpath == TRIGGER_CLASSPATH
    trigger_kwargs = json.loads(json.dumps(raw_kwargs))
    _assert_no_credentials(trigger_kwargs, label='trigger_kwargs')
    mod_name, cls_name = classpath.rsplit('.', 1)
    rebuilt = getattr(importlib.import_module(mod_name), cls_name)(**trigger_kwargs)
    assert isinstance(rebuilt, _trigger_cls())
    deferred_kwargs = dict(exc.kwargs or {})
    _assert_no_credentials(deferred_kwargs, label='deferred_kwargs')
    _assert_no_credentials(ctx['task_state_store'].data, label='checkpoint_data')
    job_id = str(trigger_kwargs['job_id'])
    assert client.jobs[job_id].result_calls == 0
    return exc, trigger_kwargs, deferred_kwargs, rebuilt


def _drain(rebuilt: Any) -> dict[str, Any]:
    events = asyncio.run(_drain_trigger(rebuilt))
    assert len(events) == 1
    return cast('dict[str, Any]', events[0].payload)


def _defer_and_drain(
    op: Any,
    ctx: Any,
    client: CompositeBQClient,
) -> tuple[dict[str, Any], dict[str, Any], dict[str, Any]]:
    _exc, trigger_kwargs, deferred_kwargs, rebuilt = _start_defer(op, ctx, client)
    payload = _drain(rebuilt)
    return trigger_kwargs, deferred_kwargs, payload


def _bq_to_pg_op(**kwargs: Any) -> BigQueryToPostgresOperator:
    base: dict[str, Any] = {
        'task_id': TASK_ID,
        'source_project_dataset_table': 'test-project.analytics.src',
        'postgres_conn_id': 'postgres_conn',
        'destination_table': 'public.dst',
        'gcs_bucket': 'staging-bkt',
        'deferrable': True,
        'poll_interval': 0.001,
    }
    base.update(kwargs)
    return BigQueryToPostgresOperator(**base)


def _pg_to_bq_op(**kwargs: Any) -> PostgresToBigQueryOperator:
    base: dict[str, Any] = {
        'task_id': TASK_ID,
        'postgres_conn_id': 'postgres_conn',
        'source_project_dataset_table': 'public.src',
        'destination_project_dataset_table': 'test-project.analytics.dst',
        'gcs_bucket': 'staging-bkt',
        'deferrable': True,
        'poll_interval': 0.001,
    }
    base.update(kwargs)
    return PostgresToBigQueryOperator(**base)


def _seed_bq_source(
    client: CompositeBQClient,
    *,
    table_id: str = 'test-project.analytics.src',
    schema: list[bq.SchemaField] | None = None,
) -> None:
    client.seed_table(
        table_id,
        schema=schema
        or [
            bq.SchemaField('id', 'INTEGER'),
            bq.SchemaField('name', 'STRING'),
        ],
    )


def _capture_pg_loaders(
    monkeypatch: pytest.MonkeyPatch,
    *,
    fail_on: Callable[[GCSToPostgresOperator], BaseException | None] | None = None,
    on_execute: Callable[[GCSToPostgresOperator], None] | None = None,
) -> list[GCSToPostgresOperator]:
    attempts: list[GCSToPostgresOperator] = []

    def _fake_execute(self: GCSToPostgresOperator, context: Any) -> str:
        _ = context
        attempts.append(self)
        if on_execute is not None:
            on_execute(self)
        err = fail_on(self) if fail_on is not None else None
        if err is not None:
            raise err
        return self.target_table_name

    monkeypatch.setattr(
        GCSToPostgresOperator,
        'execute',
        _fake_execute,
    )
    return attempts


def _install_fake_pg_export(
    monkeypatch: pytest.MonkeyPatch,
    store: GenGCSStore,
    *,
    rows: int = 2,
    export_format: str = 'csv',
    shards: int = 1,
    schema_fields: list[dict[str, str]] | None = None,
    missing_schema_bytes: bool = False,
    missing_gen_first_shard: bool = False,
    partial_upload_failure: bool = False,
) -> list[PostgresToGCSOperator]:
    calls: list[PostgresToGCSOperator] = []

    def _fake_execute(self_ext: PostgresToGCSOperator, context: Any) -> str:
        _ = context
        calls.append(self_ext)
        bucket = self_ext.bucket_name
        fmt = self_ext.export_format
        schema_name = self_ext.schema_filename or f'{self_ext.object_name}.schema.json'
        self_ext.schema_filename = schema_name
        self_ext.actual_export_format = fmt
        uploaded: dict[str, object] = {}
        prefix = self_ext.object_name.rpartition('.')[0]
        suffix = f'.{fmt}'
        data_names: list[str] = []
        if shards > 1:
            root = f'{prefix}-fake'
            data_names = [f'{root}-{idx:05d}{suffix}' for idx in range(shards)]
            returned = f'{root}-*{suffix}'
            self_ext.object_name = returned
        else:
            data_names = [self_ext.object_name]
            returned = self_ext.object_name
        schema_payload = json.dumps(
            schema_fields
            or [
                {'name': 'id', 'type': 'INTEGER', 'mode': 'NULLABLE'},
                {'name': 'name', 'type': 'STRING', 'mode': 'NULLABLE'},
            ]
        ).encode('utf-8')
        schema_gen = 900 + len(calls)
        if not missing_schema_bytes:
            schema_gen = store.put(bucket, schema_name, schema_payload)
        if partial_upload_failure:
            gen = store.put(bucket, data_names[0], b'partial')
            uploaded[data_names[0]] = gen
            if not missing_schema_bytes:
                uploaded[schema_name] = schema_gen
            self_ext.last_uploaded_objects = uploaded
            self_ext.last_summary = modes.OperationSummary(
                'export', rows_extracted=rows, rows_loaded=rows, format_used=fmt
            )
            raise RuntimeError('upload interrupted')
        for idx, name in enumerate(data_names):
            gen = store.put(bucket, name, f'data-{idx}'.encode())
            if missing_gen_first_shard and idx == 0:
                uploaded[name] = None
            else:
                uploaded[name] = gen
        if not missing_schema_bytes or schema_name not in uploaded:
            uploaded[schema_name] = schema_gen
        self_ext.last_uploaded_objects = uploaded
        self_ext.last_summary = modes.OperationSummary(
            'export', rows_extracted=rows, rows_loaded=rows, format_used=fmt
        )
        return f'gs://{bucket}/{returned}'

    monkeypatch.setattr(PostgresToGCSOperator, 'execute', _fake_execute)
    return calls


def _decode_checkpoint(store: RichStore, key: str) -> dict[str, Any]:
    raw = store.data[key]
    assert isinstance(raw, dict)
    return raw


def _expire_deadline(store: RichStore, *keys: str) -> str:
    expired = (datetime.now(tz=UTC) - timedelta(minutes=5)).isoformat()
    for key in keys:
        payload = _decode_checkpoint(store, key)
        payload['deadline_iso'] = expired
        meta = payload.get('metadata')
        if isinstance(meta, dict):
            meta['deadline_iso'] = expired
    return expired


# --- Shared validation, dry-run, assets, and credential hygiene -------------


INVALID_POLL_INTERVALS: tuple[Any, ...] = (0, -1, False, float('nan'), float('inf'))
INVALID_JOB_TIMEOUTS: tuple[Any, ...] = (0, -5, True, 1.5)


@pytest.mark.parametrize('bad_poll', INVALID_POLL_INTERVALS)
def test_invalid_poll_interval_rejected_by_both_operators(bad_poll: Any) -> None:
    with pytest.raises(ValueError, match='poll_interval'):
        _bq_to_pg_op(poll_interval=bad_poll)
    with pytest.raises(ValueError, match='poll_interval'):
        _pg_to_bq_op(poll_interval=bad_poll)


@pytest.mark.parametrize('bad_timeout', INVALID_JOB_TIMEOUTS)
def test_invalid_job_timeout_rejected_by_both_operators(bad_timeout: Any) -> None:
    with pytest.raises(ValueError, match='job_timeout_ms'):
        _bq_to_pg_op(job_timeout_ms=bad_timeout)
    with pytest.raises(ValueError, match='job_timeout_ms'):
        _pg_to_bq_op(job_timeout_ms=bad_timeout)


def test_dry_run_never_defers_or_writes_checkpoints_or_io(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    client = CompositeBQClient(GenGCSStore())
    hook = GenGCSHook(client.gcs_store)
    _patch_bq(monkeypatch, client)
    _patch_gcs(monkeypatch, hook)
    monkeypatch.setattr(
        cmn,
        'run_source_sensor',
        lambda *a, **kw: pytest.fail('sensor must not run in dry_run'),
    )
    monkeypatch.setattr(
        PostgresToGCSOperator,
        'execute',
        lambda self, ctx: pytest.fail('PostgresToGCS must not run in dry_run'),
    )
    monkeypatch.setattr(
        GCSToPostgresOperator,
        'execute',
        lambda self, ctx: pytest.fail('GCSToPostgres must not run in dry_run'),
    )
    bq_store = RichStore()
    pg_store = RichStore()
    bq_op = _bq_to_pg_op(dry_run=True)
    pg_op = _pg_to_bq_op(dry_run=True, export_format='csv')
    assert bq_op.execute(_context(bq_store)) == 'public.dst'
    assert pg_op.execute(_context(pg_store)) == 'test-project.analytics.dst'
    assert bq_store.data == {}
    assert pg_store.data == {}
    assert client.queries == []
    assert client.extracts == []
    assert client.uri_loads == []
    assert hook.store.objects == {}


def test_asset_outlets_and_openlineage_facets_on_fresh_worker(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _install_fake_openlineage(monkeypatch)
    store_gcs = GenGCSStore()
    client = CompositeBQClient(store_gcs)
    hook = GenGCSHook(store_gcs)
    _patch_bq(monkeypatch, client)
    _patch_gcs(monkeypatch, hook)
    _patch_sensor(monkeypatch)
    _seed_bq_source(client)
    loaders = _capture_pg_loaders(monkeypatch)
    emits: list[Any] = []
    store = RichStore()
    bq_op = _bq_to_pg_op()
    _, trigger_kwargs, deferred_kwargs, rebuilt = _start_defer(
        bq_op, _context(store), client
    )
    assert emits == []
    payload = _drain(rebuilt)
    fresh_bq = _bq_to_pg_op()
    assert fresh_bq is not bq_op
    result = fresh_bq.execute_complete(
        _context(store), event=payload, **deferred_kwargs
    )
    assert result == 'public.dst'
    emits.extend(fresh_bq.outlets)
    assert len(emits) == 1
    assert len(loaders) == 1
    lineage = cast('Any', fresh_bq.get_openlineage_facets_on_complete(None))
    assert lineage is not None
    assert len(lineage.outputs) == 1
    assert lineage.outputs[0].name == 'public.dst'
    assert trigger_kwargs['job_id'] == client.jobs[trigger_kwargs['job_id']].job_id

    _install_fake_pg_export(monkeypatch, store_gcs)
    pg_store = RichStore()
    pg_op = _pg_to_bq_op(export_format='csv')
    _, trigger_kwargs_pg, deferred_kwargs_pg, rebuilt_pg = _start_defer(
        pg_op, _context(pg_store, task_id=TASK_ID), client
    )
    assert emits == [fresh_bq.outlets[0]]
    pg_payload = _drain(rebuilt_pg)
    fresh_pg = _pg_to_bq_op(export_format='csv')
    result_pg = fresh_pg.execute_complete(
        _context(pg_store), event=pg_payload, **deferred_kwargs_pg
    )
    assert result_pg == 'test-project.analytics.dst'
    emits.extend(fresh_pg.outlets)
    assert len(emits) == 2
    pg_lineage = cast('Any', fresh_pg.get_openlineage_facets_on_complete(None))
    assert pg_lineage is not None
    assert len(pg_lineage.outputs) == 1
    assert pg_lineage.outputs[0].name == 'test-project.analytics.dst'
    assert trigger_kwargs_pg['job_id'] in client.jobs


# --- BigQueryToPostgresOperator boundaries --------------------------------


@pytest.mark.parametrize(
    ('export_format', 'expected_bq_fmt', 'expect_header'),
    [
        ('parquet', 'PARQUET', False),
        ('csv', 'CSV', True),
        ('jsonl', 'NEWLINE_DELIMITED_JSON', False),
    ],
)
def test_bq_to_pg_table_extract_full_roundtrip(
    monkeypatch: pytest.MonkeyPatch,
    export_format: str,
    expected_bq_fmt: str,
    expect_header: bool,
) -> None:
    store_gcs = GenGCSStore()
    client = CompositeBQClient(store_gcs)
    hook = GenGCSHook(store_gcs)
    _patch_bq(monkeypatch, client)
    _patch_gcs(monkeypatch, hook)
    sensors = _patch_sensor(monkeypatch)
    _seed_bq_source(client)
    loaders = _capture_pg_loaders(monkeypatch)
    store = RichStore()
    store_gcs.put('staging-bkt', 'temp/bq_to_postgres/foreign/data.parquet', b'keep')
    foreign_gen = store_gcs.generation_of(
        'staging-bkt', 'temp/bq_to_postgres/foreign/data.parquet'
    )
    op = _bq_to_pg_op(export_format=export_format)
    _, deferred_kwargs, payload = _defer_and_drain(op, _context(store), client)
    staged = store_gcs.list_objects(
        'staging-bkt', prefix='temp/bq_to_postgres/composite_dag'
    )
    assert len(staged) == 1
    staged_gen = store_gcs.generation_of('staging-bkt', staged[0])
    assert store_gcs.delete_attempts == []
    assert store_gcs.exists('staging-bkt', staged[0])

    fresh = _bq_to_pg_op(export_format=export_format)
    result = fresh.execute_complete(_context(store), event=payload, **deferred_kwargs)
    assert result == 'public.dst'
    assert len(loaders) == 1
    loader = loaders[0]
    assert loader.target_table_name == 'public.dst'
    assert loader.replace is True
    assert loader.source_schema == {'id': 'INTEGER', 'name': 'STRING'}
    assert loader.object_name == staged[0]
    extract = client.extracts[0]
    assert extract['table'] == 'test-project.analytics.src'
    assert extract['job_config'].destination_format == expected_bq_fmt
    assert bool(getattr(extract['job_config'], 'print_header', False)) is expect_header
    assert not store_gcs.exists('staging-bkt', staged[0])
    assert store_gcs.delete_attempts[0][2] == staged_gen
    assert store_gcs.exists('staging-bkt', 'temp/bq_to_postgres/foreign/data.parquet')
    assert (
        store_gcs.generation_of(
            'staging-bkt', 'temp/bq_to_postgres/foreign/data.parquet'
        )
        == foreign_gen
    )
    assert len(sensors) == 1
    _assert_no_credentials(store.data, label='task_state_store_final')


@pytest.mark.parametrize('source_kind', ['sql', 'where'])
def test_bq_to_pg_sql_export_data_roundtrip_options(
    monkeypatch: pytest.MonkeyPatch,
    source_kind: str,
) -> None:
    store_gcs = GenGCSStore()
    client = CompositeBQClient(store_gcs)
    hook = GenGCSHook(store_gcs)
    _patch_bq(monkeypatch, client)
    _patch_gcs(monkeypatch, hook)
    _patch_sensor(monkeypatch)
    loaders = _capture_pg_loaders(monkeypatch)
    store = RichStore()
    opts: dict[str, Any] = {
        'maximum_bytes_billed': 10_000,
        'job_timeout_ms': 60_000,
        'export_format': 'csv',
    }
    if source_kind == 'sql':
        opts['source_project_dataset_table'] = None
        opts['sql'] = 'SELECT id, name FROM test-project.analytics.src WHERE id > 0'
    else:
        opts['where'] = 'id > 0'
    op = _bq_to_pg_op(**opts)
    _, deferred_kwargs, payload = _defer_and_drain(op, _context(store), client)
    export_queries = [q for q in client.queries if not q['dry_run']]
    assert len(export_queries) == 1
    q = export_queries[0]
    assert q['job_retry'] is None
    assert q['job_config'].maximum_bytes_billed == 10_000
    assert int(str(q['job_config'].job_timeout_ms)) == 60_000
    assert "format='CSV'" in q['sql']
    assert 'header=true' in q['sql']
    fresh = _bq_to_pg_op(**opts)
    result = fresh.execute_complete(_context(store), event=payload, **deferred_kwargs)
    assert result == 'public.dst'
    assert len(loaders) == 1
    assert cast('str', loaders[0].object_name).endswith('.csv')


def test_bq_to_pg_reader_safe_and_source_schema_preserved_across_defer(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    store_gcs = GenGCSStore()
    client = CompositeBQClient(store_gcs)
    hook = GenGCSHook(store_gcs)
    _patch_bq(monkeypatch, client)
    _patch_gcs(monkeypatch, hook)
    _patch_sensor(monkeypatch)
    _seed_bq_source(client)
    loaders = _capture_pg_loaders(monkeypatch)
    store = RichStore()
    op = _bq_to_pg_op(
        replace=True,
        replace_mode='reader_safe',
        replace_writer_lock='fail_fast',
        allow_empty_snapshot=False,
    )
    _, deferred_kwargs, payload = _defer_and_drain(op, _context(store), client)
    assert deferred_kwargs['deferred_state']['destination_table'] == 'public.dst'
    fresh = _bq_to_pg_op(
        replace=True,
        replace_mode='reader_safe',
        replace_writer_lock='fail_fast',
        allow_empty_snapshot=False,
    )
    assert (
        fresh.execute_complete(_context(store), event=payload, **deferred_kwargs)
        == 'public.dst'
    )
    loader = loaders[0]
    assert loader.replace is True
    assert loader.replace_mode == 'reader_safe'
    assert loader.replace_writer_lock == 'fail_fast'
    assert loader.allow_empty_snapshot is False
    assert loader.source_schema == {'id': 'INTEGER', 'name': 'STRING'}


def test_bq_to_pg_autodetect_json_switches_parquet_to_jsonl_across_defer(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    store_gcs = GenGCSStore()
    client = CompositeBQClient(store_gcs)
    client.query_schema = [
        bq.SchemaField('id', 'INTEGER'),
        bq.SchemaField('payload', 'JSON'),
    ]
    hook = GenGCSHook(store_gcs)
    _patch_bq(monkeypatch, client)
    _patch_gcs(monkeypatch, hook)
    _patch_sensor(monkeypatch)
    _seed_bq_source(
        client,
        schema=[
            bq.SchemaField('id', 'INTEGER'),
            bq.SchemaField('payload', 'JSON'),
        ],
    )
    loaders = _capture_pg_loaders(monkeypatch)
    store = RichStore()
    op = _bq_to_pg_op(
        export_format='parquet',
        gcs_temp_path='exports/orders.parquet',
        auto_detect_json_columns=True,
    )
    _, deferred_kwargs, payload = _defer_and_drain(op, _context(store), client)
    ds = deferred_kwargs['deferred_state']
    assert ds['export_format'] == 'jsonl'
    assert ds['staging_uri'].endswith('.jsonl')
    assert client.extracts[0]['job_config'].destination_format == (
        'NEWLINE_DELIMITED_JSON'
    )
    fresh = _bq_to_pg_op(
        export_format='parquet',
        gcs_temp_path='exports/orders.parquet',
        auto_detect_json_columns=True,
    )
    assert (
        fresh.execute_complete(_context(store), event=payload, **deferred_kwargs)
        == 'public.dst'
    )
    assert cast('str', loaders[0].object_name).endswith('.jsonl')
    assert loaders[0].source_schema == {'id': 'INTEGER', 'payload': 'JSON'}


def test_bq_to_pg_crash_after_submit_before_defer_reattaches(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    store_gcs = GenGCSStore()
    client = CompositeBQClient(store_gcs)
    hook = GenGCSHook(store_gcs)
    _patch_bq(monkeypatch, client)
    _patch_gcs(monkeypatch, hook)
    _patch_sensor(monkeypatch)
    _seed_bq_source(client)
    store = CrashStore(lambda key, _v: key == BQ_EXPORT_KEY)
    op = _bq_to_pg_op()
    with pytest.raises(SimulatedCrash):
        op.execute(_context(store, try_number=1))
    assert len(client.extracts) == 1
    assert BQ_EXPORT_KEY not in store.data
    transfer = _decode_checkpoint(store, TRANSFER_KEY)
    original_uri = transfer['metadata']['staging_uri']
    original_job_id = client.extracts[0]['job_id']
    assert original_job_id is not None

    _capture_pg_loaders(monkeypatch)
    retry_op = _bq_to_pg_op()
    _, trigger_kwargs, deferred_kwargs, rebuilt = _start_defer(
        retry_op, _context(store, try_number=2), client
    )
    assert len(client.extracts) == 1
    assert trigger_kwargs['job_id'] == original_job_id
    assert deferred_kwargs['deferred_state']['staging_uri'] == original_uri
    assert store_gcs.delete_attempts == []
    payload = _drain(rebuilt)
    fresh = _bq_to_pg_op()
    assert (
        fresh.execute_complete(_context(store), event=payload, **deferred_kwargs)
        == 'public.dst'
    )


def test_bq_to_pg_resume_after_export_done_skips_sensor_and_export(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    store_gcs = GenGCSStore()
    client = CompositeBQClient(store_gcs)
    hook = GenGCSHook(store_gcs)
    _patch_bq(monkeypatch, client)
    _patch_gcs(monkeypatch, hook)
    sensors = _patch_sensor(monkeypatch)
    _seed_bq_source(client)

    def _crash_first(_loader: GCSToPostgresOperator) -> BaseException | None:
        return SimulatedCrash('pg load crash') if len(loaders) == 1 else None

    loaders = _capture_pg_loaders(monkeypatch, fail_on=_crash_first)
    store = RichStore()
    op = _bq_to_pg_op()
    _, deferred_kwargs, payload = _defer_and_drain(op, _context(store), client)
    stored_objects = store_gcs.list_objects(
        'staging-bkt', prefix='temp/bq_to_postgres/composite_dag'
    )
    assert len(stored_objects) == 1
    fresh = _bq_to_pg_op()
    with pytest.raises(SimulatedCrash):
        fresh.execute_complete(_context(store), event=payload, **deferred_kwargs)
    assert len(loaders) == 1
    assert _decode_checkpoint(store, TRANSFER_KEY)['metadata']['stage'] == (
        'bq_export_done'
    )
    assert len(sensors) == 1
    retry = _bq_to_pg_op()
    result = retry.execute(_context(store, try_number=2))
    assert result == 'public.dst'
    assert len(sensors) == 1
    assert len(client.extracts) == 1
    assert len(loaders) == 2
    assert not store_gcs.exists('staging-bkt', stored_objects[0])
    assert _decode_checkpoint(store, TRANSFER_KEY)['metadata']['stage'] == 'completed'


def test_bq_to_pg_resume_after_pg_load_committed_no_repeated_load(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    store_gcs = GenGCSStore()
    client = CompositeBQClient(store_gcs)
    hook = GenGCSHook(store_gcs)
    _patch_bq(monkeypatch, client)
    _patch_gcs(monkeypatch, hook)
    _patch_sensor(monkeypatch)
    _seed_bq_source(client)
    cleanup_attempts = 0

    def _fail_cleanup_once(*args: Any, **kwargs: Any) -> None:
        nonlocal cleanup_attempts
        _ = (args, kwargs)
        cleanup_attempts += 1
        if cleanup_attempts == 1:
            raise RuntimeError('cleanup interrupted')

    monkeypatch.setattr(cmn, 'cleanup_gcs_owned', _fail_cleanup_once)
    loaders = _capture_pg_loaders(monkeypatch)
    store = RichStore()
    op = _bq_to_pg_op(replace=False)
    _, deferred_kwargs, payload = _defer_and_drain(op, _context(store), client)
    staged = store_gcs.list_objects(
        'staging-bkt', prefix='temp/bq_to_postgres/composite_dag'
    )
    fresh = _bq_to_pg_op(replace=False)
    with pytest.raises(RuntimeError, match='cleanup interrupted'):
        fresh.execute_complete(_context(store), event=payload, **deferred_kwargs)
    assert _decode_checkpoint(store, TRANSFER_KEY)['metadata']['stage'] == (
        'pg_load_committed'
    )
    monkeypatch.setattr(cmn, 'cleanup_gcs_owned', _real_cleanup)
    retry = _bq_to_pg_op(replace=False)
    assert retry.execute(_context(store, try_number=2)) == 'public.dst'
    assert len(loaders) == 1
    assert len(client.extracts) == 1
    assert not store_gcs.exists('staging-bkt', staged[0])
    cp = _decode_checkpoint(store, TRANSFER_KEY)
    assert cp['phase'] == 'completed'
    assert cp['metadata']['stage'] == 'completed'


_real_cleanup = cmn.cleanup_gcs_owned


def test_bq_to_pg_failed_export_retry_fresh_staging_and_deadline(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    store_gcs = GenGCSStore()
    client = CompositeBQClient(store_gcs)
    client.default_poll_states = ['error']
    hook = GenGCSHook(store_gcs)
    _patch_bq(monkeypatch, client)
    _patch_gcs(monkeypatch, hook)
    _patch_sensor(monkeypatch)
    _seed_bq_source(client)
    _capture_pg_loaders(monkeypatch)
    store = RichStore()
    op = _bq_to_pg_op(job_timeout_ms=120_000)
    _, deferred_kwargs, payload = _defer_and_drain(op, _context(store), client)
    first_uri = deferred_kwargs['deferred_state']['staging_uri']
    first_job = deferred_kwargs['deferred_state']['job_id']
    first_cp = dict(_decode_checkpoint(store, TRANSFER_KEY))
    first_deadline = first_cp['metadata']['deadline_iso']
    fresh = _bq_to_pg_op(job_timeout_ms=120_000)
    with pytest.raises(AirflowException):
        fresh.execute_complete(_context(store), event=payload, **deferred_kwargs)
    expired = _expire_deadline(store, TRANSFER_KEY, BQ_EXPORT_KEY)
    assert expired != first_deadline
    client.default_poll_states = ['pending', 'success']
    retry = _bq_to_pg_op(job_timeout_ms=120_000)
    _, retry_trigger, retry_kwargs, rebuilt = _start_defer(
        retry, _context(store, try_number=2), client
    )
    second_uri = retry_kwargs['deferred_state']['staging_uri']
    assert second_uri != first_uri
    assert retry_trigger['job_id'] != first_job
    deadline2 = retry_kwargs['deferred_state']['deadline_iso']
    assert isinstance(deadline2, str)
    assert datetime.fromisoformat(deadline2) > datetime.now(tz=UTC)
    assert len(client.extracts) == 2
    payload2 = _drain(rebuilt)
    fresh2 = _bq_to_pg_op(job_timeout_ms=120_000)
    assert (
        fresh2.execute_complete(_context(store), event=payload2, **retry_kwargs)
        == 'public.dst'
    )


def test_bq_to_pg_cleanup_preserves_foreign_and_replaced_generation(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    store_gcs = GenGCSStore()
    client = CompositeBQClient(store_gcs)
    hook = GenGCSHook(store_gcs)
    _patch_bq(monkeypatch, client)
    _patch_gcs(monkeypatch, hook)
    _patch_sensor(monkeypatch)
    _seed_bq_source(client)
    store = RichStore()
    op = _bq_to_pg_op()
    _, deferred_kwargs, payload = _defer_and_drain(op, _context(store), client)
    staged = store_gcs.list_objects(
        'staging-bkt', prefix='temp/bq_to_postgres/composite_dag'
    )
    assert len(staged) == 1
    store_gcs.set_generation('staging-bkt', staged[0], 20)
    store_gcs.put(
        'staging-bkt', 'temp/bq_to_postgres/other_attempt/data.parquet', b'foreign'
    )
    foreign_gen = store_gcs.generation_of(
        'staging-bkt', 'temp/bq_to_postgres/other_attempt/data.parquet'
    )

    def _concurrently_replace(loader: GCSToPostgresOperator) -> None:
        _ = loader
        store_gcs.set_generation(
            'staging-bkt', staged[0], 99, data=b'replaced-concurrently'
        )

    _capture_pg_loaders(monkeypatch, on_execute=_concurrently_replace)
    fresh = _bq_to_pg_op()
    assert (
        fresh.execute_complete(_context(store), event=payload, **deferred_kwargs)
        == 'public.dst'
    )
    assert ('staging-bkt', staged[0], 20) in store_gcs.delete_attempts
    assert store_gcs.exists('staging-bkt', staged[0])
    assert store_gcs.generation_of('staging-bkt', staged[0]) == 99
    assert store_gcs.exists(
        'staging-bkt', 'temp/bq_to_postgres/other_attempt/data.parquet'
    )
    assert (
        store_gcs.generation_of(
            'staging-bkt', 'temp/bq_to_postgres/other_attempt/data.parquet'
        )
        == foreign_gen
    )


@pytest.mark.parametrize('cancel_on_kill', [True, False])
def test_bq_to_pg_deadline_expired_before_defer_cancels_and_cleans(
    monkeypatch: pytest.MonkeyPatch,
    cancel_on_kill: bool,
) -> None:
    store_gcs = GenGCSStore()
    client = CompositeBQClient(store_gcs)
    client.submit_delay = 0.05
    client.partial_write = True
    hook = GenGCSHook(store_gcs)
    _patch_bq(monkeypatch, client)
    _patch_gcs(monkeypatch, hook)
    _patch_sensor(monkeypatch)
    _seed_bq_source(client)
    store = RichStore()
    op = _bq_to_pg_op(job_timeout_ms=5, cancel_on_kill=cancel_on_kill)
    with pytest.raises(AirflowTaskTimeout):
        op.execute(_context(store))
    job_id = client.extracts[0]['job_id']
    assert job_id is not None
    if cancel_on_kill:
        assert len(client.cancel_job_calls) == 1
        assert client.jobs[job_id].cancelled
    else:
        assert client.cancel_job_calls == []
    assert store_gcs.list_objects('staging-bkt', prefix='temp/') == []
    assert store_gcs.delete_attempts
    assert all(gen is not None for _, _, gen in store_gcs.delete_attempts)
    cp = _decode_checkpoint(store, TRANSFER_KEY)
    assert cp['phase'] == 'failed'


def test_bq_to_pg_deadline_expired_in_complete_for_active_job_times_out(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    store_gcs = GenGCSStore()
    client = CompositeBQClient(store_gcs)
    hook = GenGCSHook(store_gcs)
    _patch_bq(monkeypatch, client)
    _patch_gcs(monkeypatch, hook)
    _patch_sensor(monkeypatch)
    _seed_bq_source(client)
    store = RichStore()
    op = _bq_to_pg_op()
    _, _trigger_kwargs, deferred_kwargs, _rebuilt = _start_defer(
        op, _context(store), client
    )
    expired = _expire_deadline(store, TRANSFER_KEY, BQ_EXPORT_KEY)
    damaged = dict(deferred_kwargs)
    state = dict(cast('dict[str, Any]', damaged['deferred_state']))
    state['deadline_iso'] = expired
    damaged['deferred_state'] = state
    fresh = _bq_to_pg_op()
    with pytest.raises(AirflowTaskTimeout):
        fresh.execute_complete(
            _context(store),
            event={'status': 'success', 'job_id': state['job_id']},
            **damaged,
        )
    assert client.cancel_job_calls


def test_bq_to_pg_succeeded_job_does_not_timeout_in_wait_or_complete(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    store_gcs = GenGCSStore()
    client = CompositeBQClient(store_gcs)
    hook = GenGCSHook(store_gcs)
    _patch_bq(monkeypatch, client)
    _patch_gcs(monkeypatch, hook)
    _patch_sensor(monkeypatch)
    _seed_bq_source(client)
    _capture_pg_loaders(monkeypatch)
    store = RichStore()
    op = _bq_to_pg_op()
    _, _trigger_kwargs, deferred_kwargs, rebuilt = _start_defer(
        op, _context(store), client
    )
    job_id = deferred_kwargs['deferred_state']['job_id']
    job = client.jobs[job_id]
    payload = _drain(rebuilt)
    assert job.state == 'DONE'
    past = datetime.now(tz=UTC) - timedelta(minutes=5)
    cmn.wait_for_bq_job(
        job,
        operation='bq_export',
        job_id=job_id,
        deadline_dt=past,
        cancel_on_kill=True,
        client=client,
        project_id=None,
        location=None,
    )
    assert client.cancel_job_calls == []
    state = dict(cast('dict[str, Any]', deferred_kwargs['deferred_state']))
    state['deadline_iso'] = None
    damaged = {'deferred_state': state}
    fresh = _bq_to_pg_op()
    result = fresh.execute_complete(_context(store), event=payload, **damaged)
    assert result == 'public.dst'
    assert client.cancel_job_calls == []


def test_bq_to_pg_load_deadline_expired_in_bq_export_done_cleans_and_fails(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    store_gcs = GenGCSStore()
    client = CompositeBQClient(store_gcs)
    hook = GenGCSHook(store_gcs)
    _patch_bq(monkeypatch, client)
    _patch_gcs(monkeypatch, hook)
    _patch_sensor(monkeypatch)
    _seed_bq_source(client)
    _capture_pg_loaders(monkeypatch)
    store = RichStore()
    op = _bq_to_pg_op()
    _, deferred_kwargs, payload = _defer_and_drain(op, _context(store), client)
    staged = store_gcs.list_objects(
        'staging-bkt', prefix='temp/bq_to_postgres/composite_dag'
    )
    fresh0 = _bq_to_pg_op()
    with pytest.raises(SimulatedCrash):
        raise SimulatedCrash('skip')
    _ = fresh0
    expired = _expire_deadline(store, TRANSFER_KEY)
    damaged = dict(deferred_kwargs)
    state = dict(cast('dict[str, Any]', damaged['deferred_state']))
    state['deadline_iso'] = expired
    damaged['deferred_state'] = state
    fresh = _bq_to_pg_op()
    with pytest.raises(AirflowTaskTimeout):
        fresh.execute_complete(_context(store), event=payload, **damaged)
    assert store_gcs.list_objects('staging-bkt', prefix='temp/') == []
    assert staged
    assert _decode_checkpoint(store, TRANSFER_KEY)['phase'] == 'failed'


@pytest.mark.parametrize('cancel_on_kill', [True, False])
def test_bq_to_pg_result_timeout_cancels_and_raises(
    monkeypatch: pytest.MonkeyPatch,
    cancel_on_kill: bool,
) -> None:
    store_gcs = GenGCSStore()
    client = CompositeBQClient(store_gcs)
    client.default_result_timeout_error = True
    client.cancel_behavior = 'mark_failed'
    hook = GenGCSHook(store_gcs)
    _patch_bq(monkeypatch, client)
    _patch_gcs(monkeypatch, hook)
    _patch_sensor(monkeypatch)
    _seed_bq_source(client)
    store = RichStore()
    op = _bq_to_pg_op(
        deferrable=False,
        allow_empty_snapshot=None,
        cancel_on_kill=cancel_on_kill,
        job_timeout_ms=60_000,
    )
    with pytest.raises(AirflowTaskTimeout):
        op.execute(_context(store))
    job_id = client.extracts[0]['job_id']
    if cancel_on_kill:
        assert len(client.cancel_job_calls) == 1
        assert client.jobs[job_id].cancelled
    else:
        assert client.cancel_job_calls == []


@pytest.mark.parametrize(
    'failure_mode',
    ['trigger_error', 'empty_event', 'missing_job_id', 'job_error', 'pg_error'],
)
def test_bq_to_pg_terminal_failures_cleanup_own_generation_bound_staging(  # noqa: PLR0915
    monkeypatch: pytest.MonkeyPatch,
    failure_mode: str,
) -> None:
    store_gcs = GenGCSStore()
    client = CompositeBQClient(store_gcs)
    if failure_mode == 'trigger_error':
        client.default_poll_states = ['error']
    hook = GenGCSHook(store_gcs)
    _patch_bq(monkeypatch, client)
    _patch_gcs(monkeypatch, hook)
    _patch_sensor(monkeypatch)
    _seed_bq_source(client)
    store_gcs.put(
        'staging-bkt', 'temp/bq_to_postgres/foreign_attempt/data.parquet', b'keep'
    )
    foreign_key = ('staging-bkt', 'temp/bq_to_postgres/foreign_attempt/data.parquet')
    foreign_gen = store_gcs.generations[foreign_key]
    if failure_mode == 'trigger_error':
        client.partial_write = True
    if failure_mode == 'pg_error':
        _capture_pg_loaders(
            monkeypatch, fail_on=lambda _l: RuntimeError('pg load failed')
        )
    else:
        _capture_pg_loaders(monkeypatch)
    store = RichStore()
    op = _bq_to_pg_op()
    _, deferred_kwargs, payload = _defer_and_drain(op, _context(store), client)
    if failure_mode == 'trigger_error':
        fresh = _bq_to_pg_op()
        with pytest.raises(AirflowException):
            fresh.execute_complete(_context(store), event=payload, **deferred_kwargs)
    elif failure_mode == 'empty_event':
        staged = store_gcs.list_objects(
            'staging-bkt', prefix='temp/bq_to_postgres/composite_dag'
        )
        assert staged
        fresh = _bq_to_pg_op()
        with pytest.raises(AirflowException):
            fresh.execute_complete(_context(store), event={}, **deferred_kwargs)
    elif failure_mode == 'missing_job_id':
        payload_cp = _decode_checkpoint(store, TRANSFER_KEY)
        meta = payload_cp['metadata']
        staging_uri = str(meta['staging_uri'])
        parent = staging_uri.rsplit('/', 1)[0]
        store_gcs.put(
            'staging-bkt',
            f'{parent}/data-partial.parquet',
            b'partial',
        )
        meta.pop('bq_job_id', None)
        meta.pop('bq_project_id', None)
        payload_cp['job_id'] = 'pending'
        store.data.pop(BQ_EXPORT_KEY, None)
        fresh = _bq_to_pg_op()
        with pytest.raises(AirflowException):
            fresh.execute_complete(_context(store), event={'status': 'success'})
    elif failure_mode == 'job_error':
        job_id = deferred_kwargs['deferred_state']['job_id']
        job = client.jobs[job_id]
        job.state = 'DONE'
        job.error_result = {'reason': 'backendError', 'message': 'boom'}
        fresh = _bq_to_pg_op()
        with pytest.raises(AirflowException, match='boom'):
            fresh.execute_complete(_context(store), event=payload, **deferred_kwargs)
    else:
        fresh = _bq_to_pg_op()
        with pytest.raises(RuntimeError, match='pg load failed'):
            fresh.execute_complete(_context(store), event=payload, **deferred_kwargs)
    leftover = store_gcs.list_objects(
        'staging-bkt', prefix='temp/bq_to_postgres/composite_dag'
    )
    assert leftover == []
    assert store_gcs.delete_attempts
    assert all(gen is not None for _, _, gen in store_gcs.delete_attempts)
    assert store_gcs.exists(
        'staging-bkt', 'temp/bq_to_postgres/foreign_attempt/data.parquet'
    )
    assert store_gcs.generations[foreign_key] == foreign_gen
    cp = _decode_checkpoint(store, TRANSFER_KEY)
    assert cp['phase'] == 'failed'
    _assert_no_credentials(store.data, label='task_state_store_final')


@pytest.mark.parametrize('scenario', ['success', 'failure', 'timeout'])
def test_bq_to_pg_cleanup_temp_files_false_preserves_objects(
    monkeypatch: pytest.MonkeyPatch,
    scenario: str,
) -> None:
    store_gcs = GenGCSStore()
    client = CompositeBQClient(store_gcs)
    hook = GenGCSHook(store_gcs)
    _patch_bq(monkeypatch, client)
    _patch_gcs(monkeypatch, hook)
    _patch_sensor(monkeypatch)
    _seed_bq_source(client)
    fail = (
        (lambda _l: RuntimeError('pg load failed')) if scenario == 'failure' else None
    )
    _capture_pg_loaders(monkeypatch, fail_on=fail)
    store = RichStore()
    op = _bq_to_pg_op(cleanup_temp_files=False)
    _, deferred_kwargs, payload = _defer_and_drain(op, _context(store), client)
    staged = store_gcs.list_objects(
        'staging-bkt', prefix='temp/bq_to_postgres/composite_dag'
    )
    assert staged
    damaged = dict(deferred_kwargs)
    if scenario == 'timeout':
        expired = _expire_deadline(store, TRANSFER_KEY)
        state = dict(cast('dict[str, Any]', damaged['deferred_state']))
        state['deadline_iso'] = expired
        damaged['deferred_state'] = state
    fresh = _bq_to_pg_op(cleanup_temp_files=False)
    if scenario == 'success':
        assert (
            fresh.execute_complete(_context(store), event=payload, **damaged)
            == 'public.dst'
        )
    elif scenario == 'failure':
        with pytest.raises(RuntimeError, match='pg load failed'):
            fresh.execute_complete(_context(store), event=payload, **damaged)
    else:
        with pytest.raises(AirflowTaskTimeout):
            fresh.execute_complete(_context(store), event=payload, **damaged)
    assert store_gcs.delete_attempts == []
    assert (
        store_gcs.list_objects(
            'staging-bkt', prefix='temp/bq_to_postgres/composite_dag'
        )
        == staged
    )


@pytest.mark.parametrize('cancel_on_kill', [True, False])
def test_bq_to_pg_on_kill_cancels_active_job_only_when_enabled(
    monkeypatch: pytest.MonkeyPatch,
    cancel_on_kill: bool,
) -> None:
    store_gcs = GenGCSStore()
    client = CompositeBQClient(store_gcs)
    hook = GenGCSHook(store_gcs)
    _patch_bq(monkeypatch, client)
    _patch_gcs(monkeypatch, hook)
    _patch_sensor(monkeypatch)
    _seed_bq_source(client)
    store = RichStore()
    op = _bq_to_pg_op(cancel_on_kill=cancel_on_kill)
    _, trigger_kwargs, _deferred_kwargs, _rebuilt = _start_defer(
        op, _context(store), client
    )
    op.on_kill()
    if cancel_on_kill:
        assert len(client.cancel_job_calls) == 1
        assert client.jobs[trigger_kwargs['job_id']].cancelled
    else:
        assert client.cancel_job_calls == []


# --- PostgresToBigQueryOperator boundaries --------------------------------


@pytest.mark.parametrize(
    ('export_format', 'shards', 'partition_by', 'partition_type', 'cluster_fields'),
    [
        ('csv', 1, 'created_at', 'HOUR', ['id', 'name']),
        ('csv', 3, None, 'DAY', None),
        ('jsonl', 1, 'event_ts', 'DAY', None),
    ],
)
def test_pg_to_bq_full_roundtrip_defers_and_cleans_generation_bound(  # noqa: PLR0915
    monkeypatch: pytest.MonkeyPatch,
    export_format: str,
    shards: int,
    partition_by: str | None,
    partition_type: str,
    cluster_fields: list[str] | None,
) -> None:
    store_gcs = GenGCSStore()
    client = CompositeBQClient(store_gcs)
    hook = GenGCSHook(store_gcs)
    _patch_bq(monkeypatch, client)
    _patch_gcs(monkeypatch, hook)
    sensors = _patch_sensor(monkeypatch)
    exports = _install_fake_pg_export(
        monkeypatch,
        store_gcs,
        export_format=export_format,
        shards=shards,
    )
    foreign_obj = 'temp/postgres_to_bq/foreign_attempt/data.csv'
    store_gcs.put('staging-bkt', foreign_obj, b'keep')
    foreign_gen = store_gcs.generation_of('staging-bkt', foreign_obj)
    op = _pg_to_bq_op(
        export_format=export_format,
        shard_size_mb=8 if shards > 1 else None,
        partition_by=partition_by,
        partition_type=partition_type,
        cluster_fields=cluster_fields,
    )
    store = HistoryStore()
    _, deferred_kwargs, payload = _defer_and_drain(op, _context(store), client)
    assert len(exports) == 1
    assert len(sensors) == 1
    cp_tr = _decode_checkpoint(store, TRANSFER_KEY)
    assert 'pg_staged' in store.stages
    assert cp_tr['metadata']['stage'] == 'bq_load_pending'
    cp_bq = _decode_checkpoint(store, BQ_LOAD_KEY)
    assert cp_bq['job_id'] == deferred_kwargs['deferred_state']['job_id']
    assert store_gcs.delete_attempts == []
    staged = store_gcs.list_objects(
        'staging-bkt', prefix='temp/postgres_to_bq/composite_dag'
    )
    data_objs = [o for o in staged if not o.endswith('.schema.json')]
    schema_objs = [o for o in staged if o.endswith('.schema.json')]
    assert len(data_objs) == shards
    assert len(schema_objs) == 1
    schema = json.loads(store_gcs.get('staging-bkt', schema_objs[0]))
    assert [f['name'] for f in schema] == ['id', 'name']
    assert len(client.uri_loads) == 1
    load = client.uri_loads[0]
    assert load['destination'] == 'test-project.analytics.dst'
    assert len(load['uris']) == shards
    assert schema_objs[0] not in [
        u.removeprefix('gs://staging-bkt/') for u in load['uris']
    ]
    expected_fmt = 'CSV' if export_format == 'csv' else 'NEWLINE_DELIMITED_JSON'
    cfg = load['job_config']
    assert cfg.source_format == expected_fmt
    assert [f.name for f in cfg.schema] == ['id', 'name']
    assert [f.field_type for f in cfg.schema] == ['INTEGER', 'STRING']
    if export_format == 'csv':
        assert cfg.skip_leading_rows == 1
    if partition_by is not None:
        assert cfg.time_partitioning.field == partition_by
        assert cfg.time_partitioning.type_ == partition_type
    if cluster_fields is not None:
        assert list(cfg.clustering_fields) == cluster_fields
    fresh = _pg_to_bq_op(
        export_format=export_format,
        shard_size_mb=8 if shards > 1 else None,
        partition_by=partition_by,
        partition_type=partition_type,
        cluster_fields=cluster_fields,
    )
    assert (
        fresh.execute_complete(_context(store), event=payload, **deferred_kwargs)
        == 'test-project.analytics.dst'
    )
    assert store_gcs.delete_attempts
    assert all(gen is not None for _, _, gen in store_gcs.delete_attempts)
    assert (
        store_gcs.list_objects(
            'staging-bkt', prefix='temp/postgres_to_bq/composite_dag'
        )
        == []
    )
    assert store_gcs.exists('staging-bkt', foreign_obj)
    assert store_gcs.generation_of('staging-bkt', foreign_obj) == foreign_gen
    assert _decode_checkpoint(store, TRANSFER_KEY)['phase'] == 'completed'
    _assert_no_credentials(store.data, label='task_state_store_final')


@pytest.mark.parametrize('create_if_empty', [True, False])
def test_pg_to_bq_zero_rows_synchronous_and_cleans_receipts(
    monkeypatch: pytest.MonkeyPatch,
    create_if_empty: bool,
) -> None:
    store_gcs = GenGCSStore()
    client = CompositeBQClient(store_gcs)
    hook = GenGCSHook(store_gcs)
    _patch_bq(monkeypatch, client)
    _patch_gcs(monkeypatch, hook)
    _patch_sensor(monkeypatch)
    _install_fake_pg_export(monkeypatch, store_gcs, rows=0, export_format='csv')
    monkeypatch.setattr(cmn, 'ensure_bq_dataset', lambda *a, **kw: None)
    store_gcs.put('staging-bkt', 'temp/postgres_to_bq/foreign/data.csv', b'keep')
    store = RichStore()
    op = _pg_to_bq_op(create_if_empty=create_if_empty, export_format='csv')
    result = op.execute(_context(store))
    assert result == 'test-project.analytics.dst'
    assert client.uri_loads == []
    assert (
        store_gcs.list_objects(
            'staging-bkt', prefix='temp/postgres_to_bq/composite_dag'
        )
        == []
    )
    assert store_gcs.delete_attempts
    assert all(gen is not None for _, _, gen in store_gcs.delete_attempts)
    assert store_gcs.exists('staging-bkt', 'temp/postgres_to_bq/foreign/data.csv')
    cp = _decode_checkpoint(store, TRANSFER_KEY)
    assert cp['phase'] == 'completed'


@pytest.mark.parametrize('create_if_empty', [True, False])
def test_pg_to_bq_zero_rows_ensure_dataset_failure_cleans_and_fails(
    monkeypatch: pytest.MonkeyPatch,
    create_if_empty: bool,
) -> None:
    store_gcs = GenGCSStore()
    client = CompositeBQClient(store_gcs)
    hook = GenGCSHook(store_gcs)
    _patch_bq(monkeypatch, client)
    _patch_gcs(monkeypatch, hook)
    _patch_sensor(monkeypatch)
    _install_fake_pg_export(monkeypatch, store_gcs, rows=0, export_format='csv')
    monkeypatch.setattr(
        cmn,
        'ensure_bq_dataset',
        lambda *a, **kw: (_ for _ in ()).throw(RuntimeError('dataset failed')),
    )
    store_gcs.put('staging-bkt', 'temp/postgres_to_bq/foreign/data.csv', b'keep')
    store = RichStore()
    op = _pg_to_bq_op(create_if_empty=create_if_empty, export_format='csv')
    with pytest.raises(RuntimeError, match='dataset failed'):
        op.execute(_context(store))
    assert (
        store_gcs.list_objects(
            'staging-bkt', prefix='temp/postgres_to_bq/composite_dag'
        )
        == []
    )
    assert store_gcs.delete_attempts
    assert all(gen is not None for _, _, gen in store_gcs.delete_attempts)
    assert store_gcs.exists('staging-bkt', 'temp/postgres_to_bq/foreign/data.csv')
    assert _decode_checkpoint(store, TRANSFER_KEY)['phase'] == 'failed'


def test_pg_to_bq_interruption_during_upload_cleans_partial_with_precondition(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    store_gcs = GenGCSStore()
    client = CompositeBQClient(store_gcs)
    hook = GenGCSHook(store_gcs)
    _patch_bq(monkeypatch, client)
    _patch_gcs(monkeypatch, hook)
    _patch_sensor(monkeypatch)
    _install_fake_pg_export(
        monkeypatch,
        store_gcs,
        export_format='csv',
        partial_upload_failure=True,
    )
    store_gcs.put('staging-bkt', 'temp/postgres_to_bq/foreign/data.csv', b'keep')
    foreign_gen = store_gcs.generation_of(
        'staging-bkt', 'temp/postgres_to_bq/foreign/data.csv'
    )
    store = RichStore()
    op = _pg_to_bq_op(export_format='csv')
    with pytest.raises(RuntimeError, match='upload interrupted'):
        op.execute(_context(store))
    assert (
        store_gcs.list_objects(
            'staging-bkt', prefix='temp/postgres_to_bq/composite_dag'
        )
        == []
    )
    assert store_gcs.delete_attempts
    assert all(gen is not None for _, _, gen in store_gcs.delete_attempts)
    assert store_gcs.exists('staging-bkt', 'temp/postgres_to_bq/foreign/data.csv')
    assert (
        store_gcs.generation_of('staging-bkt', 'temp/postgres_to_bq/foreign/data.csv')
        == foreign_gen
    )
    assert _decode_checkpoint(store, TRANSFER_KEY)['phase'] == 'failed'


def test_pg_to_bq_resume_after_pg_staged_skips_pg_extraction(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    store_gcs = GenGCSStore()
    client = CompositeBQClient(store_gcs)
    client.crash_load_once = True
    hook = GenGCSHook(store_gcs)
    _patch_bq(monkeypatch, client)
    _patch_gcs(monkeypatch, hook)
    _patch_sensor(monkeypatch)
    exports = _install_fake_pg_export(monkeypatch, store_gcs, export_format='csv')
    store = RichStore()
    op = _pg_to_bq_op(export_format='csv')
    with pytest.raises(SimulatedCrash):
        op.execute(_context(store))
    cp = _decode_checkpoint(store, TRANSFER_KEY)
    assert cp['metadata']['stage'] == 'pg_staged'
    staged = store_gcs.list_objects(
        'staging-bkt', prefix='temp/postgres_to_bq/composite_dag'
    )
    assert len(staged) == 2
    assert len(exports) == 1

    monkeypatch.setattr(
        PostgresToGCSOperator,
        'execute',
        lambda *a, **kw: pytest.fail('PG extraction must not rerun'),
    )
    retry = _pg_to_bq_op(export_format='csv')
    _, _trigger, deferred_kwargs, rebuilt = _start_defer(
        retry, _context(store, try_number=2), client
    )
    assert len(exports) == 1
    assert len(client.uri_loads) == 1
    assert store_gcs.delete_attempts == []
    assert deferred_kwargs['deferred_state']['source_uris'] == [
        f'gs://staging-bkt/{obj}' for obj in staged if not obj.endswith('.schema.json')
    ]
    payload = _drain(rebuilt)
    fresh = _pg_to_bq_op(export_format='csv')
    assert (
        fresh.execute_complete(_context(store), event=payload, **deferred_kwargs)
        == 'test-project.analytics.dst'
    )
    assert (
        store_gcs.list_objects(
            'staging-bkt', prefix='temp/postgres_to_bq/composite_dag'
        )
        == []
    )


@pytest.mark.parametrize('mode', ['submit_before_checkpoint', 'during_deferral'])
def test_pg_to_bq_interruption_after_load_submitted_reattaches(
    monkeypatch: pytest.MonkeyPatch,
    mode: str,
) -> None:
    store_gcs = GenGCSStore()
    client = CompositeBQClient(store_gcs)
    hook = GenGCSHook(store_gcs)
    _patch_bq(monkeypatch, client)
    _patch_gcs(monkeypatch, hook)
    _patch_sensor(monkeypatch)
    exports = _install_fake_pg_export(monkeypatch, store_gcs, export_format='csv')
    if mode == 'submit_before_checkpoint':
        store = CrashStore(lambda key, _v: key == BQ_LOAD_KEY)
        op = _pg_to_bq_op(export_format='csv')
        with pytest.raises(SimulatedCrash):
            op.execute(_context(store))
        cp_tr = _decode_checkpoint(store, TRANSFER_KEY)
        assert cp_tr['metadata']['stage'] == 'pg_staged'
        assert len(client.uri_loads) == 1
        first_job_id = client.uri_loads[0]['job_id']
        assert first_job_id is not None
        assert BQ_LOAD_KEY not in store.data
    else:
        store = RichStore()
        op = _pg_to_bq_op(export_format='csv')
        _, trigger_kwargs, _dk, _rebuilt = _start_defer(op, _context(store), client)
        first_job_id = trigger_kwargs['job_id']
    staged = store_gcs.list_objects(
        'staging-bkt', prefix='temp/postgres_to_bq/composite_dag'
    )
    assert len(exports) == 1
    assert len(client.uri_loads) == 1
    monkeypatch.setattr(
        PostgresToGCSOperator,
        'execute',
        lambda *a, **kw: pytest.fail('PG extraction must not rerun'),
    )
    retry = _pg_to_bq_op(export_format='csv')
    _, retry_trigger, retry_kwargs, rebuilt = _start_defer(
        retry, _context(store, try_number=2), client
    )
    assert len(client.uri_loads) == 1
    assert retry_trigger['job_id'] == first_job_id
    assert retry_kwargs['deferred_state']['source_uris'] == [
        f'gs://staging-bkt/{obj}' for obj in staged if not obj.endswith('.schema.json')
    ]
    payload = _drain(rebuilt)
    fresh = _pg_to_bq_op(export_format='csv')
    assert (
        fresh.execute_complete(_context(store), event=payload, **retry_kwargs)
        == 'test-project.analytics.dst'
    )
    assert (
        store_gcs.list_objects(
            'staging-bkt', prefix='temp/postgres_to_bq/composite_dag'
        )
        == []
    )


def test_pg_to_bq_resume_after_bq_succeeded_before_commit_save_no_double_append(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    store_gcs = GenGCSStore()
    client = CompositeBQClient(store_gcs)
    hook = GenGCSHook(store_gcs)
    _patch_bq(monkeypatch, client)
    _patch_gcs(monkeypatch, hook)
    _patch_sensor(monkeypatch)
    exports = _install_fake_pg_export(monkeypatch, store_gcs, export_format='csv')
    _seed_bq_source(
        client,
        table_id='test-project.analytics.dst',
        schema=[bq.SchemaField('id', 'INTEGER')],
    )
    client.table_rows['test-project.analytics.dst'] = [{'id': 0}]
    store = CrashStore(
        lambda key, value: (
            key == TRANSFER_KEY
            and isinstance(value, dict)
            and cast('dict[str, Any]', value.get('metadata', {})).get('stage')
            == 'bq_load_committed'
        ),
        error=RuntimeError,
    )
    op = _pg_to_bq_op(export_format='csv', write_disposition='WRITE_APPEND')
    _, deferred_kwargs, payload = _defer_and_drain(op, _context(store), client)
    staged = store_gcs.list_objects(
        'staging-bkt', prefix='temp/postgres_to_bq/composite_dag'
    )
    assert client.table_rows['test-project.analytics.dst'] == [
        {'id': 0},
        {'id': 1},
        {'id': 2},
    ]
    fresh = _pg_to_bq_op(export_format='csv', write_disposition='WRITE_APPEND')
    with pytest.raises(RuntimeError, match='simulated store failure'):
        fresh.execute_complete(_context(store), event=payload, **deferred_kwargs)
    cp_tr = _decode_checkpoint(store, TRANSFER_KEY)
    assert cp_tr['phase'] != 'failed'
    assert cp_tr['metadata']['stage'] != 'failed'
    assert store_gcs.delete_attempts == []
    assert (
        store_gcs.list_objects(
            'staging-bkt', prefix='temp/postgres_to_bq/composite_dag'
        )
        == staged
    )
    monkeypatch.setattr(
        PostgresToGCSOperator,
        'execute',
        lambda *a, **kw: pytest.fail('PG extraction must not rerun'),
    )
    retry = _pg_to_bq_op(export_format='csv', write_disposition='WRITE_APPEND')
    assert retry.execute(_context(store, try_number=2)) == (
        'test-project.analytics.dst'
    )
    assert len(exports) == 1
    assert len(client.uri_loads) == 1
    assert client.table_rows['test-project.analytics.dst'] == [
        {'id': 0},
        {'id': 1},
        {'id': 2},
    ]
    assert (
        store_gcs.list_objects(
            'staging-bkt', prefix='temp/postgres_to_bq/composite_dag'
        )
        == []
    )
    assert _decode_checkpoint(store, TRANSFER_KEY)['phase'] == 'completed'


def test_pg_to_bq_resume_after_commit_cleanup_failure_no_double_append(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    store_gcs = GenGCSStore()
    client = CompositeBQClient(store_gcs)
    hook = GenGCSHook(store_gcs)
    _patch_bq(monkeypatch, client)
    _patch_gcs(monkeypatch, hook)
    _patch_sensor(monkeypatch)
    _install_fake_pg_export(monkeypatch, store_gcs, export_format='csv')
    _seed_bq_source(
        client,
        table_id='test-project.analytics.dst',
        schema=[bq.SchemaField('id', 'INTEGER')],
    )
    client.table_rows['test-project.analytics.dst'] = [{'id': 0}]
    cleanup_calls = 0

    def _fail_first_cleanup(*args: Any, **kwargs: Any) -> None:
        nonlocal cleanup_calls
        _ = (args, kwargs)
        cleanup_calls += 1
        if cleanup_calls == 1:
            raise RuntimeError('cleanup interrupted')

    monkeypatch.setattr(cmn, 'cleanup_gcs_owned', _fail_first_cleanup)
    store = RichStore()
    op = _pg_to_bq_op(export_format='csv', write_disposition='WRITE_APPEND')
    _, deferred_kwargs, payload = _defer_and_drain(op, _context(store), client)
    staged = store_gcs.list_objects(
        'staging-bkt', prefix='temp/postgres_to_bq/composite_dag'
    )
    fresh = _pg_to_bq_op(export_format='csv', write_disposition='WRITE_APPEND')
    with pytest.raises(RuntimeError, match='cleanup interrupted'):
        fresh.execute_complete(_context(store), event=payload, **deferred_kwargs)
    cp_tr = _decode_checkpoint(store, TRANSFER_KEY)
    assert cp_tr['metadata']['stage'] == 'bq_load_committed'
    assert (
        store_gcs.list_objects(
            'staging-bkt', prefix='temp/postgres_to_bq/composite_dag'
        )
        == staged
    )
    monkeypatch.setattr(cmn, 'cleanup_gcs_owned', _real_cleanup)
    retry = _pg_to_bq_op(export_format='csv', write_disposition='WRITE_APPEND')
    assert retry.execute(_context(store, try_number=2)) == (
        'test-project.analytics.dst'
    )
    assert len(client.uri_loads) == 1
    assert client.table_rows['test-project.analytics.dst'] == [
        {'id': 0},
        {'id': 1},
        {'id': 2},
    ]
    assert (
        store_gcs.list_objects(
            'staging-bkt', prefix='temp/postgres_to_bq/composite_dag'
        )
        == []
    )
    assert _decode_checkpoint(store, TRANSFER_KEY)['phase'] == 'completed'


def test_pg_to_bq_transient_trigger_error_probes_succeeded_job_first(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    store_gcs = GenGCSStore()
    client = CompositeBQClient(store_gcs)
    hook = GenGCSHook(store_gcs)
    _patch_bq(monkeypatch, client)
    _patch_gcs(monkeypatch, hook)
    _patch_sensor(monkeypatch)
    _install_fake_pg_export(monkeypatch, store_gcs, export_format='csv')
    _seed_bq_source(
        client,
        table_id='test-project.analytics.dst',
        schema=[bq.SchemaField('id', 'INTEGER')],
    )
    client.table_rows['test-project.analytics.dst'] = [{'id': 0}]
    store = RichStore()
    op = _pg_to_bq_op(export_format='csv', write_disposition='WRITE_APPEND')
    _, trigger_kwargs, deferred_kwargs, _rebuilt = _start_defer(
        op, _context(store), client
    )
    job = client.jobs[trigger_kwargs['job_id']]
    job.state = 'DONE'
    job._apply_done()
    assert client.table_rows['test-project.analytics.dst'] == [
        {'id': 0},
        {'id': 1},
        {'id': 2},
    ]
    fresh = _pg_to_bq_op(export_format='csv', write_disposition='WRITE_APPEND')
    result = fresh.execute_complete(
        _context(store),
        event={'status': 'error', 'message': 'transient trigger error'},
        **deferred_kwargs,
    )
    assert result == 'test-project.analytics.dst'
    assert len(client.uri_loads) == 1
    assert client.table_rows['test-project.analytics.dst'] == [
        {'id': 0},
        {'id': 1},
        {'id': 2},
    ]
    assert client.cancel_job_calls == []
    assert (
        store_gcs.list_objects(
            'staging-bkt', prefix='temp/postgres_to_bq/composite_dag'
        )
        == []
    )
    assert _decode_checkpoint(store, TRANSFER_KEY)['phase'] == 'completed'


@pytest.mark.parametrize('failure_kind', ['timeout', 'error'])
def test_pg_to_bq_cancel_on_kill_false_preserves_active_staging(
    monkeypatch: pytest.MonkeyPatch,
    failure_kind: str,
) -> None:
    store_gcs = GenGCSStore()
    client = CompositeBQClient(store_gcs)
    hook = GenGCSHook(store_gcs)
    _patch_bq(monkeypatch, client)
    _patch_gcs(monkeypatch, hook)
    _patch_sensor(monkeypatch)
    _install_fake_pg_export(monkeypatch, store_gcs, export_format='csv')
    store = RichStore()
    op = _pg_to_bq_op(export_format='csv', cancel_on_kill=False)
    _, _trigger, deferred_kwargs, _rebuilt = _start_defer(op, _context(store), client)
    staged = store_gcs.list_objects(
        'staging-bkt', prefix='temp/postgres_to_bq/composite_dag'
    )
    damaged = dict(deferred_kwargs)
    if failure_kind == 'timeout':
        expired = _expire_deadline(store, TRANSFER_KEY)
        state = dict(cast('dict[str, Any]', damaged['deferred_state']))
        state['deadline_iso'] = expired
        damaged['deferred_state'] = state
        event = {'status': 'success'}
        expected_exc: type[BaseException] = AirflowTaskTimeout
    else:
        event = {'status': 'error', 'message': 'trigger failed'}
        expected_exc = AirflowException
    fresh = _pg_to_bq_op(export_format='csv', cancel_on_kill=False)
    with pytest.raises(expected_exc):
        fresh.execute_complete(_context(store), event=event, **damaged)
    assert client.cancel_job_calls == []
    cp_tr = _decode_checkpoint(store, TRANSFER_KEY)
    assert cp_tr['metadata']['stage'] != 'failed'
    assert cp_tr['metadata']['stage'] in {'bq_load_pending', 'pg_staged'}
    assert (
        store_gcs.list_objects(
            'staging-bkt', prefix='temp/postgres_to_bq/composite_dag'
        )
        == staged
    )


def test_pg_to_bq_cancel_leaves_active_job_preserves_staging(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    store_gcs = GenGCSStore()
    client = CompositeBQClient(store_gcs)
    client.cancel_behavior = 'leave_active'
    hook = GenGCSHook(store_gcs)
    _patch_bq(monkeypatch, client)
    _patch_gcs(monkeypatch, hook)
    _patch_sensor(monkeypatch)
    _install_fake_pg_export(monkeypatch, store_gcs, export_format='csv')
    store = RichStore()
    op = _pg_to_bq_op(export_format='csv', cancel_on_kill=True)
    _, trigger_kwargs, deferred_kwargs, _rebuilt = _start_defer(
        op, _context(store), client
    )
    staged = store_gcs.list_objects(
        'staging-bkt', prefix='temp/postgres_to_bq/composite_dag'
    )
    fresh = _pg_to_bq_op(export_format='csv', cancel_on_kill=True)
    with pytest.raises(AirflowException):
        fresh.execute_complete(
            _context(store),
            event={'status': 'error', 'message': 'trigger failed'},
            **deferred_kwargs,
        )
    assert len(client.cancel_job_calls) == 1
    assert client.jobs[trigger_kwargs['job_id']].cancelled
    cp_tr = _decode_checkpoint(store, TRANSFER_KEY)
    assert cp_tr['metadata']['stage'] != 'failed'
    assert (
        store_gcs.list_objects(
            'staging-bkt', prefix='temp/postgres_to_bq/composite_dag'
        )
        == staged
    )


def test_pg_to_bq_cancel_transition_failed_cleans_and_marks_failed(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    store_gcs = GenGCSStore()
    client = CompositeBQClient(store_gcs)
    client.cancel_behavior = 'mark_failed'
    hook = GenGCSHook(store_gcs)
    _patch_bq(monkeypatch, client)
    _patch_gcs(monkeypatch, hook)
    _patch_sensor(monkeypatch)
    _install_fake_pg_export(monkeypatch, store_gcs, export_format='csv')
    store_gcs.put('staging-bkt', 'temp/postgres_to_bq/foreign/data.csv', b'keep')
    store = RichStore()
    op = _pg_to_bq_op(export_format='csv', cancel_on_kill=True)
    _, _trigger, deferred_kwargs, _rebuilt = _start_defer(op, _context(store), client)
    fresh = _pg_to_bq_op(export_format='csv', cancel_on_kill=True)
    with pytest.raises(AirflowException):
        fresh.execute_complete(
            _context(store),
            event={'status': 'error', 'message': 'trigger failed'},
            **deferred_kwargs,
        )
    assert len(client.cancel_job_calls) == 1
    assert (
        store_gcs.list_objects(
            'staging-bkt', prefix='temp/postgres_to_bq/composite_dag'
        )
        == []
    )
    assert store_gcs.delete_attempts
    assert all(gen is not None for _, _, gen in store_gcs.delete_attempts)
    assert store_gcs.exists('staging-bkt', 'temp/postgres_to_bq/foreign/data.csv')
    cp_tr = _decode_checkpoint(store, TRANSFER_KEY)
    assert cp_tr['phase'] == 'failed'
    assert cp_tr['metadata']['stage'] == 'failed'
    cp_bq = _decode_checkpoint(store, BQ_LOAD_KEY)
    assert cp_bq['phase'] == 'failed'
    _assert_no_credentials(store.data, label='task_state_store_final')


def test_pg_to_bq_cleanup_preserves_foreign_and_replaced_generation(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    store_gcs = GenGCSStore()
    client = CompositeBQClient(store_gcs)
    hook = GenGCSHook(store_gcs)
    _patch_bq(monkeypatch, client)
    _patch_gcs(monkeypatch, hook)
    _patch_sensor(monkeypatch)
    _install_fake_pg_export(monkeypatch, store_gcs, export_format='csv')
    foreign_obj = 'temp/postgres_to_bq/other_attempt/data.csv'
    store_gcs.put('staging-bkt', foreign_obj, b'keep')
    foreign_gen = store_gcs.generation_of('staging-bkt', foreign_obj)
    store = RichStore()
    op = _pg_to_bq_op(export_format='csv')
    _, deferred_kwargs, payload = _defer_and_drain(op, _context(store), client)
    staged = store_gcs.list_objects(
        'staging-bkt', prefix='temp/postgres_to_bq/composite_dag'
    )
    data_obj = next(o for o in staged if not o.endswith('.schema.json'))
    schema_obj = next(o for o in staged if o.endswith('.schema.json'))
    store_gcs.set_generation('staging-bkt', data_obj, 41)
    store_gcs.set_generation(
        'staging-bkt', data_obj, 99, data=b'concurrent-replacement'
    )
    cp_tr = _decode_checkpoint(store, TRANSFER_KEY)
    receipts = cmn.decode_gcs_receipts(cp_tr['metadata']['receipts_json'])
    receipts[data_obj] = 41
    cp_tr['metadata']['receipts_json'] = cmn.encode_gcs_receipts(receipts)
    store.set(TRANSFER_KEY, cp_tr)
    state = dict(cast('dict[str, Any]', deferred_kwargs['deferred_state']))
    state_receipts = dict(cast('dict[str, Any]', state.get('receipts', {})))
    state_receipts[data_obj] = 41
    state['receipts'] = state_receipts
    damaged = {'deferred_state': state}
    fresh = _pg_to_bq_op(export_format='csv')
    assert (
        fresh.execute_complete(_context(store), event=payload, **damaged)
        == 'test-project.analytics.dst'
    )
    attempts = {(obj, gen) for _, obj, gen in store_gcs.delete_attempts}
    assert (data_obj, 41) in attempts
    assert (schema_obj, 99) not in attempts
    assert store_gcs.exists('staging-bkt', data_obj)
    assert store_gcs.generation_of('staging-bkt', data_obj) == 99
    assert not store_gcs.exists('staging-bkt', schema_obj)
    assert store_gcs.exists('staging-bkt', foreign_obj)
    assert store_gcs.generation_of('staging-bkt', foreign_obj) == foreign_gen


def test_pg_to_bq_replaced_generation_before_load_refuses_and_reextracts(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    store_gcs = GenGCSStore()
    client = CompositeBQClient(store_gcs)
    client.crash_load_once = True
    hook = GenGCSHook(store_gcs)
    _patch_bq(monkeypatch, client)
    _patch_gcs(monkeypatch, hook)
    _patch_sensor(monkeypatch)
    exports = _install_fake_pg_export(monkeypatch, store_gcs, export_format='csv')
    store_gcs.put('staging-bkt', 'temp/postgres_to_bq/foreign/data.csv', b'keep')
    store = RichStore()
    op = _pg_to_bq_op(export_format='csv')
    with pytest.raises(SimulatedCrash):
        op.execute(_context(store))
    staged = store_gcs.list_objects(
        'staging-bkt', prefix='temp/postgres_to_bq/composite_dag'
    )
    data_obj = next(o for o in staged if not o.endswith('.schema.json'))
    schema_obj = next(o for o in staged if o.endswith('.schema.json'))
    store_gcs.set_generation('staging-bkt', data_obj, 41)
    store_gcs.set_generation('staging-bkt', data_obj, 99, data=b'foreign-replacement')
    cp_tr = _decode_checkpoint(store, TRANSFER_KEY)
    receipts = cmn.decode_gcs_receipts(cp_tr['metadata']['receipts_json'])
    receipts[data_obj] = 41
    cp_tr['metadata']['receipts_json'] = cmn.encode_gcs_receipts(receipts)
    store.set(TRANSFER_KEY, cp_tr)
    retry = _pg_to_bq_op(export_format='csv')
    _, _trigger_kwargs, retry_kwargs, rebuilt = _start_defer(
        retry, _context(store, try_number=2), client
    )
    assert len(exports) == 2
    assert len(client.uri_loads) == 1
    assert store_gcs.exists('staging-bkt', data_obj)
    assert store_gcs.generation_of('staging-bkt', data_obj) == 99
    assert not store_gcs.exists('staging-bkt', schema_obj)
    assert (data_obj, 41) in {(obj, gen) for _, obj, gen in store_gcs.delete_attempts}
    assert retry_kwargs['deferred_state']['staging_object'] != data_obj
    new_data = [
        o
        for o in store_gcs.list_objects(
            'staging-bkt', prefix='temp/postgres_to_bq/composite_dag'
        )
        if not o.endswith('.schema.json') and o != data_obj
    ]
    assert len(new_data) == 1
    assert new_data[0] != data_obj
    payload = _drain(rebuilt)
    fresh = _pg_to_bq_op(export_format='csv')
    assert (
        fresh.execute_complete(_context(store), event=payload, **retry_kwargs)
        == 'test-project.analytics.dst'
    )
    assert store_gcs.exists('staging-bkt', data_obj)
    assert store_gcs.generation_of('staging-bkt', data_obj) == 99


def test_pg_to_bq_partial_missing_generation_includes_all_shards_but_cleans_bound(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    store_gcs = GenGCSStore()
    client = CompositeBQClient(store_gcs)
    hook = GenGCSHook(store_gcs)
    _patch_bq(monkeypatch, client)
    _patch_gcs(monkeypatch, hook)
    _patch_sensor(monkeypatch)
    _install_fake_pg_export(
        monkeypatch,
        store_gcs,
        export_format='csv',
        shards=3,
        missing_gen_first_shard=True,
    )
    store = RichStore()
    op = _pg_to_bq_op(export_format='csv', shard_size_mb=5)
    _, _trigger, deferred_kwargs, rebuilt = _start_defer(op, _context(store), client)
    source_uris = deferred_kwargs['deferred_state']['source_uris']
    assert len(source_uris) == 3
    staged = store_gcs.list_objects(
        'staging-bkt', prefix='temp/postgres_to_bq/composite_dag'
    )
    data_objs = sorted(o for o in staged if not o.endswith('.schema.json'))
    assert source_uris == [f'gs://staging-bkt/{o}' for o in data_objs]
    first_data = data_objs[0]
    schema_obj = next(o for o in staged if o.endswith('.schema.json'))
    payload = _drain(rebuilt)
    fresh = _pg_to_bq_op(export_format='csv', shard_size_mb=5)
    assert (
        fresh.execute_complete(_context(store), event=payload, **deferred_kwargs)
        == 'test-project.analytics.dst'
    )
    deleted = {obj for _, obj, _ in store_gcs.delete_attempts}
    assert first_data not in deleted
    assert store_gcs.exists('staging-bkt', first_data)
    assert not store_gcs.exists('staging-bkt', schema_obj)
    assert all(gen is not None for _, _, gen in store_gcs.delete_attempts)


def test_pg_to_bq_missing_schema_json_raises_and_cleans_staging(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    store_gcs = GenGCSStore()
    client = CompositeBQClient(store_gcs)
    hook = GenGCSHook(store_gcs)
    _patch_bq(monkeypatch, client)
    _patch_gcs(monkeypatch, hook)
    _patch_sensor(monkeypatch)
    _install_fake_pg_export(
        monkeypatch,
        store_gcs,
        export_format='csv',
        missing_schema_bytes=True,
    )
    store = RichStore()
    op = _pg_to_bq_op(export_format='csv')
    with pytest.raises(FileNotFoundError):
        op.execute(_context(store))
    assert client.uri_loads == []
    assert (
        store_gcs.list_objects(
            'staging-bkt', prefix='temp/postgres_to_bq/composite_dag'
        )
        == []
    )
    data_deletes = [d for d in store_gcs.delete_attempts if d[1].endswith('.csv')]
    assert data_deletes
    assert all(gen is not None for _, _, gen in data_deletes)
    assert _decode_checkpoint(store, TRANSFER_KEY)['phase'] == 'failed'


def test_pg_to_bq_ensure_bq_dataset_none_falls_back_to_hook(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    store_gcs = GenGCSStore()
    client = CompositeBQClient(store_gcs)
    hook = GenGCSHook(store_gcs)
    _patch_bq(monkeypatch, client)
    _patch_gcs(monkeypatch, hook)
    _patch_sensor(monkeypatch)
    _install_fake_pg_export(monkeypatch, store_gcs, export_format='csv')
    monkeypatch.setattr(cmn, 'ensure_bq_dataset', lambda *a, **kw: None)
    store = RichStore()
    op = _pg_to_bq_op(export_format='csv')
    _, deferred_kwargs, payload = _defer_and_drain(op, _context(store), client)
    assert len(client.uri_loads) == 1
    fresh = _pg_to_bq_op(export_format='csv')
    assert (
        fresh.execute_complete(_context(store), event=payload, **deferred_kwargs)
        == 'test-project.analytics.dst'
    )


def test_pg_to_bq_deadline_expired_before_load_submit_cleans_and_fails(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    store_gcs = GenGCSStore()
    client = CompositeBQClient(store_gcs)
    hook = GenGCSHook(store_gcs)
    _patch_bq(monkeypatch, client)
    _patch_gcs(monkeypatch, hook)
    _patch_sensor(monkeypatch)
    calls: list[PostgresToGCSOperator] = []

    def _slow_execute(self_ext: PostgresToGCSOperator, context: Any) -> str:
        _ = context
        calls.append(self_ext)
        time.sleep(0.03)
        bucket = self_ext.bucket_name
        sch = self_ext.schema_filename or f'{self_ext.object_name}.schema.json'
        self_ext.schema_filename = sch
        self_ext.actual_export_format = 'csv'
        data_gen = store_gcs.put(bucket, self_ext.object_name, b'data')
        schema_gen = store_gcs.put(
            bucket,
            sch,
            json.dumps([
                {'name': 'id', 'type': 'INTEGER', 'mode': 'NULLABLE'}
            ]).encode(),
        )
        self_ext.last_uploaded_objects = {
            self_ext.object_name: data_gen,
            sch: schema_gen,
        }
        self_ext.last_summary = modes.OperationSummary(
            'export', rows_extracted=2, rows_loaded=2, format_used='csv'
        )
        return f'gs://{bucket}/{self_ext.object_name}'

    monkeypatch.setattr(PostgresToGCSOperator, 'execute', _slow_execute)
    store = RichStore()
    op = _pg_to_bq_op(export_format='csv', job_timeout_ms=5)
    with pytest.raises(AirflowTaskTimeout):
        op.execute(_context(store))
    assert len(calls) == 1
    assert client.uri_loads == []
    assert client.cancel_job_calls == []
    assert _decode_checkpoint(store, TRANSFER_KEY)['metadata']['stage'] == ('pg_staged')


def test_pg_to_bq_cancel_api_error_does_not_mask_original_error_or_skip_cleanup(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    store_gcs = GenGCSStore()
    client = CompositeBQClient(store_gcs)
    client.cancel_behavior = 'mark_failed_and_raise'
    hook = GenGCSHook(store_gcs)
    _patch_bq(monkeypatch, client)
    _patch_gcs(monkeypatch, hook)
    _patch_sensor(monkeypatch)
    _install_fake_pg_export(monkeypatch, store_gcs, export_format='csv')
    store = RichStore()
    op = _pg_to_bq_op(export_format='csv', cancel_on_kill=True)
    _, _trigger, deferred_kwargs, _rebuilt = _start_defer(op, _context(store), client)
    fresh = _pg_to_bq_op(export_format='csv', cancel_on_kill=True)
    with pytest.raises(AirflowException):
        fresh.execute_complete(
            _context(store),
            event={'status': 'error', 'message': 'trigger failed'},
            **deferred_kwargs,
        )
    assert len(client.cancel_job_calls) == 1
    assert (
        store_gcs.list_objects(
            'staging-bkt', prefix='temp/postgres_to_bq/composite_dag'
        )
        == []
    )
    assert store_gcs.delete_attempts
    assert _decode_checkpoint(store, TRANSFER_KEY)['phase'] == 'failed'


@pytest.mark.parametrize('scenario', ['success', 'failure'])
def test_pg_to_bq_cleanup_temp_files_false_preserves_objects(
    monkeypatch: pytest.MonkeyPatch,
    scenario: str,
) -> None:
    store_gcs = GenGCSStore()
    client = CompositeBQClient(store_gcs)
    hook = GenGCSHook(store_gcs)
    _patch_bq(monkeypatch, client)
    _patch_gcs(monkeypatch, hook)
    _patch_sensor(monkeypatch)
    _install_fake_pg_export(monkeypatch, store_gcs, export_format='csv')
    store = RichStore()
    op = _pg_to_bq_op(export_format='csv', cleanup_temp_files=False)
    _, trigger_kwargs, deferred_kwargs, rebuilt = _start_defer(
        op, _context(store), client
    )
    staged = store_gcs.list_objects(
        'staging-bkt', prefix='temp/postgres_to_bq/composite_dag'
    )
    assert staged
    payload = _drain(rebuilt)
    if scenario == 'failure':
        client.jobs[trigger_kwargs['job_id']].error_result = {
            'reason': 'backendError',
            'message': 'load failed',
        }
        client.jobs[trigger_kwargs['job_id']].state = 'DONE'
        fresh = _pg_to_bq_op(export_format='csv', cleanup_temp_files=False)
        with pytest.raises(AirflowException):
            fresh.execute_complete(_context(store), event=payload, **deferred_kwargs)
    else:
        fresh = _pg_to_bq_op(export_format='csv', cleanup_temp_files=False)
        assert (
            fresh.execute_complete(_context(store), event=payload, **deferred_kwargs)
            == 'test-project.analytics.dst'
        )
    assert store_gcs.delete_attempts == []
    assert (
        store_gcs.list_objects(
            'staging-bkt', prefix='temp/postgres_to_bq/composite_dag'
        )
        == staged
    )


@pytest.mark.parametrize('cancel_mode', ['cancel', 'cancel_error'])
def test_pg_to_bq_on_kill_cancels_active_job_only_when_enabled(
    monkeypatch: pytest.MonkeyPatch,
    cancel_mode: str,
) -> None:
    store_gcs = GenGCSStore()
    client = CompositeBQClient(store_gcs)
    if cancel_mode == 'cancel_error':
        client.cancel_behavior = 'raise_api_error'
    hook = GenGCSHook(store_gcs)
    _patch_bq(monkeypatch, client)
    _patch_gcs(monkeypatch, hook)
    _patch_sensor(monkeypatch)
    _install_fake_pg_export(monkeypatch, store_gcs, export_format='csv')
    store = RichStore()
    op = _pg_to_bq_op(export_format='csv', cancel_on_kill=True)
    _, trigger_kwargs, _dk, _rebuilt = _start_defer(op, _context(store), client)
    op.on_kill()
    assert len(client.cancel_job_calls) == 1
    assert trigger_kwargs['job_id'] in client.jobs
    disabled = _pg_to_bq_op(export_format='csv', cancel_on_kill=False)
    store2 = RichStore()
    _start_defer(disabled, _context(store2), client)
    before = len(client.cancel_job_calls)
    disabled.on_kill()
    assert len(client.cancel_job_calls) == before


def test_pg_to_bq_stale_fingerprint_checkpoints_ignored_in_execute_complete(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    store_gcs = GenGCSStore()
    client = CompositeBQClient(store_gcs)
    hook = GenGCSHook(store_gcs)
    _patch_bq(monkeypatch, client)
    _patch_gcs(monkeypatch, hook)
    _patch_sensor(monkeypatch)
    _install_fake_pg_export(monkeypatch, store_gcs, export_format='csv')
    store_gcs.put('staging-bkt', 'temp/postgres_to_bq/foreign/data.csv', b'keep')
    foreign_gen = store_gcs.generation_of(
        'staging-bkt', 'temp/postgres_to_bq/foreign/data.csv'
    )
    store = RichStore()
    op = _pg_to_bq_op(export_format='csv')
    _, deferred_kwargs, payload = _defer_and_drain(op, _context(store), client)
    staged = store_gcs.list_objects(
        'staging-bkt', prefix='temp/postgres_to_bq/composite_dag'
    )
    tr_raw = dict(_decode_checkpoint(store, TRANSFER_KEY))
    tr_raw['fingerprint'] = 'unrelated-transfer-fp'
    tr_meta = dict(cast('dict[str, Any]', tr_raw.get('metadata', {})))
    tr_meta['stage'] = 'bq_load_committed'
    tr_meta['receipts'] = {'temp/postgres_to_bq/foreign/data.csv': 1}
    tr_raw['metadata'] = tr_meta
    store.set(TRANSFER_KEY, tr_raw)
    bq_raw = dict(_decode_checkpoint(store, BQ_LOAD_KEY))
    bq_raw['fingerprint'] = 'unrelated-bq-fp'
    bq_raw['job_id'] = 'bogus_job'
    store.set(BQ_LOAD_KEY, bq_raw)
    fresh = _pg_to_bq_op(export_format='csv')
    result = fresh.execute_complete(_context(store), event=payload, **deferred_kwargs)
    assert result == 'test-project.analytics.dst'
    assert (
        store_gcs.list_objects(
            'staging-bkt', prefix='temp/postgres_to_bq/composite_dag'
        )
        == []
    )
    assert store_gcs.exists('staging-bkt', 'temp/postgres_to_bq/foreign/data.csv')
    assert (
        store_gcs.generation_of('staging-bkt', 'temp/postgres_to_bq/foreign/data.csv')
        == foreign_gen
    )
    assert staged


def test_bq_to_pg_resume_after_export_done_replaced_generation_reexports(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    store_gcs = GenGCSStore()
    client = CompositeBQClient(store_gcs)
    hook = GenGCSHook(store_gcs)
    _patch_bq(monkeypatch, client)
    _patch_gcs(monkeypatch, hook)
    _patch_sensor(monkeypatch)
    _seed_bq_source(client)

    def _crash_first(_loader: GCSToPostgresOperator) -> BaseException | None:
        return SimulatedCrash('pg load crash') if len(loaders) == 1 else None

    loaders = _capture_pg_loaders(monkeypatch, fail_on=_crash_first)
    store = RichStore()
    op = _bq_to_pg_op()
    _, deferred_kwargs, payload = _defer_and_drain(op, _context(store), client)
    old_uri = deferred_kwargs['deferred_state']['staging_uri']
    staged = store_gcs.list_objects(
        'staging-bkt', prefix='temp/bq_to_postgres/composite_dag'
    )
    assert len(staged) == 1
    old_gen = store_gcs.generation_of('staging-bkt', staged[0])
    assert old_gen is not None
    fresh = _bq_to_pg_op()
    with pytest.raises(SimulatedCrash):
        fresh.execute_complete(_context(store), event=payload, **deferred_kwargs)
    assert len(loaders) == 1
    assert len(client.extracts) == 1
    assert _decode_checkpoint(store, TRANSFER_KEY)['metadata']['stage'] == (
        'bq_export_done'
    )
    store_gcs.set_generation('staging-bkt', staged[0], 99, data=b'foreign-99')
    retry = _bq_to_pg_op()
    _, _trigger_kwargs, retry_kwargs, rebuilt = _start_defer(
        retry, _context(store, try_number=2), client
    )
    new_uri = retry_kwargs['deferred_state']['staging_uri']
    assert new_uri != old_uri
    assert len(client.extracts) == 2
    payload2 = _drain(rebuilt)
    new_objects = [
        obj
        for obj in store_gcs.list_objects(
            'staging-bkt', prefix='temp/bq_to_postgres/composite_dag'
        )
        if obj != staged[0]
    ]
    assert len(new_objects) == 1
    new_obj = new_objects[0]
    fresh2 = _bq_to_pg_op()
    assert (
        fresh2.execute_complete(_context(store), event=payload2, **retry_kwargs)
        == 'public.dst'
    )
    assert len(loaders) == 2
    assert loaders[1].object_name == new_obj
    assert not store_gcs.exists('staging-bkt', new_obj)
    assert ('staging-bkt', staged[0], old_gen) in store_gcs.delete_attempts
    assert store_gcs.exists('staging-bkt', staged[0])
    assert store_gcs.generation_of('staging-bkt', staged[0]) == 99
    assert store_gcs.get('staging-bkt', staged[0]) == b'foreign-99'
    assert ('staging-bkt', staged[0]) not in store_gcs.deleted
    assert _decode_checkpoint(store, TRANSFER_KEY)['metadata']['stage'] == ('completed')
    _assert_no_credentials(store.data, label='task_state_store_final')


def test_bq_to_pg_replay_execute_complete_after_pg_load_committed(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    store_gcs = GenGCSStore()
    client = CompositeBQClient(store_gcs)
    hook = GenGCSHook(store_gcs)
    _patch_bq(monkeypatch, client)
    _patch_gcs(monkeypatch, hook)
    _patch_sensor(monkeypatch)
    _seed_bq_source(client)
    cleanup_calls = 0

    def _fail_first_cleanup(*args: Any, **kwargs: Any) -> None:
        nonlocal cleanup_calls
        _ = (args, kwargs)
        cleanup_calls += 1
        if cleanup_calls == 1:
            raise RuntimeError('cleanup interrupted')

    monkeypatch.setattr(cmn, 'cleanup_gcs_owned', _fail_first_cleanup)
    loaders = _capture_pg_loaders(monkeypatch)
    store = RichStore()
    op = _bq_to_pg_op(replace=False)
    _, deferred_kwargs, payload = _defer_and_drain(op, _context(store), client)
    staged = store_gcs.list_objects(
        'staging-bkt', prefix='temp/bq_to_postgres/composite_dag'
    )
    assert len(staged) == 1
    staged_gen = store_gcs.generation_of('staging-bkt', staged[0])
    fresh = _bq_to_pg_op(replace=False)
    with pytest.raises(RuntimeError, match='cleanup interrupted'):
        fresh.execute_complete(_context(store), event=payload, **deferred_kwargs)
    assert len(loaders) == 1
    assert _decode_checkpoint(store, TRANSFER_KEY)['metadata']['stage'] == (
        'pg_load_committed'
    )
    assert store_gcs.exists('staging-bkt', staged[0])
    get_job_before = len(client.get_job_calls)
    monkeypatch.setattr(cmn, 'cleanup_gcs_owned', _real_cleanup)
    fresh2 = _bq_to_pg_op(replace=False)
    assert (
        fresh2.execute_complete(_context(store), event=payload, **deferred_kwargs)
        == 'public.dst'
    )
    assert len(loaders) == 1
    assert len(client.get_job_calls) == get_job_before
    assert len(client.extracts) == 1
    assert not store_gcs.exists('staging-bkt', staged[0])
    assert store_gcs.delete_attempts
    assert all(gen is not None for _, _, gen in store_gcs.delete_attempts)
    assert ('staging-bkt', staged[0], staged_gen) in store_gcs.delete_attempts
    cp = _decode_checkpoint(store, TRANSFER_KEY)
    assert cp['phase'] == 'completed'
    assert cp['metadata']['stage'] == 'completed'
    _assert_no_credentials(store.data, label='task_state_store_final')


def test_pg_to_bq_replay_execute_complete_after_bq_load_committed(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    store_gcs = GenGCSStore()
    client = CompositeBQClient(store_gcs)
    hook = GenGCSHook(store_gcs)
    _patch_bq(monkeypatch, client)
    _patch_gcs(monkeypatch, hook)
    _patch_sensor(monkeypatch)
    _install_fake_pg_export(monkeypatch, store_gcs, export_format='csv')
    _seed_bq_source(
        client,
        table_id='test-project.analytics.dst',
        schema=[bq.SchemaField('id', 'INTEGER')],
    )
    client.table_rows['test-project.analytics.dst'] = [{'id': 0}]
    cleanup_calls = 0

    def _fail_first_cleanup(*args: Any, **kwargs: Any) -> None:
        nonlocal cleanup_calls
        _ = (args, kwargs)
        cleanup_calls += 1
        if cleanup_calls == 1:
            raise RuntimeError('cleanup interrupted')

    monkeypatch.setattr(cmn, 'cleanup_gcs_owned', _fail_first_cleanup)
    store = RichStore()
    op = _pg_to_bq_op(export_format='csv', write_disposition='WRITE_APPEND')
    _, deferred_kwargs, payload = _defer_and_drain(op, _context(store), client)
    staged = store_gcs.list_objects(
        'staging-bkt', prefix='temp/postgres_to_bq/composite_dag'
    )
    assert staged
    fresh = _pg_to_bq_op(export_format='csv', write_disposition='WRITE_APPEND')
    with pytest.raises(RuntimeError, match='cleanup interrupted'):
        fresh.execute_complete(_context(store), event=payload, **deferred_kwargs)
    assert len(client.uri_loads) == 1
    assert _decode_checkpoint(store, TRANSFER_KEY)['metadata']['stage'] == (
        'bq_load_committed'
    )
    get_job_before = len(client.get_job_calls)
    monkeypatch.setattr(cmn, 'cleanup_gcs_owned', _real_cleanup)
    fresh2 = _pg_to_bq_op(export_format='csv', write_disposition='WRITE_APPEND')
    assert (
        fresh2.execute_complete(_context(store), event=payload, **deferred_kwargs)
        == 'test-project.analytics.dst'
    )
    assert len(client.uri_loads) == 1
    assert len(client.get_job_calls) == get_job_before
    assert client.table_rows['test-project.analytics.dst'] == [
        {'id': 0},
        {'id': 1},
        {'id': 2},
    ]
    assert (
        store_gcs.list_objects(
            'staging-bkt', prefix='temp/postgres_to_bq/composite_dag'
        )
        == []
    )
    assert store_gcs.delete_attempts
    assert all(gen is not None for _, _, gen in store_gcs.delete_attempts)
    cp = _decode_checkpoint(store, TRANSFER_KEY)
    assert cp['phase'] == 'completed'
    assert cp['metadata']['stage'] == 'completed'
    _assert_no_credentials(store.data, label='task_state_store_final')


def test_pg_to_bq_post_job_failure_probes_succeeded_job_and_preserves_staging(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    store_gcs = GenGCSStore()
    client = CompositeBQClient(store_gcs)
    hook = GenGCSHook(store_gcs)
    _patch_bq(monkeypatch, client)
    _patch_gcs(monkeypatch, hook)
    _patch_sensor(monkeypatch)
    _install_fake_pg_export(monkeypatch, store_gcs, export_format='csv')
    _seed_bq_source(
        client,
        table_id='test-project.analytics.dst',
        schema=[bq.SchemaField('id', 'INTEGER')],
    )
    client.table_rows['test-project.analytics.dst'] = [{'id': 0}]
    store = RichStore()
    op = _pg_to_bq_op(export_format='csv', write_disposition='WRITE_APPEND')
    _, trigger_kwargs, deferred_kwargs, _rebuilt = _start_defer(
        op, _context(store), client
    )
    staged = store_gcs.list_objects(
        'staging-bkt', prefix='temp/postgres_to_bq/composite_dag'
    )
    assert staged
    assert _decode_checkpoint(store, TRANSFER_KEY)['metadata']['stage'] == (
        'bq_load_pending'
    )
    assert _decode_checkpoint(store, BQ_LOAD_KEY)['phase'] == 'deferred'
    job = client.jobs[trigger_kwargs['job_id']]
    job.state = 'DONE'
    job._apply_done()
    original_save = PostgresToBigQueryOperator._save_bq_checkpoint
    save_calls = 0

    def _boom_once(self: Any, *args: Any, **kwargs: Any) -> None:
        nonlocal save_calls
        save_calls += 1
        if save_calls == 1:
            raise RuntimeError('post-job boom')
        original_save(self, *args, **kwargs)

    monkeypatch.setattr(PostgresToBigQueryOperator, '_save_bq_checkpoint', _boom_once)
    fresh = _pg_to_bq_op(export_format='csv', write_disposition='WRITE_APPEND')
    with pytest.raises(RuntimeError, match='post-job boom'):
        fresh.execute_complete(
            _context(store), event={'status': 'success'}, **deferred_kwargs
        )
    assert (
        store_gcs.list_objects(
            'staging-bkt', prefix='temp/postgres_to_bq/composite_dag'
        )
        == staged
    )
    assert store_gcs.delete_attempts == []
    assert client.cancel_job_calls == []
    cp_tr = _decode_checkpoint(store, TRANSFER_KEY)
    assert cp_tr['metadata']['stage'] == 'bq_load_pending'
    assert cp_tr['phase'] != 'failed'
    assert _decode_checkpoint(store, BQ_LOAD_KEY)['phase'] == 'deferred'
    _assert_no_credentials(store.data, label='task_state_store_final')


def test_pg_to_bq_failure_probe_short_circuits_when_bq_load_completed(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    store_gcs = GenGCSStore()
    client = CompositeBQClient(store_gcs)
    hook = GenGCSHook(store_gcs)
    _patch_bq(monkeypatch, client)
    _patch_gcs(monkeypatch, hook)
    _patch_sensor(monkeypatch)
    _install_fake_pg_export(monkeypatch, store_gcs, export_format='csv')
    store = RichStore()
    op = _pg_to_bq_op(export_format='csv')
    _, _trigger_kwargs, deferred_kwargs, _rebuilt = _start_defer(
        op, _context(store), client
    )
    staged = store_gcs.list_objects(
        'staging-bkt', prefix='temp/postgres_to_bq/composite_dag'
    )
    assert staged
    cp_bq = _decode_checkpoint(store, BQ_LOAD_KEY)
    assert cp_bq['phase'] == 'deferred'
    cp_bq['phase'] = 'completed'
    store.set(BQ_LOAD_KEY, cp_bq)
    get_job_before = len(client.get_job_calls)
    fresh = _pg_to_bq_op(export_format='csv')
    with pytest.raises(AirflowException, match='transient trigger error'):
        fresh.execute_complete(
            _context(store),
            event={'status': 'error', 'message': 'transient trigger error'},
            **deferred_kwargs,
        )
    assert len(client.get_job_calls) == get_job_before + 1
    assert client.cancel_job_calls == []
    assert store_gcs.delete_attempts == []
    assert (
        store_gcs.list_objects(
            'staging-bkt', prefix='temp/postgres_to_bq/composite_dag'
        )
        == staged
    )
    cp_tr = _decode_checkpoint(store, TRANSFER_KEY)
    assert cp_tr['metadata']['stage'] == 'bq_load_pending'
    assert cp_tr['phase'] != 'failed'
    assert _decode_checkpoint(store, BQ_LOAD_KEY)['phase'] == 'completed'
    _assert_no_credentials(store.data, label='task_state_store_final')


def test_pg_to_bq_probe_unknown_on_api_error_preserves_staging(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    store_gcs = GenGCSStore()
    client = CompositeBQClient(store_gcs)
    hook = GenGCSHook(store_gcs)
    _patch_bq(monkeypatch, client)
    _patch_gcs(monkeypatch, hook)
    _patch_sensor(monkeypatch)
    _install_fake_pg_export(monkeypatch, store_gcs, export_format='csv')
    store = RichStore()
    op = _pg_to_bq_op(export_format='csv')
    _, _trigger_kwargs, deferred_kwargs, _rebuilt = _start_defer(
        op, _context(store), client
    )
    staged = store_gcs.list_objects(
        'staging-bkt', prefix='temp/postgres_to_bq/composite_dag'
    )
    assert staged

    def _raise_unavailable(*args: Any, **kwargs: Any) -> Any:
        _ = (args, kwargs)
        raise GoogleAPICallError('bq unavailable')

    monkeypatch.setattr(client, 'get_job', _raise_unavailable)
    fresh = _pg_to_bq_op(export_format='csv')
    with pytest.raises(GoogleAPICallError, match='bq unavailable'):
        fresh.execute_complete(
            _context(store), event={'status': 'success'}, **deferred_kwargs
        )
    assert client.cancel_job_calls == []
    assert store_gcs.delete_attempts == []
    assert (
        store_gcs.list_objects(
            'staging-bkt', prefix='temp/postgres_to_bq/composite_dag'
        )
        == staged
    )
    cp_tr = _decode_checkpoint(store, TRANSFER_KEY)
    assert cp_tr['metadata']['stage'] == 'bq_load_pending'
    assert cp_tr['phase'] != 'failed'
    assert _decode_checkpoint(store, BQ_LOAD_KEY)['phase'] == 'deferred'
    _assert_no_credentials(store.data, label='task_state_store_final')


@pytest.mark.parametrize('failure_kind', ['defer_timeout', 'trigger_error'])
def test_pg_to_bq_cancel_on_kill_false_active_guard_never_cancels(
    monkeypatch: pytest.MonkeyPatch,
    failure_kind: str,
) -> None:
    store_gcs = GenGCSStore()
    client = CompositeBQClient(store_gcs)
    hook = GenGCSHook(store_gcs)
    _patch_bq(monkeypatch, client)
    _patch_gcs(monkeypatch, hook)
    _patch_sensor(monkeypatch)
    _install_fake_pg_export(monkeypatch, store_gcs, export_format='csv')
    store = RichStore()
    op = _pg_to_bq_op(export_format='csv', cancel_on_kill=False)
    _, trigger_kwargs, deferred_kwargs, _rebuilt = _start_defer(
        op, _context(store), client
    )
    job_id = trigger_kwargs['job_id']
    job = client.jobs[job_id]
    assert job.state in {'PENDING', 'RUNNING'}
    staged = store_gcs.list_objects(
        'staging-bkt', prefix='temp/postgres_to_bq/composite_dag'
    )
    assert staged

    def _cancel_marks_failed(
        target_id: str,
        project: str | None = None,
        location: str | None = None,
    ) -> None:
        client.cancel_job_calls.append((target_id, project, location))
        target = client.jobs.get(target_id)
        if target is None:
            raise NotFound(f'Job {target_id} not found')
        target.cancelled = True
        target.error_result = {'reason': 'stopped', 'message': 'cancelled'}
        target.state = 'DONE'

    monkeypatch.setattr(client, 'cancel_job', _cancel_marks_failed)
    if failure_kind == 'defer_timeout':
        _expire_deadline(store, TRANSFER_KEY, BQ_LOAD_KEY)
        retry = _pg_to_bq_op(export_format='csv', cancel_on_kill=False)
        with pytest.raises(AirflowTaskTimeout):
            retry.execute(_context(store, try_number=2))
    else:
        fresh = _pg_to_bq_op(export_format='csv', cancel_on_kill=False)
        with pytest.raises(AirflowException, match='transient trigger error'):
            fresh.execute_complete(
                _context(store),
                event={'status': 'error', 'message': 'transient trigger error'},
                **deferred_kwargs,
            )
    assert client.cancel_job_calls == []
    assert not job.cancelled
    assert job.error_result is None
    assert store_gcs.delete_attempts == []
    assert (
        store_gcs.list_objects(
            'staging-bkt', prefix='temp/postgres_to_bq/composite_dag'
        )
        == staged
    )
    cp_tr = _decode_checkpoint(store, TRANSFER_KEY)
    assert cp_tr['metadata']['stage'] != 'failed'
    assert cp_tr['metadata']['stage'] in {'bq_load_pending', 'pg_staged'}
    assert cp_tr['phase'] != 'failed'
    _assert_no_credentials(store.data, label='task_state_store_final')


@pytest.mark.parametrize('direction', ['bq_to_pg', 'pg_to_bq'])
@pytest.mark.parametrize('source_kind', ['sql', 'where'])
def test_secret_marker_in_sql_never_leaks_to_trigger_or_checkpoints(  # noqa: PLR0912, PLR0915
    monkeypatch: pytest.MonkeyPatch,
    direction: str,
    source_kind: str,
) -> None:
    secret_marker = 'super-secret-token'  # noqa: S105

    def _check_payloads(
        trigger_kwargs: dict[str, Any],
        deferred_kwargs: dict[str, Any],
        store: RichStore,
        label: str,
    ) -> None:
        _assert_no_credentials(trigger_kwargs, label=f'trigger_kwargs_{label}')
        _assert_no_credentials(deferred_kwargs, label=f'deferred_kwargs_{label}')
        _assert_no_credentials(store.data, label=f'task_state_store_{label}')
        assert secret_marker not in json.dumps(trigger_kwargs)
        assert secret_marker not in json.dumps(deferred_kwargs)
        assert secret_marker not in json.dumps(store.data)

    for fail in (False, True):
        store_gcs = GenGCSStore()
        client = CompositeBQClient(store_gcs)
        hook = GenGCSHook(store_gcs)
        _patch_bq(monkeypatch, client)
        _patch_gcs(monkeypatch, hook)
        _patch_sensor(monkeypatch)
        if direction == 'bq_to_pg':
            _seed_bq_source(client)
            fail_loader = (lambda _loader: RuntimeError('pg boom')) if fail else None
            _capture_pg_loaders(monkeypatch, fail_on=fail_loader)
            opts: dict[str, Any] = {'export_format': 'csv'}
            if source_kind == 'sql':
                opts['source_project_dataset_table'] = None
                opts['sql'] = (
                    'SELECT id, name FROM test-project.analytics.src '  # noqa: S608
                    f"WHERE 'Bearer {secret_marker}' != ''"
                )
            else:
                opts['where'] = f"id > 0 AND 'Bearer {secret_marker}' != ''"
        else:
            _install_fake_pg_export(monkeypatch, store_gcs, export_format='csv')
            opts = {
                'export_format': 'csv',
                'write_disposition': 'WRITE_APPEND',
            }
            if source_kind == 'sql':
                opts['source_project_dataset_table'] = None
                opts['sql'] = (
                    f"SELECT 'Bearer {secret_marker}' AS marker "
                    f"WHERE 'Bearer {secret_marker}' != ''"
                )
            else:
                opts['where'] = f"id > 0 AND 'Bearer {secret_marker}' != ''"
        store = RichStore()
        op = (_bq_to_pg_op if direction == 'bq_to_pg' else _pg_to_bq_op)(**opts)
        _exc, trigger_kwargs, deferred_kwargs, rebuilt = _start_defer(
            op, _context(store), client
        )
        _check_payloads(trigger_kwargs, deferred_kwargs, store, 'after_defer')
        payload = _drain(rebuilt)
        fresh = (_bq_to_pg_op if direction == 'bq_to_pg' else _pg_to_bq_op)(**opts)
        if direction == 'pg_to_bq':
            job = client.jobs[trigger_kwargs['job_id']]
            if fail:
                job.error_result = {'reason': 'backendError', 'message': 'boom'}
                job.state = 'DONE'
        expected = (
            'public.dst' if direction == 'bq_to_pg' else 'test-project.analytics.dst'
        )
        expected_exc: type[BaseException] = (
            RuntimeError if direction == 'bq_to_pg' else AirflowException
        )
        if fail:
            with pytest.raises(expected_exc):
                fresh.execute_complete(
                    _context(store), event=payload, **deferred_kwargs
                )
            assert _decode_checkpoint(store, TRANSFER_KEY)['phase'] == 'failed'
            _check_payloads(trigger_kwargs, deferred_kwargs, store, 'after_failure')
        else:
            result = fresh.execute_complete(
                _context(store), event=payload, **deferred_kwargs
            )
            assert result == expected
            assert _decode_checkpoint(store, TRANSFER_KEY)['phase'] == 'completed'
            _check_payloads(trigger_kwargs, deferred_kwargs, store, 'after_complete')
