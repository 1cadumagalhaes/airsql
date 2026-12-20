"""Behavioral tests for BigQuery deferrable execution and triggerer round-trips (#55)."""

from __future__ import annotations

import asyncio
import importlib
import json
import sys
import time
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from types import ModuleType
from typing import TYPE_CHECKING, Any, cast

if TYPE_CHECKING:
    from collections.abc import Callable

import pandas as pd
import pytest
from airflow.sdk import DAG, Asset
from airflow.sdk.exceptions import (
    AirflowException,
    AirflowTaskTimeout,
    TaskDeferred,
)
from google.api_core.exceptions import Conflict, NotFound
from google.cloud import bigquery as bq

import airsql._recovery as recovery
import airsql.transfers.bigquery_ops as bq_ops
from airsql import modes
from airsql.backends.postgres import PostgresBackend
from airsql.decorators import sql
from airsql.operators import (
    DataFrameLoadOperator,
    DataFrameMergeOperator,
    DataFrameToTableOperator,
    SQLAppendOperator,
    SQLCheckOperator,
    SQLDataFrameOperator,
    SQLDeleteInsertOperator,
    SQLMergeOperator,
    SQLQueryOperator,
    SQLRecordsOperator,
    SQLReplaceOperator,
    SQLScalarOperator,
    SQLToTableOperator,
    SQLTruncateOperator,
)
from airsql.table import Table
from airsql.transfers.bigquery_ops import (
    BigQueryCopyTableOperator,
    BigQueryLoadRecordsOperator,
)
from tests.conftest import FakeBQResult, FakePGConn, FakePostgresHook
from tests.test_job_recovery import FakeTI, RichStore

TRIGGER_CLASSPATH = (
    'airflow.providers.google.cloud.triggers.bigquery.BigQueryInsertJobTrigger'
)


def _trigger_cls() -> type[Any]:
    mod_name, cls_name = TRIGGER_CLASSPATH.rsplit('.', 1)
    return getattr(importlib.import_module(mod_name), cls_name)


@pytest.fixture(scope='module', autouse=True)
def _restore_trigger_sys_modules():
    """Keep test_job_recovery's lazy-import assertion isolated from this module."""
    trigger_mod = 'airflow.providers.google.cloud.triggers.bigquery'
    was_loaded = trigger_mod in sys.modules
    yield
    if not was_loaded:
        sys.modules.pop(trigger_mod, None)


CREDENTIAL_KEY_FRAGMENTS = (
    'password',
    'passwd',
    'secret',
    'token',
    'private_key',
    'keyfile',
    'credential',
    'authorization',
    'api_key',
    'service_account',
    'dsn',
    'conn_uri',
)
CREDENTIAL_VALUE_MARKERS = (
    'BEGIN PRIVATE KEY',
    'BEGIN RSA PRIVATE KEY',
    'Bearer ',
    '://user:pass@',
)


def _assert_no_credentials(payload: object, *, label: str = 'payload') -> None:
    """Assert serialized trigger/state payloads contain no credential keys or secrets."""
    if isinstance(payload, dict):
        for key, value in payload.items():
            lowered = str(key).lower()
            assert not any(frag in lowered for frag in CREDENTIAL_KEY_FRAGMENTS), (
                f'Credential-like key {key!r} leaked in {label}'
            )
            _assert_no_credentials(value, label=f'{label}.{key}')
    elif isinstance(payload, list):
        for idx, item in enumerate(payload):
            _assert_no_credentials(item, label=f'{label}[{idx}]')
    elif isinstance(payload, str):
        for marker in CREDENTIAL_VALUE_MARKERS:
            assert marker not in payload, f'Secret marker {marker!r} leaked in {label}'


def _install_fake_openlineage(monkeypatch: pytest.MonkeyPatch) -> None:
    """Install lightweight fake OpenLineage modules so facets can be verified."""

    class _FakeDataset:
        def __init__(
            self,
            namespace: str,
            name: str,
            facets: dict[str, Any] | None = None,
        ) -> None:
            self.namespace = namespace
            self.name = name
            self.facets = facets or {}

    class _FakeOperatorLineage:
        def __init__(
            self,
            inputs: list[_FakeDataset] | None = None,
            outputs: list[_FakeDataset] | None = None,
        ) -> None:
            self.inputs = inputs or []
            self.outputs = outputs or []

    ev_mod = ModuleType('openlineage.client.event_v2')
    cast('Any', ev_mod).Dataset = _FakeDataset
    ext_mod = ModuleType('airflow.providers.openlineage.extractors.base')
    cast('Any', ext_mod).OperatorLineage = _FakeOperatorLineage
    monkeypatch.setitem(sys.modules, 'openlineage', ModuleType('openlineage'))
    monkeypatch.setitem(
        sys.modules, 'openlineage.client', ModuleType('openlineage.client')
    )
    monkeypatch.setitem(sys.modules, 'openlineage.client.event_v2', ev_mod)
    monkeypatch.setitem(
        sys.modules,
        'airflow.providers.openlineage',
        ModuleType('airflow.providers.openlineage'),
    )
    monkeypatch.setitem(
        sys.modules,
        'airflow.providers.openlineage.extractors',
        ModuleType('airflow.providers.openlineage.extractors'),
    )
    monkeypatch.setitem(
        sys.modules, 'airflow.providers.openlineage.extractors.base', ext_mod
    )


@dataclass
class InMemoryBQJob:
    """Stateful in-memory BigQuery job tracking lifecycle, metrics, and cancellation."""

    job_id: str
    project: str
    location: str
    state: str = 'RUNNING'
    error_result: dict[str, Any] | None = None
    num_dml_affected_rows: int | None = None
    output_rows: int | None = None
    total_bytes_processed: int = 2048
    schema: list[bq.SchemaField] = field(default_factory=list)
    rows: list[tuple[Any, ...]] = field(default_factory=list)
    df: pd.DataFrame = field(default_factory=pd.DataFrame)
    poll_states: list[str] | None = None
    cancelled: bool = False
    result_calls: int = 0
    on_done: Callable[[], None] | None = None
    _done_applied: bool = False

    def _apply_done(self) -> None:
        if not self._done_applied and self.error_result is None and self.on_done:
            self._done_applied = True
            self.on_done()

    def running(self) -> bool:
        return self.state in {'PENDING', 'RUNNING'}

    def next_async_status(self) -> dict[str, str]:
        if self.poll_states:
            nxt = self.poll_states.pop(0)
            if nxt == 'pending':
                self.state = 'PENDING'
                return {'status': 'pending', 'message': 'Job is pending'}
            if nxt == 'running':
                self.state = 'RUNNING'
                return {'status': 'running', 'message': 'Job is running'}
            if nxt == 'error':
                self.state = 'DONE'
                if self.error_result is None:
                    self.error_result = {'reason': 'backendError', 'message': 'boom'}
                return {
                    'status': 'error',
                    'message': str(self.error_result.get('message', 'boom')),
                }
            self.state = 'DONE'
            self._apply_done()
            return {'status': 'success', 'message': 'Job succeeded'}
        if self.error_result is not None:
            self.state = 'DONE'
            return {
                'status': 'error',
                'message': str(self.error_result.get('message', 'Job failed')),
            }
        self.state = 'DONE'
        self._apply_done()
        return {'status': 'success', 'message': 'Job succeeded'}

    def result(
        self,
        timeout: float | None = None,
        *,
        max_results: int | None = None,
    ) -> FakeBQResult:
        _ = (timeout, max_results)
        self.result_calls += 1
        if self.error_result is not None:
            msg = str(self.error_result.get('message', 'BigQuery job failed'))
            raise RuntimeError(msg)
        self.state = 'DONE'
        self._apply_done()
        return FakeBQResult(rows=self.rows, df=self.df)


class InMemoryBQClient:
    """Stateful in-memory BigQuery client supporting jobs, tables, and row simulation."""

    def __init__(
        self,
        project: str = 'test-project',
        default_location: str = 'us-central1',
    ) -> None:
        self.project = project
        self.default_location = default_location
        self.jobs: dict[str, InMemoryBQJob] = {}
        self.tables: dict[str, bq.Table] = {}
        self.table_rows: dict[str, list[dict[str, Any]]] = {}
        self.queries: list[dict[str, Any]] = []
        self.loads: list[dict[str, Any]] = []
        self.json_loads: list[dict[str, Any]] = []
        self.uri_loads: list[dict[str, Any]] = []
        self.copies: list[dict[str, Any]] = []
        self.created_datasets: list[bq.Dataset] = []
        self.created_tables: list[bq.Table] = []
        self.deleted_tables: list[str] = []
        self.get_job_calls: list[tuple[str, str | None, str | None]] = []
        self.cancel_job_calls: list[tuple[str, str | None, str | None]] = []
        self.default_job_state: str = 'RUNNING'
        self.default_poll_states: list[str] | None = ['pending', 'running', 'success']
        self.default_error_result: dict[str, Any] | None = None
        self.default_rows: list[tuple[Any, ...]] = []
        self.default_df: pd.DataFrame = pd.DataFrame({'id': [1, 2], 'name': ['a', 'b']})
        self.default_schema: list[bq.SchemaField] = [
            bq.SchemaField('id', 'INTEGER'),
            bq.SchemaField('name', 'STRING'),
        ]
        self.default_dml_rows: int | None = 2
        self.default_output_rows: int | None = 2
        self.skip_first_table_not_found: bool = False
        self._job_seq = 0
        self._creation_seq = 0

    def seed_table(
        self,
        table_id: str,
        *,
        schema: list[bq.SchemaField] | None = None,
        rows: list[dict[str, Any]] | None = None,
    ) -> bq.Table:
        proj, ds_id, tbl_id = table_id.split('.')
        tbl = bq.Table(
            bq.TableReference(bq.DatasetReference(proj, ds_id), tbl_id),
            schema=schema or self.default_schema,
        )
        self._creation_seq += 1
        tbl._properties['creationTime'] = str(1700000000000 + self._creation_seq)
        seeded = list(rows or [])
        tbl._properties['numRows'] = str(len(seeded))
        self.tables[table_id] = tbl
        self.table_rows[table_id] = seeded
        return tbl

    def _next_job_id(self, explicit: str | None) -> str:
        if explicit is not None:
            if explicit in self.jobs:
                raise Conflict(f'Already Exists: Job {explicit}')
            return explicit
        self._job_seq += 1
        return f'bq_job_{self._job_seq}'

    def _make_job(
        self,
        *,
        job_id: str | None,
        location: str | None,
        project: str | None = None,
        schema: list[bq.SchemaField] | None = None,
        rows: list[tuple[Any, ...]] | None = None,
        df: pd.DataFrame | None = None,
        num_dml_affected_rows: int | None = None,
        output_rows: int | None = None,
        on_done: Callable[[], None] | None = None,
        force_state: str | None = None,
    ) -> InMemoryBQJob:
        resolved_id = self._next_job_id(job_id)
        poll_seq = (
            list(self.default_poll_states)
            if self.default_poll_states is not None and force_state is None
            else None
        )
        job = InMemoryBQJob(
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
        )
        if job.state == 'DONE':
            job._apply_done()
        self.jobs[resolved_id] = job
        return job

    def _write_rows(
        self,
        table_id: str,
        rows: list[dict[str, Any]],
        *,
        write_disposition: str = 'WRITE_APPEND',
    ) -> None:
        if write_disposition == 'WRITE_TRUNCATE':
            self.table_rows[table_id] = list(rows)
        elif write_disposition == 'WRITE_EMPTY':
            existing = self.table_rows.get(table_id, [])
            if existing:
                raise Conflict(f'Table {table_id} is not empty')
            self.table_rows[table_id] = list(rows)
        else:
            self.table_rows.setdefault(table_id, []).extend(rows)
        if table_id not in self.tables:
            self.seed_table(table_id, rows=self.table_rows[table_id])
        else:
            self.tables[table_id]._properties['numRows'] = str(
                len(self.table_rows[table_id])
            )

    def _query_on_done(self, job_config: Any) -> Callable[[], None] | None:
        dest = getattr(job_config, 'destination', None)
        if dest is None:
            return None
        dest_id = str(dest)
        wd = str(getattr(job_config, 'write_disposition', None) or 'WRITE_APPEND')
        synthetic = [{'id': 1, 'name': 'a'}, {'id': 2, 'name': 'b'}]
        return lambda: self._write_rows(dest_id, synthetic, write_disposition=wd)

    def query(
        self,
        sql_text: str,
        job_config: Any = None,
        location: str | None = None,
        project: str | None = None,
        job_id: str | None = None,
    ) -> InMemoryBQJob:
        is_dry = bool(getattr(job_config, 'dry_run', False))
        self.queries.append({
            'sql': sql_text,
            'job_config': job_config,
            'location': location,
            'project': project,
            'job_id': job_id,
            'dry_run': is_dry,
        })
        if is_dry:
            return self._make_job(
                job_id=f'dry_{self._job_seq + 1}',
                location=location,
                project=project,
                force_state='DONE',
            )
        return self._make_job(
            job_id=job_id,
            location=location,
            project=project,
            num_dml_affected_rows=self.default_dml_rows,
            on_done=self._query_on_done(job_config),
        )

    def load_table_from_dataframe(
        self,
        df: pd.DataFrame,
        table_id: str,
        job_config: Any = None,
        location: str | None = None,
        job_id: str | None = None,
    ) -> InMemoryBQJob:
        self.loads.append({
            'df': df.copy(),
            'table_id': table_id,
            'job_config': job_config,
            'location': location,
            'job_id': job_id,
        })
        wd = str(getattr(job_config, 'write_disposition', None) or 'WRITE_APPEND')
        records = df.to_dict(orient='records')
        schema = [bq.SchemaField(str(col), 'STRING') for col in df.columns]
        return self._make_job(
            job_id=job_id,
            location=location,
            schema=schema,
            output_rows=len(df),
            on_done=lambda: self._write_rows(table_id, records, write_disposition=wd),
        )

    def load_table_from_json(
        self,
        json_rows: Any,
        destination: str,
        job_config: Any = None,
        location: str | None = None,
        job_id: str | None = None,
    ) -> InMemoryBQJob:
        rows_list = list(json_rows)
        self.json_loads.append({
            'rows': rows_list,
            'destination': destination,
            'job_config': job_config,
            'location': location,
            'job_id': job_id,
        })
        wd = str(getattr(job_config, 'write_disposition', None) or 'WRITE_TRUNCATE')
        return self._make_job(
            job_id=job_id,
            location=location,
            output_rows=len(rows_list),
            on_done=lambda: self._write_rows(
                destination, rows_list, write_disposition=wd
            ),
        )

    def load_table_from_uri(
        self,
        source_uris: Any,
        destination: str,
        job_config: Any = None,
        location: str | None = None,
        job_id: str | None = None,
    ) -> InMemoryBQJob:
        uris = [source_uris] if isinstance(source_uris, str) else list(source_uris)
        self.uri_loads.append({
            'uris': uris,
            'destination': destination,
            'job_config': job_config,
            'location': location,
            'job_id': job_id,
        })
        wd = str(getattr(job_config, 'write_disposition', None) or 'WRITE_TRUNCATE')
        out_rows = (
            self.default_output_rows if self.default_output_rows is not None else 2
        )
        synthetic = [{'id': i + 1} for i in range(out_rows)]
        return self._make_job(
            job_id=job_id,
            location=location,
            output_rows=out_rows,
            on_done=lambda: self._write_rows(
                destination, synthetic, write_disposition=wd
            ),
        )

    def copy_table(
        self,
        sources: Any,
        destination: str,
        job_config: Any = None,
        location: str | None = None,
        job_id: str | None = None,
    ) -> InMemoryBQJob:
        src_list = [sources] if isinstance(sources, str) else list(sources)
        self.copies.append({
            'sources': src_list,
            'destination': destination,
            'job_config': job_config,
            'location': location,
            'job_id': job_id,
        })
        wd = str(getattr(job_config, 'write_disposition', None) or 'WRITE_TRUNCATE')
        copied: list[dict[str, Any]] = []
        for src in src_list:
            copied.extend(self.table_rows.get(src, [{'id': 1}]))
        return self._make_job(
            job_id=job_id,
            location=location,
            output_rows=len(copied),
            on_done=lambda: self._write_rows(destination, copied, write_disposition=wd),
        )

    def get_job(
        self,
        job_id: str,
        project: str | None = None,
        location: str | None = None,
    ) -> InMemoryBQJob:
        self.get_job_calls.append((job_id, project, location))
        job = self.jobs.get(job_id)
        if job is None:
            raise NotFound(f'Job {job_id} not found')
        return job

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
        job.state = 'DONE'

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
        self.table_rows.setdefault(key, [])
        return tbl

    def delete_table(self, table_id: str, not_found_ok: bool = True) -> None:
        self.deleted_tables.append(table_id)
        if table_id not in self.tables and not not_found_ok:
            raise NotFound(f'Table {table_id} not found')
        self.tables.pop(table_id, None)
        self.table_rows.pop(table_id, None)


class InMemoryAsyncBQHook:
    """Async BigQueryHook stand-in backing BigQueryInsertJobTrigger._get_async_hook."""

    def __init__(self, client: InMemoryBQClient) -> None:
        self.client = client
        self.status_calls: list[tuple[str | None, str | None, str | None]] = []
        self.cancel_calls: list[tuple[str | None, str | None, str | None]] = []

    async def get_job_status(
        self,
        job_id: str | None,
        project_id: str | None = None,
        location: str | None = None,
    ) -> dict[str, str]:
        self.status_calls.append((job_id, project_id, location))
        if job_id is None or job_id not in self.client.jobs:
            return {'status': 'error', 'message': f'Job {job_id} not found'}
        return self.client.jobs[job_id].next_async_status()

    async def cancel_job(
        self,
        job_id: str | None,
        project_id: str | None = None,
        location: str | None = None,
    ) -> None:
        self.cancel_calls.append((job_id, project_id, location))
        if job_id is not None:
            self.client.cancel_job(job_id, project=project_id, location=location)


class InMemoryBQHook:
    """Sync BigQueryHook stand-in returning the shared InMemoryBQClient."""

    def __init__(
        self,
        client: InMemoryBQClient,
        *,
        gcp_conn_id: str = 'bigquery_conn',
        project_id: str = 'test-project',
        location: str = 'us-central1',
        use_legacy_sql: bool = False,
    ) -> None:
        self.gcp_conn_id = gcp_conn_id
        self.project_id = project_id
        self.location = location
        self.use_legacy_sql = use_legacy_sql
        self.client = client

    def get_client(
        self,
        project_id: str | None = None,
        location: str | None = None,
    ) -> InMemoryBQClient:
        _ = (project_id, location)
        return self.client


@dataclass
class TriggererRunResult:
    """Captured details from a single defer -> trigger -> execute_complete cycle."""

    result: Any
    classpath: str
    trigger_kwargs: dict[str, Any]
    deferred_kwargs: dict[str, Any]
    event_payload: dict[str, Any]
    timeout: timedelta | int | float | None
    emitted_outlets: list[Asset]
    job_id: str
    fresh_lineage: Any


def _patch_bq(
    monkeypatch: pytest.MonkeyPatch,
    client: InMemoryBQClient,
    *,
    location: str = 'us-central1',
) -> InMemoryAsyncBQHook:
    from airflow.providers.google.cloud.hooks import (  # noqa: PLC0415
        bigquery as bq_hook_mod,
    )

    def _hook_factory(**kw: Any) -> InMemoryBQHook:
        return InMemoryBQHook(
            client,
            gcp_conn_id=str(kw.get('gcp_conn_id', 'bigquery_conn')),
            project_id=client.project,
            location=str(kw.get('location') or location),
            use_legacy_sql=bool(kw.get('use_legacy_sql', False)),
        )

    async_hook = InMemoryAsyncBQHook(client)
    monkeypatch.setattr(bq_hook_mod, 'BigQueryHook', _hook_factory)
    monkeypatch.setattr(bq_ops, 'BigQueryHook', _hook_factory)
    monkeypatch.setattr(
        _trigger_cls(),
        '_get_async_hook',
        lambda self: async_hook,
    )
    monkeypatch.setattr(recovery, '_read_airflow_version', lambda: '3.4.1')
    return async_hook


def _make_context(
    store: RichStore | None = None,
    *,
    ti: FakeTI | None = None,
    **extra: Any,
) -> Any:
    ctx: dict[str, Any] = {
        'task_state_store': store if store is not None else RichStore(),
        'ti': ti or FakeTI(dag_id='def_dag', run_id='run__1', task_id='bq_task'),
        'ds': '2026-01-15',
        'ts_nodash': '20260115T000000',
        'params': {},
    }
    ctx.update(extra)
    return ctx


async def _drain_trigger(trigger: Any) -> list[Any]:
    return [ev async for ev in trigger.run()]


def _reinstantiate_trigger(trigger: Any) -> tuple[str, dict[str, Any], Any]:
    classpath, raw_kwargs = trigger.serialize()
    assert classpath == TRIGGER_CLASSPATH
    roundtripped = json.loads(json.dumps(raw_kwargs))
    _assert_no_credentials(roundtripped, label='trigger_kwargs')
    mod_name, cls_name = classpath.rsplit('.', 1)
    trigger_cls = getattr(importlib.import_module(mod_name), cls_name)
    rebuilt = trigger_cls(**roundtripped)
    assert isinstance(rebuilt, _trigger_cls())
    return classpath, roundtripped, rebuilt


def _run_defer_phase(
    op: Any,
    ctx: Any,
    client: InMemoryBQClient,
    emitted_outlets: list[Asset],
) -> tuple[TaskDeferred, str, dict[str, Any], dict[str, Any], dict[str, Any]]:
    with pytest.raises(TaskDeferred) as exc_info:
        op.execute(ctx)
    assert emitted_outlets == []
    exc = exc_info.value
    classpath, trigger_kwargs, rebuilt = _reinstantiate_trigger(exc.trigger)
    deferred_kwargs = dict(exc.kwargs or {})
    _assert_no_credentials(deferred_kwargs, label='deferred_kwargs')
    job_id = str(trigger_kwargs['job_id'])
    assert client.jobs[job_id].result_calls == 0
    events = asyncio.run(_drain_trigger(rebuilt))
    assert len(events) == 1
    return exc, classpath, trigger_kwargs, deferred_kwargs, events[0].payload


def _run_triggerer_roundtrip(
    op: Any,
    fresh_op_factory: Callable[[], Any],
    *,
    client: InMemoryBQClient,
    store: RichStore | None = None,
    ti: FakeTI | None = None,
    expect_outlet: bool = True,
) -> TriggererRunResult:
    shared_store = store if store is not None else RichStore()
    shared_ti = ti or FakeTI(dag_id='def_dag', run_id='run__1', task_id=op.task_id)
    emitted_outlets: list[Asset] = []

    ctx1 = _make_context(shared_store, ti=shared_ti)
    exc, classpath, trigger_kwargs, deferred_kwargs, payload = _run_defer_phase(
        op, ctx1, client, emitted_outlets
    )

    fresh_op = fresh_op_factory()
    assert fresh_op is not op
    fresh_ctx = _make_context(shared_store, ti=shared_ti)
    result = fresh_op.execute_complete(fresh_ctx, event=payload, **deferred_kwargs)
    if fresh_op.outlets:
        emitted_outlets.extend(fresh_op.outlets)
    if expect_outlet:
        assert len(emitted_outlets) == 1
    else:
        assert len(emitted_outlets) == 0
    facets_fn = getattr(fresh_op, 'get_openlineage_facets_on_complete', None)
    fresh_lineage = facets_fn(shared_ti) if callable(facets_fn) else None
    return TriggererRunResult(
        result=result,
        classpath=classpath,
        trigger_kwargs=trigger_kwargs,
        deferred_kwargs=deferred_kwargs,
        event_payload=payload,
        timeout=exc.timeout,
        emitted_outlets=emitted_outlets,
        job_id=str(trigger_kwargs['job_id']),
        fresh_lineage=fresh_lineage,
    )


def _op_from_xcom_arg(arg: object) -> Any:
    return getattr(arg, 'operator', arg)


def _bq_table(
    name: str = 'dst',
    *,
    conn_id: str = 'bigquery_conn',
    project: str = 'test-project',
    dataset: str = 'analytics',
    location: str | None = None,
    temporary: bool = False,
) -> Table:
    return Table(
        conn_id=conn_id,
        table_name=f'{dataset}.{name}',
        project=project,
        location=location,
        db_type='bigquery',
        temporary=temporary,
    )


# --- 1. Slot release, metadata round-trip, locations, and deadlines --------


@pytest.mark.parametrize('loc', ['southamerica-east1', 'EU'])
def test_slot_release_and_full_triggerer_roundtrip_carries_location_and_deadline(
    monkeypatch: pytest.MonkeyPatch,
    conn_registry: dict[str, str],
    loc: str,
) -> None:
    _install_fake_openlineage(monkeypatch)
    client = InMemoryBQClient(project='proj-latam', default_location=loc)
    async_hook = _patch_bq(monkeypatch, client, location=loc)
    dst = _bq_table('orders', project='proj-latam', location=loc)
    store = RichStore()

    def _make_op() -> SQLAppendOperator:
        return SQLAppendOperator(
            task_id='append_orders',
            sql='SELECT 1 AS id, "a" AS name',
            output_table=dst,
            source_conn='bigquery_conn',
            deferrable=True,
            poll_interval=0.0,
            execution_timeout=timedelta(minutes=5),
            job_timeout_ms=120_000,
        )

    res = _run_triggerer_roundtrip(_make_op(), _make_op, client=client, store=store)
    assert res.result == str(dst)
    assert res.classpath == TRIGGER_CLASSPATH
    assert res.trigger_kwargs['project_id'] == 'proj-latam'
    assert res.trigger_kwargs['location'] == loc
    assert res.trigger_kwargs['job_id'] == res.job_id
    assert res.timeout is not None
    assert timedelta(0) < cast('timedelta', res.timeout) <= timedelta(seconds=120)
    assert res.event_payload['status'] == 'success'
    assert len(async_hook.status_calls) == 3
    assert len(res.emitted_outlets) == 1
    assert res.fresh_lineage is not None
    assert len(res.fresh_lineage.outputs) == 1
    assert res.fresh_lineage.outputs[0].name == 'proj-latam.analytics.orders'


# --- 2. All supported operator paths in deferrable mode --------------------


class TestDeferrableOperators:
    """End-to-end triggerer round-trips for every deferrable BigQuery operator."""

    @pytest.mark.parametrize(
        ('factory_name', 'kwargs'),
        [
            ('query', {}),
            ('append', {}),
            ('replace', {}),
            ('truncate', {}),
            ('merge', {'conflict_columns': ['id']}),
            ('merge_pre_truncate', {'conflict_columns': ['id'], 'pre_truncate': True}),
            ('delete_insert', {'delete_where': 'id > 0'}),
        ],
    )
    def test_sql_write_operators_roundtrip(
        self,
        monkeypatch: pytest.MonkeyPatch,
        conn_registry: dict[str, str],
        factory_name: str,
        kwargs: dict[str, Any],
    ) -> None:
        _install_fake_openlineage(monkeypatch)
        client = InMemoryBQClient()
        _patch_bq(monkeypatch, client)
        dst = _bq_table(f'tbl_{factory_name}')
        client.seed_table(dst.bigquery_table_id())

        op_cls_map: dict[str, type[Any]] = {
            'query': SQLQueryOperator,
            'append': SQLAppendOperator,
            'replace': SQLReplaceOperator,
            'truncate': SQLTruncateOperator,
            'merge': SQLMergeOperator,
            'merge_pre_truncate': SQLMergeOperator,
            'delete_insert': SQLDeleteInsertOperator,
        }
        op_cls = op_cls_map[factory_name]

        def _make() -> Any:
            return op_cls(
                task_id=f't_{factory_name}',
                sql='SELECT 1 AS id, "a" AS name',
                output_table=dst,
                source_conn='bigquery_conn',
                deferrable=True,
                poll_interval=0.0,
                **kwargs,
            )

        res = _run_triggerer_roundtrip(_make(), _make, client=client)
        assert res.result == str(dst)
        assert res.fresh_lineage is not None
        assert len(res.fresh_lineage.outputs) == 1
        if factory_name == 'merge_pre_truncate':
            dml_sql = next(q['sql'] for q in client.queries if not q['dry_run'])
            assert 'DELETE FROM' in dml_sql
            assert 'MERGE' in dml_sql

    @pytest.mark.parametrize('with_output_table', [False, True])
    def test_sql_to_table_execute_ddl_roundtrip(
        self,
        monkeypatch: pytest.MonkeyPatch,
        conn_registry: dict[str, str],
        with_output_table: bool,
    ) -> None:
        _install_fake_openlineage(monkeypatch)
        client = InMemoryBQClient()
        _patch_bq(monkeypatch, client)
        out = _bq_table('ddl_dst') if with_output_table else None

        def _make() -> SQLToTableOperator:
            return SQLToTableOperator(
                task_id='ddl_task',
                sql='CREATE TABLE test-project.analytics.ddl_dst (id INT64)',
                output_table=out,
                source_conn='bigquery_conn',
                mode=modes.ExecuteDDL(),
                deferrable=True,
                poll_interval=0.0,
            )

        res = _run_triggerer_roundtrip(
            _make(),
            _make,
            client=client,
            expect_outlet=with_output_table,
        )
        assert res.result == (str(out) if out is not None else 'ddl')

    def test_sql_dataframe_operator_roundtrip(
        self,
        monkeypatch: pytest.MonkeyPatch,
        conn_registry: dict[str, str],
    ) -> None:
        client = InMemoryBQClient()
        client.default_df = pd.DataFrame({'id': [10, 20], 'name': ['x', 'y']})
        _patch_bq(monkeypatch, client)

        def _make() -> SQLDataFrameOperator:
            return SQLDataFrameOperator(
                task_id='read_df',
                sql='SELECT id, name FROM src',
                source_conn='bigquery_conn',
                deferrable=True,
                poll_interval=0.0,
            )

        res = _run_triggerer_roundtrip(
            _make(), _make, client=client, expect_outlet=False
        )
        assert isinstance(res.result, pd.DataFrame)
        assert res.result['id'].tolist() == [10, 20]

    @pytest.mark.parametrize('as_dict', [True, False])
    def test_sql_records_operator_roundtrip(
        self,
        monkeypatch: pytest.MonkeyPatch,
        conn_registry: dict[str, str],
        as_dict: bool,
    ) -> None:
        client = InMemoryBQClient()
        client.default_rows = [(1, 'alice'), (2, 'bob')]
        client.default_schema = [
            bq.SchemaField('id', 'INTEGER'),
            bq.SchemaField('name', 'STRING'),
        ]
        _patch_bq(monkeypatch, client)

        def _make() -> SQLRecordsOperator:
            return SQLRecordsOperator(
                task_id='read_recs',
                sql='SELECT id, name FROM src',
                source_conn='bigquery_conn',
                as_dict=as_dict,
                deferrable=True,
                poll_interval=0.0,
            )

        res = _run_triggerer_roundtrip(
            _make(), _make, client=client, expect_outlet=False
        )
        if as_dict:
            assert res.result == [
                {'id': 1, 'name': 'alice'},
                {'id': 2, 'name': 'bob'},
            ]
        else:
            assert res.result == [(1, 'alice'), (2, 'bob')]

    def test_sql_scalar_operator_roundtrip(
        self,
        monkeypatch: pytest.MonkeyPatch,
        conn_registry: dict[str, str],
    ) -> None:
        client = InMemoryBQClient()
        client.default_rows = [(42,)]
        _patch_bq(monkeypatch, client)

        def _make() -> SQLScalarOperator:
            return SQLScalarOperator(
                task_id='read_scalar',
                sql='SELECT COUNT(*) FROM src',
                source_conn='bigquery_conn',
                deferrable=True,
                poll_interval=0.0,
            )

        res = _run_triggerer_roundtrip(
            _make(), _make, client=client, expect_outlet=False
        )
        assert res.result == 42

    @pytest.mark.parametrize(
        ('rows', 'should_pass'),
        [
            ([(1, True)], True),
            ([(0,)], False),
            ([], False),
        ],
    )
    def test_sql_check_operator_roundtrip(
        self,
        monkeypatch: pytest.MonkeyPatch,
        conn_registry: dict[str, str],
        rows: list[tuple[Any, ...]],
        should_pass: bool,
    ) -> None:
        client = InMemoryBQClient()
        client.default_rows = rows
        _patch_bq(monkeypatch, client)

        def _make() -> SQLCheckOperator:
            return SQLCheckOperator(
                task_id='dq_check',
                sql='SELECT COUNT(*) FROM src',
                conn_id='bigquery_conn',
                deferrable=True,
                poll_interval=0.0,
            )

        if should_pass:
            res = _run_triggerer_roundtrip(
                _make(), _make, client=client, expect_outlet=False
            )
            assert res.result is None
        else:
            store = RichStore()
            ti = FakeTI(dag_id='def_dag', run_id='run__1', task_id='dq_check')
            emitted: list[Asset] = []
            ctx1 = _make_context(store, ti=ti)
            _, _, _, def_kwargs, payload = _run_defer_phase(
                _make(), ctx1, client, emitted
            )
            with pytest.raises(AirflowException):
                _make().execute_complete(
                    _make_context(store, ti=ti), event=payload, **def_kwargs
                )
            assert emitted == []

    def test_dataframe_load_operator_temp_table_preserved_then_dropped(
        self,
        monkeypatch: pytest.MonkeyPatch,
        conn_registry: dict[str, str],
    ) -> None:
        client = InMemoryBQClient()
        _patch_bq(monkeypatch, client)
        df = pd.DataFrame({'id': [1, 2], 'name': ['a', 'b']})
        temp_dst = _bq_table('temp_target', temporary=True)
        store = RichStore()
        ti = FakeTI(dag_id='def_dag', run_id='run__1', task_id='load_temp')

        def _make() -> DataFrameLoadOperator:
            return DataFrameLoadOperator(
                task_id='load_temp',
                dataframe=df,
                output_table=temp_dst,
                deferrable=True,
                poll_interval=0.0,
            )

        emitted: list[Asset] = []
        _, _, _, def_kwargs, payload = _run_defer_phase(
            _make(), _make_context(store, ti=ti), client, emitted
        )
        # Temp table must NOT be dropped when execute() yields TaskDeferred.
        exec_tid = str(def_kwargs['deferred_state']['exec_table_name'])
        assert client.deleted_tables == []
        assert def_kwargs['deferred_state']['is_temp'] is True

        # Triggerer completes and fresh worker drops temp table in finally.
        result = _make().execute_complete(
            _make_context(store, ti=ti), event=payload, **def_kwargs
        )
        assert result == str(temp_dst)
        assert any(exec_tid in deleted for deleted in client.deleted_tables)

    def test_dataframe_merge_operator_two_phase_roundtrip_deletes_stage_table(
        self,
        monkeypatch: pytest.MonkeyPatch,
        conn_registry: dict[str, str],
    ) -> None:
        _install_fake_openlineage(monkeypatch)
        client = InMemoryBQClient()
        _patch_bq(monkeypatch, client)
        dst = _bq_table('merge_dst')
        client.seed_table(dst.bigquery_table_id())
        df = pd.DataFrame({'id': [1, 2], 'name': ['a', 'b']})
        store = RichStore()
        ti = FakeTI(dag_id='def_dag', run_id='run__1', task_id='merge_df')
        emitted: list[Asset] = []

        def _make() -> DataFrameMergeOperator:
            return DataFrameMergeOperator(
                task_id='merge_df',
                dataframe=df,
                output_table=dst,
                conflict_columns=['id'],
                outlets=[dst.as_asset()],
                deferrable=True,
                poll_interval=0.0,
            )

        # Phase 1: stage_load defers.
        _, _, kw1, def_kw1, payload1 = _run_defer_phase(
            _make(), _make_context(store, ti=ti), client, emitted
        )
        assert def_kw1['deferred_state']['df_phase'] == 'stage_load'
        stage_tid = str(def_kw1['deferred_state']['stage_table_id'])
        assert stage_tid not in client.deleted_tables

        # Resume Phase 1 on fresh worker -> submits stage_dml and defers again!
        with pytest.raises(TaskDeferred) as exc2_info:
            _make().execute_complete(
                _make_context(store, ti=ti), event=payload1, **def_kw1
            )
        assert emitted == []
        assert stage_tid not in client.deleted_tables
        _, kw2, rebuilt2 = _reinstantiate_trigger(exc2_info.value.trigger)
        def_kw2 = dict(exc2_info.value.kwargs or {})
        _assert_no_credentials(def_kw2, label='stage_dml_deferred_kwargs')
        assert def_kw2['deferred_state']['df_phase'] == 'stage_dml'
        assert kw2['job_id'] != kw1['job_id']
        assert client.jobs[str(kw2['job_id'])].result_calls == 0

        events2 = asyncio.run(_drain_trigger(rebuilt2))
        assert len(events2) == 1

        # Resume Phase 2 on a third fresh worker -> completes and drops stage table.
        fresh_op = _make()
        result = fresh_op.execute_complete(
            _make_context(store, ti=ti), event=events2[0].payload, **def_kw2
        )
        emitted.extend(fresh_op.outlets)
        assert result == str(dst)
        assert len(emitted) == 1
        assert stage_tid in client.deleted_tables

    def test_bigquery_copy_table_operator_roundtrip(
        self,
        monkeypatch: pytest.MonkeyPatch,
        conn_registry: dict[str, str],
    ) -> None:
        _install_fake_openlineage(monkeypatch)
        client = InMemoryBQClient()
        _patch_bq(monkeypatch, client)
        src = _bq_table('src_copy')
        dst = _bq_table('dst_copy')
        client.seed_table(src.bigquery_table_id(), rows=[{'id': 1}, {'id': 2}])

        def _make() -> BigQueryCopyTableOperator:
            return BigQueryCopyTableOperator(
                task_id='copy_bq',
                source_tables=src,
                destination_table=dst,
                gcp_conn_id='bigquery_conn',
                deferrable=True,
                poll_interval=0.0,
            )

        res = _run_triggerer_roundtrip(_make(), _make, client=client)
        assert res.result == dst.bigquery_table_id()
        assert len(client.copies) == 1
        assert len(client.table_rows[dst.bigquery_table_id()]) == 2
        assert res.fresh_lineage is not None
        assert len(res.fresh_lineage.outputs) == 1

    @pytest.mark.parametrize(
        'load_kwargs',
        [
            {'records': [{'id': 1, 'name': 'a'}, {'id': 2, 'name': 'b'}]},
            {'source_uris': ['gs://bucket/data/*.jsonl']},
        ],
    )
    def test_bigquery_load_records_operator_roundtrip(
        self,
        monkeypatch: pytest.MonkeyPatch,
        conn_registry: dict[str, str],
        load_kwargs: dict[str, Any],
    ) -> None:
        _install_fake_openlineage(monkeypatch)
        client = InMemoryBQClient()
        _patch_bq(monkeypatch, client)
        dst = _bq_table('loaded_tbl')

        def _make() -> BigQueryLoadRecordsOperator:
            return BigQueryLoadRecordsOperator(
                task_id='load_bq',
                destination_table=dst,
                gcp_conn_id='bigquery_conn',
                deferrable=True,
                poll_interval=0.0,
                **load_kwargs,
            )

        res = _run_triggerer_roundtrip(_make(), _make, client=client)
        assert res.result == dst.bigquery_table_id()
        assert len(client.table_rows[dst.bigquery_table_id()]) == 2
        assert res.fresh_lineage is not None
        assert len(res.fresh_lineage.outputs) == 1


# --- 3. TaskFlow @sql.* decorators with deferrable=True --------------------


def _build_write_decorator_ops(dst: Table) -> dict[str, tuple[Any, bool]]:
    @sql.query(
        output_table=dst,
        source_conn='bigquery_conn',
        deferrable=True,
        durable=True,
        poll_interval=0.0,
        cancel_on_kill=False,
    )
    def t_query() -> str:
        return 'SELECT 1 AS id, "a" AS name'

    @sql.append(
        output_table=dst,
        source_conn='bigquery_conn',
        deferrable=True,
        durable=True,
        poll_interval=0.0,
        cancel_on_kill=False,
    )
    def t_append() -> str:
        return 'SELECT 1 AS id, "a" AS name'

    @sql.merge(
        output_table=dst,
        conflict_columns=['id'],
        source_conn='bigquery_conn',
        deferrable=True,
        durable=True,
        poll_interval=0.0,
        cancel_on_kill=False,
    )
    def t_merge() -> str:
        return 'SELECT 1 AS id, "a" AS name'

    @sql.replace(
        output_table=dst,
        source_conn='bigquery_conn',
        deferrable=True,
        durable=True,
        poll_interval=0.0,
        cancel_on_kill=False,
    )
    def t_replace() -> str:
        return 'SELECT 1 AS id, "a" AS name'

    @sql.ddl(
        source_conn='bigquery_conn',
        deferrable=True,
        durable=True,
        poll_interval=0.0,
        cancel_on_kill=False,
    )
    def t_ddl() -> str:
        return 'CREATE TABLE test-project.analytics.x (id INT64)'

    return {
        'query': (_op_from_xcom_arg(t_query()), True),
        'append': (_op_from_xcom_arg(t_append()), True),
        'merge': (_op_from_xcom_arg(t_merge()), True),
        'replace': (_op_from_xcom_arg(t_replace()), True),
        'ddl': (_op_from_xcom_arg(t_ddl()), False),
    }


def _build_read_and_df_decorator_ops(
    dst: Table, sample_df: pd.DataFrame
) -> dict[str, tuple[Any, bool]]:
    @sql.dataframe(
        source_conn='bigquery_conn',
        deferrable=True,
        durable=True,
        poll_interval=0.0,
        cancel_on_kill=False,
    )
    def t_dataframe() -> str:
        return 'SELECT 1 AS id, "a" AS name'

    @sql.records(
        source_conn='bigquery_conn',
        deferrable=True,
        durable=True,
        poll_interval=0.0,
        cancel_on_kill=False,
    )
    def t_records() -> str:
        return 'SELECT 1 AS id, "a" AS name'

    @sql.scalar(
        source_conn='bigquery_conn',
        deferrable=True,
        durable=True,
        poll_interval=0.0,
        cancel_on_kill=False,
    )
    def t_scalar() -> str:
        return 'SELECT 7'

    @sql.check(
        conn_id='bigquery_conn',
        deferrable=True,
        durable=True,
        poll_interval=0.0,
        cancel_on_kill=False,
    )
    def t_check() -> str:
        return 'SELECT 1'

    @sql.load_dataframe(
        output_table=dst,
        deferrable=True,
        durable=True,
        poll_interval=0.0,
        cancel_on_kill=False,
    )
    def t_load_df() -> pd.DataFrame:
        return sample_df

    @sql.merge_dataframe(
        output_table=dst,
        conflict_columns=['id'],
        deferrable=True,
        durable=True,
        poll_interval=0.0,
        cancel_on_kill=False,
    )
    def t_merge_df() -> pd.DataFrame:
        return sample_df

    return {
        'dataframe': (_op_from_xcom_arg(t_dataframe()), False),
        'records': (_op_from_xcom_arg(t_records()), False),
        'scalar': (_op_from_xcom_arg(t_scalar()), False),
        'check': (_op_from_xcom_arg(t_check()), False),
        'load_dataframe': (_op_from_xcom_arg(t_load_df()), True),
        'merge_dataframe': (_op_from_xcom_arg(t_merge_df()), True),
    }


def _build_decorator_ops(
    dst: Table, sample_df: pd.DataFrame
) -> dict[str, tuple[Any, bool]]:
    with DAG('dec_dag', schedule=None):
        return {
            **_build_write_decorator_ops(dst),
            **_build_read_and_df_decorator_ops(dst, sample_df),
        }


def _assert_no_leaked_exec_opts(op: Any, name: str) -> None:
    for container_name in ('template_vars', 'dynamic_params'):
        container = getattr(op, container_name, None) or {}
        for leaked in ('deferrable', 'durable', 'poll_interval', 'cancel_on_kill'):
            assert leaked not in container, f'{name} leaked {leaked}'
    assert op.deferrable is True
    assert op.cancel_on_kill is False


def _run_merge_df_decorator_roundtrip(
    op: Any,
    dst: Table,
    sample_df: pd.DataFrame,
    client: InMemoryBQClient,
) -> None:
    store = RichStore()
    ti = FakeTI(dag_id='dec_dag', run_id='run__1', task_id=op.task_id)
    emitted: list[Asset] = []
    _, _, _, def1, ev1 = _run_defer_phase(
        op, _make_context(store, ti=ti), client, emitted
    )
    stage_tid = str(def1['deferred_state']['stage_table_id'])
    fresh1 = _build_decorator_ops(dst, sample_df)['merge_dataframe'][0]
    with pytest.raises(TaskDeferred) as exc2:
        fresh1.execute_complete(_make_context(store, ti=ti), event=ev1, **def1)
    _, _, rebuilt2 = _reinstantiate_trigger(exc2.value.trigger)
    ev2 = asyncio.run(_drain_trigger(rebuilt2))[0].payload
    fresh2 = _build_decorator_ops(dst, sample_df)['merge_dataframe'][0]
    fresh2.execute_complete(
        _make_context(store, ti=ti), event=ev2, **dict(exc2.value.kwargs or {})
    )
    assert stage_tid in client.deleted_tables
    assert len(fresh2.outlets) == 1


def test_taskflow_decorators_do_not_leak_exec_opts_and_roundtrip(
    monkeypatch: pytest.MonkeyPatch,
    conn_registry: dict[str, str],
) -> None:
    _install_fake_openlineage(monkeypatch)
    dst = _bq_table('dec_dst')
    sample_df = pd.DataFrame({'id': [1], 'name': ['a']})
    ops_map = _build_decorator_ops(dst, sample_df)
    for name, (op, expect_outlet) in ops_map.items():
        _assert_no_leaked_exec_opts(op, name)
        client = InMemoryBQClient()
        client.default_rows = [(7,)]
        client.default_schema = [bq.SchemaField('id', 'INTEGER')]
        client.seed_table(dst.bigquery_table_id())
        _patch_bq(monkeypatch, client)
        if name == 'merge_dataframe':
            _run_merge_df_decorator_roundtrip(op, dst, sample_df, client)
        else:
            _run_triggerer_roundtrip(
                op,
                lambda n=name: _build_decorator_ops(dst, sample_df)[n][0],
                client=client,
                expect_outlet=expect_outlet,
            )


# --- 4. Errors and cleanup -------------------------------------------------


class TestDeferrableErrors:
    """Verify error events, job errors, and missing events clean up and emit 0 outlets."""

    def test_trigger_error_event_cleans_temp_table_and_emits_no_outlets(
        self,
        monkeypatch: pytest.MonkeyPatch,
        conn_registry: dict[str, str],
    ) -> None:
        client = InMemoryBQClient()
        client.default_poll_states = ['pending', 'error']
        _patch_bq(monkeypatch, client)
        temp_dst = _bq_table('err_temp', temporary=True)
        store = RichStore()
        ti = FakeTI(dag_id='def_dag', run_id='run__1', task_id='err_sql')
        emitted: list[Asset] = []

        def _make() -> SQLAppendOperator:
            return SQLAppendOperator(
                task_id='err_sql',
                sql='SELECT 1 AS id',
                output_table=temp_dst,
                source_conn='bigquery_conn',
                deferrable=True,
                poll_interval=0.0,
            )

        _, _, _, def_kwargs, payload = _run_defer_phase(
            _make(), _make_context(store, ti=ti), client, emitted
        )
        assert payload['status'] == 'error'
        exec_tid = str(def_kwargs['deferred_state']['exec_table_name'])
        with pytest.raises(AirflowException, match='boom'):
            _make().execute_complete(
                _make_context(store, ti=ti), event=payload, **def_kwargs
            )
        assert emitted == []
        assert any(exec_tid in d for d in client.deleted_tables)

    def test_trigger_error_on_dataframe_merge_deletes_stage_table(
        self,
        monkeypatch: pytest.MonkeyPatch,
        conn_registry: dict[str, str],
    ) -> None:
        client = InMemoryBQClient()
        client.default_poll_states = ['pending', 'error']
        _patch_bq(monkeypatch, client)
        dst = _bq_table('err_merge_dst')
        client.seed_table(dst.bigquery_table_id())
        df = pd.DataFrame({'id': [1], 'name': ['a']})
        store = RichStore()
        ti = FakeTI(dag_id='def_dag', run_id='run__1', task_id='err_merge')
        emitted: list[Asset] = []

        def _make() -> DataFrameMergeOperator:
            return DataFrameMergeOperator(
                task_id='err_merge',
                dataframe=df,
                output_table=dst,
                conflict_columns=['id'],
                deferrable=True,
                poll_interval=0.0,
            )

        _, _, _, def_kwargs, payload = _run_defer_phase(
            _make(), _make_context(store, ti=ti), client, emitted
        )
        stage_tid = str(def_kwargs['deferred_state']['stage_table_id'])
        with pytest.raises(AirflowException):
            _make().execute_complete(
                _make_context(store, ti=ti), event=payload, **def_kwargs
            )
        assert emitted == []
        assert stage_tid in client.deleted_tables

    def test_job_error_result_on_resume_cleans_claimed_empty_shell(
        self,
        monkeypatch: pytest.MonkeyPatch,
        conn_registry: dict[str, str],
    ) -> None:
        client = InMemoryBQClient()
        _patch_bq(monkeypatch, client)
        dst = _bq_table('claimed_shell')
        store = RichStore()
        ti = FakeTI(dag_id='def_dag', run_id='run__1', task_id='fail_if_exists')
        emitted: list[Asset] = []

        def _make() -> SQLToTableOperator:
            return SQLToTableOperator(
                task_id='fail_if_exists',
                sql='SELECT 1 AS id',
                output_table=dst,
                source_conn='bigquery_conn',
                mode=modes.FailIfExists(),
                deferrable=True,
                poll_interval=0.0,
            )

        _, _, trigger_kwargs, def_kwargs, payload = _run_defer_phase(
            _make(), _make_context(store, ti=ti), client, emitted
        )
        job_id = str(trigger_kwargs['job_id'])
        assert dst.bigquery_table_id() in client.tables
        # Simulate a job that failed without writing rows before the worker resumes.
        client.table_rows[dst.bigquery_table_id()] = []
        client.tables[dst.bigquery_table_id()]._properties['numRows'] = '0'
        client.jobs[job_id].error_result = {
            'reason': 'invalidQuery',
            'message': 'syntax error on resume',
        }
        with pytest.raises(RuntimeError, match='syntax error on resume'):
            _make().execute_complete(
                _make_context(store, ti=ti), event=payload, **def_kwargs
            )
        assert emitted == []
        assert dst.bigquery_table_id() not in client.tables

    def test_missing_trigger_event_cleans_temp_table_and_raises(
        self,
        monkeypatch: pytest.MonkeyPatch,
        conn_registry: dict[str, str],
    ) -> None:
        client = InMemoryBQClient()
        _patch_bq(monkeypatch, client)
        temp_dst = _bq_table('missing_ev_temp', temporary=True)
        store = RichStore()
        ti = FakeTI(dag_id='def_dag', run_id='run__1', task_id='missing_ev')
        emitted: list[Asset] = []

        def _make() -> SQLAppendOperator:
            return SQLAppendOperator(
                task_id='missing_ev',
                sql='SELECT 1 AS id',
                output_table=temp_dst,
                source_conn='bigquery_conn',
                deferrable=True,
                poll_interval=0.0,
            )

        _, _, _, def_kwargs, _ = _run_defer_phase(
            _make(), _make_context(store, ti=ti), client, emitted
        )
        exec_tid = str(def_kwargs['deferred_state']['exec_table_name'])
        with pytest.raises(AirflowException, match='no event'):
            _make().execute_complete(
                _make_context(store, ti=ti), event=None, **def_kwargs
            )
        assert emitted == []
        assert any(exec_tid in d for d in client.deleted_tables)


# --- 5. Cancellation -------------------------------------------------------


class TestDeferrableCancellation:
    """Verify trigger.on_kill() and worker op.on_kill() honor cancel_on_kill."""

    @pytest.mark.parametrize('cancel_on_kill', [True, False])
    def test_trigger_on_kill_respects_cancel_on_kill(
        self,
        monkeypatch: pytest.MonkeyPatch,
        cancel_on_kill: bool,
    ) -> None:
        client = InMemoryBQClient()
        client.jobs['job-cancel-1'] = InMemoryBQJob(
            job_id='job-cancel-1',
            project='test-project',
            location='EU',
            state='RUNNING',
        )
        async_hook = _patch_bq(monkeypatch, client, location='EU')
        trigger = _trigger_cls()(
            conn_id='bigquery_conn',
            job_id='job-cancel-1',
            project_id='test-project',
            location='EU',
            poll_interval=0.0,
            cancel_on_kill=cancel_on_kill,
        )
        asyncio.run(trigger.on_kill())
        if cancel_on_kill:
            assert async_hook.cancel_calls == [('job-cancel-1', 'test-project', 'EU')]
            assert client.jobs['job-cancel-1'].cancelled is True
        else:
            assert async_hook.cancel_calls == []
            assert client.jobs['job-cancel-1'].cancelled is False

    @pytest.mark.parametrize('cancel_on_kill', [True, False])
    def test_worker_on_kill_respects_cancel_on_kill(
        self,
        monkeypatch: pytest.MonkeyPatch,
        conn_registry: dict[str, str],
        cancel_on_kill: bool,
    ) -> None:
        client = InMemoryBQClient()
        _patch_bq(monkeypatch, client)
        dst = _bq_table('kill_dst')
        op = SQLAppendOperator(
            task_id='kill_op',
            sql='SELECT 1 AS id',
            output_table=dst,
            source_conn='bigquery_conn',
            deferrable=True,
            cancel_on_kill=cancel_on_kill,
            poll_interval=0.0,
        )
        emitted: list[Asset] = []
        _, _, trigger_kwargs, _, _ = _run_defer_phase(
            op, _make_context(), client, emitted
        )
        job_id = str(trigger_kwargs['job_id'])
        op.on_kill()
        assert emitted == []
        if cancel_on_kill:
            assert any(c[0] == job_id for c in client.cancel_job_calls)
            assert client.jobs[job_id].cancelled is True
        else:
            assert client.cancel_job_calls == []
            assert client.jobs[job_id].cancelled is False


# --- 6. Timeouts -----------------------------------------------------------


class TestDeferrableTimeouts:
    """Verify pre-defer, pre-resume, and positive remaining deadline behavior."""

    def test_deadline_expired_before_defer_cancels_and_raises(
        self,
        monkeypatch: pytest.MonkeyPatch,
        conn_registry: dict[str, str],
    ) -> None:
        client = InMemoryBQClient()
        _patch_bq(monkeypatch, client)
        dst = _bq_table('timeout_pre_defer')
        op = SQLAppendOperator(
            task_id='tmo_pre',
            sql='SELECT 1 AS id',
            output_table=dst,
            source_conn='bigquery_conn',
            deferrable=True,
            cancel_on_kill=True,
            execution_timeout=timedelta(seconds=0),
        )
        with pytest.raises(AirflowTaskTimeout):
            op.execute(_make_context())
        assert len(client.cancel_job_calls) == 1
        assert next(iter(client.jobs.values())).cancelled is True

    def test_deadline_expired_before_execute_complete_cancels_and_cleans_temp(
        self,
        monkeypatch: pytest.MonkeyPatch,
        conn_registry: dict[str, str],
    ) -> None:
        client = InMemoryBQClient()
        _patch_bq(monkeypatch, client)
        temp_dst = _bq_table('timeout_resume_temp', temporary=True)
        store = RichStore()
        ti = FakeTI(dag_id='def_dag', run_id='run__1', task_id='tmo_resume')
        emitted: list[Asset] = []

        def _make() -> SQLAppendOperator:
            return SQLAppendOperator(
                task_id='tmo_resume',
                sql='SELECT 1 AS id',
                output_table=temp_dst,
                source_conn='bigquery_conn',
                deferrable=True,
                cancel_on_kill=True,
                poll_interval=0.0,
                execution_timeout=timedelta(seconds=60),
            )

        _, _, trigger_kwargs, def_kwargs, payload = _run_defer_phase(
            _make(), _make_context(store, ti=ti), client, emitted
        )
        job_id = str(trigger_kwargs['job_id'])
        expired = (datetime.now(tz=UTC) - timedelta(seconds=5)).isoformat()
        def_kwargs['deferred_state']['deadline_iso'] = expired
        exec_tid = str(def_kwargs['deferred_state']['exec_table_name'])
        with pytest.raises(AirflowTaskTimeout):
            _make().execute_complete(
                _make_context(store, ti=ti), event=payload, **def_kwargs
            )
        assert emitted == []
        assert any(c[0] == job_id for c in client.cancel_job_calls)
        assert any(exec_tid in d for d in client.deleted_tables)

    def test_positive_remaining_deadline_is_strictly_less_than_initial(
        self,
        monkeypatch: pytest.MonkeyPatch,
        conn_registry: dict[str, str],
    ) -> None:
        client = InMemoryBQClient()
        _patch_bq(monkeypatch, client)
        dst = _bq_table('timeout_shrink')
        initial = timedelta(seconds=30)

        def _make() -> SQLAppendOperator:
            return SQLAppendOperator(
                task_id='tmo_shrink',
                sql='SELECT 1 AS id',
                output_table=dst,
                source_conn='bigquery_conn',
                deferrable=True,
                poll_interval=0.0,
                execution_timeout=initial,
            )

        emitted: list[Asset] = []
        exc, _, _, def_kwargs, _ = _run_defer_phase(
            _make(), _make_context(), client, emitted
        )
        deadline_iso = def_kwargs['deferred_state']['deadline_iso']
        assert isinstance(deadline_iso, str)
        deadline_dt = datetime.fromisoformat(deadline_iso)
        time.sleep(0.05)
        rem_at_resume = deadline_dt - datetime.now(tz=UTC)
        assert exc.timeout is not None
        assert timedelta(0) < rem_at_resume < initial


# --- 7. Preserved behaviors ------------------------------------------------


class TestPreservedBehaviors:
    """Ensure sync, dry-run, empty, fast-done, dialect validation, and hygiene hold."""

    def test_sync_mode_does_not_defer(
        self,
        monkeypatch: pytest.MonkeyPatch,
        conn_registry: dict[str, str],
    ) -> None:
        client = InMemoryBQClient()
        client.default_job_state = 'DONE'
        _patch_bq(monkeypatch, client)
        dst = _bq_table('sync_dst')
        op = SQLAppendOperator(
            task_id='sync_op',
            sql='SELECT 1 AS id',
            output_table=dst,
            source_conn='bigquery_conn',
            deferrable=False,
        )
        assert op.execute(_make_context()) == str(dst)

    def test_dry_runs_stay_synchronous_even_with_deferrable_true(
        self,
        monkeypatch: pytest.MonkeyPatch,
        conn_registry: dict[str, str],
    ) -> None:
        client = InMemoryBQClient()
        _patch_bq(monkeypatch, client)
        dst = _bq_table('dry_dst')
        op_sql = SQLAppendOperator(
            task_id='dry_sql',
            sql='SELECT 1 AS id',
            output_table=dst,
            source_conn='bigquery_conn',
            dry_run_flag=True,
            deferrable=True,
        )
        assert op_sql.execute(_make_context()) == str(dst)
        op_copy = BigQueryCopyTableOperator(
            task_id='dry_copy',
            source_tables='analytics.src',
            destination_table=dst,
            gcp_conn_id='bigquery_conn',
            dry_run=True,
            deferrable=True,
        )
        assert op_copy.execute(_make_context()) == dst.bigquery_table_id()
        op_load = BigQueryLoadRecordsOperator(
            task_id='dry_load',
            destination_table=dst,
            records=[{'id': 1}],
            gcp_conn_id='bigquery_conn',
            dry_run=True,
            deferrable=True,
        )
        assert op_load.execute(_make_context()) == dst.bigquery_table_id()
        assert client.copies == []
        assert client.json_loads == []
        assert all(q['dry_run'] for q in client.queries)

    def test_empty_records_load_stays_synchronous(
        self,
        monkeypatch: pytest.MonkeyPatch,
        conn_registry: dict[str, str],
    ) -> None:
        client = InMemoryBQClient()
        _patch_bq(monkeypatch, client)
        dst = _bq_table('empty_load')
        op = BigQueryLoadRecordsOperator(
            task_id='empty_recs',
            destination_table=dst,
            records=[],
            gcp_conn_id='bigquery_conn',
            deferrable=True,
        )
        assert op.execute(_make_context()) == dst.bigquery_table_id()
        assert client.json_loads == []
        assert client.jobs == {}

    def test_already_done_fast_job_returns_without_deferring(
        self,
        monkeypatch: pytest.MonkeyPatch,
        conn_registry: dict[str, str],
    ) -> None:
        client = InMemoryBQClient()
        client.default_job_state = 'DONE'
        _patch_bq(monkeypatch, client)
        dst = _bq_table('fast_dst')
        op = SQLAppendOperator(
            task_id='fast_op',
            sql='SELECT 1 AS id',
            output_table=dst,
            source_conn='bigquery_conn',
            deferrable=True,
        )
        assert op.execute(_make_context()) == str(dst)

    @pytest.mark.parametrize(
        'op_factory',
        [
            lambda: SQLToTableOperator(
                task_id='pg_write',
                sql='SELECT 1',
                output_table=Table(conn_id='postgres_conn', table_name='public.dst'),
                source_conn='postgres_conn',
                deferrable=True,
            ),
            lambda: SQLDataFrameOperator(
                task_id='pg_df',
                sql='SELECT 1',
                source_conn='postgres_conn',
                deferrable=True,
            ),
            lambda: SQLRecordsOperator(
                task_id='pg_recs',
                sql='SELECT 1',
                source_conn='postgres_conn',
                deferrable=True,
            ),
            lambda: SQLScalarOperator(
                task_id='pg_scalar',
                sql='SELECT 1',
                source_conn='postgres_conn',
                deferrable=True,
            ),
            lambda: SQLCheckOperator(
                task_id='pg_check',
                sql='SELECT 1',
                conn_id='postgres_conn',
                deferrable=True,
            ),
            lambda: DataFrameToTableOperator(
                task_id='pg_df_write',
                dataframe=pd.DataFrame({'id': [1]}),
                output_table=Table(conn_id='postgres_conn', table_name='public.dst'),
                deferrable=True,
            ),
        ],
    )
    def test_deferrable_on_postgres_raises_value_error(
        self,
        monkeypatch: pytest.MonkeyPatch,
        conn_registry: dict[str, str],
        op_factory: Callable[[], Any],
    ) -> None:
        pg_conn = FakePGConn()
        monkeypatch.setattr(
            PostgresBackend,
            '_get_hook',
            lambda self: FakePostgresHook(self.conn_id, conn=pg_conn),
        )
        op = op_factory()
        with pytest.raises(ValueError, match='BigQuery'):
            op.execute(_make_context())

    def test_cross_db_sql_to_table_deferrable_raises_value_error(
        self,
        monkeypatch: pytest.MonkeyPatch,
        conn_registry: dict[str, str],
    ) -> None:
        client = InMemoryBQClient()
        _patch_bq(monkeypatch, client)
        op = SQLToTableOperator(
            task_id='cross_db',
            sql='SELECT 1',
            output_table=Table(conn_id='postgres_conn', table_name='public.dst'),
            source_conn='bigquery_conn',
            deferrable=True,
        )
        with pytest.raises(ValueError, match='same-connection'):
            op.execute(_make_context())
        assert client.jobs == {}

    def test_temp_table_preserved_across_task_deferred_and_dropped_on_complete(
        self,
        monkeypatch: pytest.MonkeyPatch,
        conn_registry: dict[str, str],
    ) -> None:
        client = InMemoryBQClient()
        _patch_bq(monkeypatch, client)
        temp_dst = _bq_table('keep_temp', temporary=True)
        store = RichStore()
        ti = FakeTI(dag_id='def_dag', run_id='run__1', task_id='keep_temp_op')
        emitted: list[Asset] = []

        def _make() -> SQLAppendOperator:
            return SQLAppendOperator(
                task_id='keep_temp_op',
                sql='SELECT 1 AS id',
                output_table=temp_dst,
                source_conn='bigquery_conn',
                deferrable=True,
                poll_interval=0.0,
            )

        _, _, _, def_kwargs, payload = _run_defer_phase(
            _make(), _make_context(store, ti=ti), client, emitted
        )
        exec_tid = str(def_kwargs['deferred_state']['exec_table_name'])
        assert client.deleted_tables == []
        _make().execute_complete(
            _make_context(store, ti=ti), event=payload, **def_kwargs
        )
        assert any(exec_tid in d for d in client.deleted_tables)
        assert len(emitted) == 0  # fresh_op.outlets not appended in manual call above
        # Sanity check that serialized state has no credentials.
        _assert_no_credentials(
            def_kwargs['deferred_state'], label='keep_temp_deferred_state'
        )
