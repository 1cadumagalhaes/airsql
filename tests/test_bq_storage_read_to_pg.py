"""Unit tests for BigQuery Storage Read, direct Arrow operator, and planner (#94)."""

from __future__ import annotations

import importlib.util
import json
import os
import subprocess
import sys
import threading
import warnings
from datetime import UTC, datetime, timedelta, timezone
from pathlib import Path
from types import ModuleType, SimpleNamespace
from typing import TYPE_CHECKING, Any, cast

import pyarrow as pa
import pytest
from google.api_core.exceptions import (
    FailedPrecondition,
    InvalidArgument,
    PermissionDenied,
)
from google.cloud import bigquery as bq
from google.cloud import bigquery_storage as bqs

from airsql import modes
from airsql.planner.capabilities import (
    TRANSFER_ROUTE_PROFILES,
    CapabilityState,
    ConnectorCapabilities,
    DirectArrowReadiness,
    EffectiveCapabilities,
    EngineKind,
    RouteCostProfile,
    TransferRouteKind,
    describe_direct_arrow_readiness,
    get_engine_capabilities,
    get_transfer_route_profiles,
)
from airsql.schema import SchemaContract
from airsql.transfers import (
    _bq_storage_read,
    _pg_copy,
    bigquery_postgres,
)
from airsql.transfers._arrow import (
    ArrowTransportConfig,
    stream_arrow_batches,
)
from airsql.transfers._bq_storage_read import (
    BigQueryStorageArrowReader,
    BigQueryStoragePermissionError,
    BigQueryStorageReadConfig,
    BigQueryStorageReadError,
    BigQueryStorageUnsupportedTableError,
)
from airsql.transfers._pg_copy import (
    PostgresArrowCopyWriter,
    _extract_pg_uri,
    _resolve_copy_format,
    _write_batches_adbc,
    is_adbc_postgresql_available,
    is_adbc_schema_supported,
    load_arrow_to_postgres,
)
from airsql.transfers.bigquery_postgres import BigQueryToPostgresOperator

if TYPE_CHECKING:
    from collections.abc import Iterator


# --- Fakes for BigQuery Storage Read --------------------------------------


class _FakeTransport:
    def __init__(self) -> None:
        self.close_calls = 0

    def close(self) -> None:
        self.close_calls += 1


class _FakeStreamHandle:
    def __init__(
        self, responses: list[Any] | None = None, *, infinite: bool = False
    ) -> None:
        self._responses = list(responses or [])
        self._infinite = infinite
        self.cancel_calls = 0
        self.cancelled = False

    def __iter__(self) -> _FakeStreamHandle:
        return self

    def __next__(self) -> Any:
        if self.cancelled:
            raise StopIteration
        if self._infinite:
            if not self._responses:
                raise StopIteration
            return self._responses[0]
        if not self._responses:
            raise StopIteration
        return self._responses.pop(0)

    def cancel(self) -> None:
        self.cancel_calls += 1
        self.cancelled = True


class _FakeResponse:
    def __init__(self, schema_bytes: bytes = b'', batch_bytes: bytes = b'') -> None:
        self.arrow_schema = SimpleNamespace(serialized_schema=schema_bytes)
        self.arrow_record_batch = SimpleNamespace(serialized_record_batch=batch_bytes)


class _FakeSession:
    def __init__(
        self,
        *,
        streams: list[Any] | None = None,
        schema_bytes: bytes = b'',
        name: str = 'projects/proj/locations/US/sessions/sess-1',
        estimated_row_count: int | None = 123,
        estimated_total_bytes_scanned: int | None = 456,
        estimated_total_physical_file_size: int | None = 789,
    ) -> None:
        self.name = name
        self.streams = list(streams or [])
        self.arrow_schema = SimpleNamespace(serialized_schema=schema_bytes)
        self.estimated_row_count = estimated_row_count
        self.estimated_total_bytes_scanned = estimated_total_bytes_scanned
        self.estimated_total_physical_file_size = estimated_total_physical_file_size


class _FakeReadClient:
    def __init__(
        self,
        session: _FakeSession | None = None,
        *,
        create_errors: list[BaseException] | None = None,
        read_handles: dict[str, _FakeStreamHandle] | None = None,
        read_error: BaseException | None = None,
    ) -> None:
        self.session = session
        self.create_errors = list(create_errors or [])
        self.create_calls: list[tuple[str, Any, int]] = []
        self.read_rows_calls: list[str] = []
        self.read_handles = dict(read_handles or {})
        self.read_error = read_error
        self.transport = _FakeTransport()

    def create_read_session(
        self, *, parent: str, read_session: Any, max_stream_count: int
    ) -> _FakeSession:
        self.create_calls.append((parent, read_session, max_stream_count))
        if self.create_errors:
            raise self.create_errors.pop(0)
        if self.session is None:
            raise AssertionError('unexpected create_read_session call')
        return self.session

    def read_rows(self, stream_name: str) -> _FakeStreamHandle:
        self.read_rows_calls.append(stream_name)
        if self.read_error is not None:
            raise self.read_error
        return self.read_handles[stream_name]


class _Hook:
    def __init__(
        self,
        *,
        project_id: str | None = 'proj',
        location: str | None = 'us-east1',
        credentials: object | None = None,
        client_options: object | None = None,
        client: Any = None,
    ) -> None:
        self.project_id = project_id
        self.location = location
        self._credentials = credentials
        self._client_options = client_options
        self._client = client
        self.get_client_calls: list[tuple[str | None, str | None]] = []

    def get_credentials(self) -> object | None:
        return self._credentials

    def get_client_options(self) -> object | None:
        return self._client_options

    def get_client(
        self, project_id: str | None = None, location: str | None = None
    ) -> Any:
        self.get_client_calls.append((project_id, location))
        return self._client


class _FakeRowIter:
    def __init__(
        self,
        *,
        schema: list[Any] | None = None,
        total_rows: int | None = None,
        batches: list[pa.RecordBatch] | None = None,
        infinite_batch: pa.RecordBatch | None = None,
    ) -> None:
        self.schema = list(schema or [])
        self.total_rows = total_rows
        self._batches = list(batches or [])
        self._infinite_batch = infinite_batch
        self.to_arrow_calls: list[tuple[Any, Any]] = []

    def to_arrow_iterable(
        self, *, bqstorage_client: Any = None, max_stream_count: int | None = None
    ) -> Iterator[pa.RecordBatch]:
        self.to_arrow_calls.append((bqstorage_client, max_stream_count))
        if self._infinite_batch is not None:
            while True:
                yield self._infinite_batch
            return
        yield from self._batches


class _FakeQueryJob:
    def __init__(
        self,
        *,
        job_id: str = 'job-1',
        project: str = 'proj',
        location: str = 'EU',
        schema: list[Any] | None = None,
        destination: Any = None,
        row_iter: _FakeRowIter | None = None,
        result_error: BaseException | None = None,
    ) -> None:
        self.job_id = job_id
        self.project = project
        self.location = location
        self.schema = list(schema or [])
        self.destination = destination
        self.row_iter = row_iter if row_iter is not None else _FakeRowIter()
        self.result_error = result_error
        self.result_calls = 0
        self.timeouts: list[float | None] = []

    def result(self, timeout: float | None = None) -> _FakeRowIter:
        self.result_calls += 1
        self.timeouts.append(timeout)
        if self.result_error is not None:
            raise self.result_error
        return self.row_iter


class _FakeQueryBQClient:
    def __init__(self, job: _FakeQueryJob) -> None:
        self.job = job
        self.queries: list[tuple[str, Any, str | None]] = []
        self.cancelled: list[tuple[str, str | None, str | None]] = []
        self.on_query: Any = None

    def query(
        self, sql: str, job_config: Any = None, location: str | None = None
    ) -> _FakeQueryJob:
        self.queries.append((sql, job_config, location))
        if self.on_query is not None:
            self.on_query(sql, job_config, location)
        return self.job

    def cancel_job(
        self,
        job_id: str,
        project: str | None = None,
        location: str | None = None,
    ) -> None:
        self.cancelled.append((job_id, project, location))


class _CancelWriter:
    def __init__(self, reader: BigQueryStorageArrowReader) -> None:
        self._reader: BigQueryStorageArrowReader | None = reader
        self.batches: list[pa.RecordBatch] = []
        self.rows = 0
        self.aborts: list[BaseException | None] = []
        self.finalized = False
        self.close_calls = 0

    def write_batch(self, batch: pa.RecordBatch) -> int:
        self.batches.append(batch)
        self.rows += batch.num_rows
        if self._reader is not None:
            reader = self._reader
            self._reader = None
            reader.cancel()
        return batch.num_rows

    def finalize(self) -> None:
        self.finalized = True

    def abort(self, error: BaseException | None = None) -> None:
        self.aborts.append(error)

    def close(self) -> None:
        self.close_calls += 1


class _FakeAdbcConn:
    def __init__(self, dsn: str, log: dict[str, Any]) -> None:
        self.dsn = dsn
        self._log = log

    def __enter__(self) -> _FakeAdbcConn:
        return self

    def __exit__(self, *exc: object) -> None:
        return None

    def cursor(self) -> _FakeAdbcCursor:
        return _FakeAdbcCursor(self._log)

    def commit(self) -> None:
        self._log['commit'] = self._log.get('commit', 0) + 1


class _FakeAdbcCursor:
    def __init__(self, log: dict[str, Any]) -> None:
        self._log = log

    def __enter__(self) -> _FakeAdbcCursor:
        return self

    def __exit__(self, *exc: object) -> None:
        return None

    def adbc_ingest(
        self,
        table_name: str,
        reader: Any,
        *,
        mode: str,
        db_schema_name: str,
    ) -> None:
        self._log['ingest'] = (table_name, mode, db_schema_name, list(reader))


# --- Helpers ---------------------------------------------------------------


def _bqs_types() -> Any:
    return bqs.types


def _hook(
    *,
    project_id: str | None = 'proj',
    location: str | None = 'us-east1',
) -> Any:
    return _Hook(project_id=project_id, location=location)


def _make_reader(
    hook: Any = None,
    *,
    table: str | None = 'proj.ds.events',
    sql: str | None = None,
    config: BigQueryStorageReadConfig | None = None,
    read_client: Any = None,
) -> BigQueryStorageArrowReader:
    return BigQueryStorageArrowReader(
        hook if hook is not None else _hook(),
        table=table,
        sql=sql,
        config=config or BigQueryStorageReadConfig(),
        read_client=read_client,
    )


def _response(
    schema: pa.Schema | None = None, batch: pa.RecordBatch | None = None
) -> _FakeResponse:
    return _FakeResponse(
        schema_bytes=b'' if schema is None else schema.serialize().to_pybytes(),
        batch_bytes=b'' if batch is None else batch.serialize().to_pybytes(),
    )


def _session(
    *,
    streams: list[Any] | None = None,
    schema: pa.Schema | None = None,
    name: str = 'projects/proj/locations/US/sessions/sess-1',
    estimated_row_count: int | None = 123,
    estimated_total_bytes_scanned: int | None = 456,
    estimated_total_physical_file_size: int | None = 789,
) -> _FakeSession:
    return _FakeSession(
        streams=streams,
        schema_bytes=b'' if schema is None else schema.serialize().to_pybytes(),
        name=name,
        estimated_row_count=estimated_row_count,
        estimated_total_bytes_scanned=estimated_total_bytes_scanned,
        estimated_total_physical_file_size=estimated_total_physical_file_size,
    )


def _table_batch(rows: int = 2) -> pa.RecordBatch:
    schema = pa.schema([pa.field('id', pa.int64()), pa.field('name', pa.string())])
    return pa.RecordBatch.from_arrays(
        [
            pa.array(range(rows), type=pa.int64()),
            pa.array([f'row-{index}' for index in range(rows)]),
        ],
        schema=schema,
    )


def _bqs_threads() -> list[threading.Thread]:
    return [
        thread
        for thread in threading.enumerate()
        if thread.name.startswith('airsql-bqs-')
    ]


def _bq_destination() -> SimpleNamespace:
    return SimpleNamespace(project='proj', dataset_id='ds', table_id='tmp')


# --- Config validation -----------------------------------------------------


def test_storage_read_config_defaults() -> None:
    config = BigQueryStorageReadConfig()
    assert config.selected_fields == ()
    assert config.row_restriction is None
    assert config.snapshot_time is None
    assert config.max_stream_count == 0
    assert config.max_workers is None
    assert config.arrow_compression == 'lz4'
    assert config.max_queue_batches == 8
    assert config.max_queue_bytes == 64 * 1024 * 1024
    assert config.maximum_bytes_billed is None
    assert config.location is None
    assert config.job_timeout_ms is None
    assert config.allow_query_fallback is True
    assert config.query_read_mode == 'read_session'
    assert config.project_id is None


@pytest.mark.parametrize(
    'field',
    [
        'max_stream_count',
        'max_workers',
        'max_queue_batches',
        'max_queue_bytes',
        'maximum_bytes_billed',
        'job_timeout_ms',
    ],
)
@pytest.mark.parametrize('value', [-1, True, False, 1.5, '4'])
def test_storage_read_config_rejects_bad_ints(field: str, value: Any) -> None:
    config_cls = cast('Any', BigQueryStorageReadConfig)
    with pytest.raises(ValueError, match=field):
        config_cls(**{field: value})


@pytest.mark.parametrize(
    'field',
    [
        'max_workers',
        'max_queue_batches',
        'max_queue_bytes',
        'maximum_bytes_billed',
        'job_timeout_ms',
    ],
)
def test_storage_read_config_rejects_zero_for_positive_ints(field: str) -> None:
    config_cls = cast('Any', BigQueryStorageReadConfig)
    with pytest.raises(ValueError, match=field):
        config_cls(**{field: 0})


def test_storage_read_config_allows_none_optionals() -> None:
    config = BigQueryStorageReadConfig(
        max_workers=None, maximum_bytes_billed=None, job_timeout_ms=None
    )
    assert config.max_workers is None
    assert config.maximum_bytes_billed is None
    assert config.job_timeout_ms is None


@pytest.mark.parametrize(
    ('kwargs', 'field'),
    [
        ({'arrow_compression': 'gzip'}, 'arrow_compression'),
        ({'query_read_mode': 'arrow'}, 'query_read_mode'),
    ],
)
def test_storage_read_config_rejects_invalid_choices(
    kwargs: dict[str, Any], field: str
) -> None:
    config_cls = cast('Any', BigQueryStorageReadConfig)
    with pytest.raises(ValueError, match=field):
        config_cls(**kwargs)


@pytest.mark.parametrize('compression', ['uncompressed', 'lz4', 'zstd'])
@pytest.mark.parametrize('mode', ['read_session', 'to_arrow_iterable'])
def test_storage_read_config_accepts_valid_choices(compression: str, mode: str) -> None:
    config_cls = cast('Any', BigQueryStorageReadConfig)
    config = config_cls(arrow_compression=compression, query_read_mode=mode)
    assert config.arrow_compression == compression
    assert config.query_read_mode == mode


def test_storage_read_config_requires_aware_snapshot_time() -> None:
    aware = datetime(2026, 1, 2, 3, 4, 5, tzinfo=timezone(timedelta(hours=-3)))
    config = BigQueryStorageReadConfig(snapshot_time=aware)
    assert config.snapshot_time is aware
    naive = datetime.fromisoformat('2026-01-02T03:04:05')
    with pytest.raises(ValueError, match='snapshot_time must be timezone-aware'):
        BigQueryStorageReadConfig(snapshot_time=naive)


def test_storage_reader_requires_exactly_one_source() -> None:
    with pytest.raises(ValueError, match='Exactly one of table or sql'):
        BigQueryStorageArrowReader(_hook(), table=None, sql=None)
    with pytest.raises(ValueError, match='Exactly one of table or sql'):
        BigQueryStorageArrowReader(_hook(), table='proj.ds.t', sql='SELECT 1')
    aware = datetime(2026, 1, 2, tzinfo=UTC)
    with pytest.raises(ValueError, match='snapshot_time cannot be used with sql'):
        BigQueryStorageArrowReader(
            _hook(),
            sql='SELECT 1',
            config=BigQueryStorageReadConfig(snapshot_time=aware),
        )


# --- Reader credentials and ownership -------------------------------------


def test_reader_reuses_hook_credentials_and_client_options(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    schema = pa.schema([pa.field('id', pa.int64())])
    session = _session(schema=schema)
    created_kwargs: list[dict[str, Any]] = []

    class FakeBQSClient:
        def __init__(self, **kwargs: Any) -> None:
            created_kwargs.append(kwargs)
            self.transport = _FakeTransport()
            self.create_calls: list[tuple[str, Any, int]] = []

        def create_read_session(
            self, *, parent: str, read_session: Any, max_stream_count: int
        ) -> _FakeSession:
            self.create_calls.append((parent, read_session, max_stream_count))
            return session

    monkeypatch.setattr(bqs, 'BigQueryReadClient', FakeBQSClient)
    creds = object()
    opts = object()
    hook: Any = _Hook(
        project_id='proj', location='us-east1', credentials=creds, client_options=opts
    )
    reader = BigQueryStorageArrowReader(
        hook,
        table='proj.ds.events',
        config=BigQueryStorageReadConfig(project_id='proj'),
    )
    assert reader.open() == schema
    assert created_kwargs == [{'credentials': creds, 'client_options': opts}]
    reader.close()


def test_reader_passes_through_impersonated_credentials(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    schema = pa.schema([pa.field('id', pa.int64())])
    session = _session(schema=schema)
    created_kwargs: list[dict[str, Any]] = []

    class FakeBQSClient:
        def __init__(self, **kwargs: Any) -> None:
            created_kwargs.append(kwargs)
            self.transport = _FakeTransport()

        def create_read_session(
            self, *, parent: str, read_session: Any, max_stream_count: int
        ) -> _FakeSession:
            return session

    monkeypatch.setattr(bqs, 'BigQueryReadClient', FakeBQSClient)
    impersonated = SimpleNamespace(
        service_account_email='reader@proj.iam.gserviceaccount.com',
        source_credentials=object(),
    )
    opts = object()
    hook: Any = _Hook(
        project_id='proj',
        location='us-east1',
        credentials=impersonated,
        client_options=opts,
    )
    reader = BigQueryStorageArrowReader(
        hook,
        table='proj.ds.events',
        config=BigQueryStorageReadConfig(project_id='proj'),
    )
    assert reader.open() == schema
    assert created_kwargs == [{'credentials': impersonated, 'client_options': opts}]
    reader.close()


def test_reader_owned_client_transport_closed_on_close(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    schema = pa.schema([pa.field('id', pa.int64())])
    session = _session(schema=schema)
    created: list[Any] = []

    class FakeBQSClient:
        def __init__(self, **kwargs: Any) -> None:
            self.kwargs = kwargs
            self.transport = _FakeTransport()
            created.append(self)

        def create_read_session(
            self, *, parent: str, read_session: Any, max_stream_count: int
        ) -> _FakeSession:
            return session

    monkeypatch.setattr(bqs, 'BigQueryReadClient', FakeBQSClient)
    hook: Any = _Hook(project_id='proj', location='us-east1')
    reader = BigQueryStorageArrowReader(
        hook, table='proj.ds.events', config=BigQueryStorageReadConfig()
    )
    reader.open()
    assert created[0].kwargs == {}
    reader.close()
    assert created[0].transport.close_calls == 1
    reader.close()
    assert created[0].transport.close_calls == 1


def test_reader_does_not_close_injected_client_transport() -> None:
    schema = pa.schema([pa.field('id', pa.int64())])
    client = _FakeReadClient(session=_session(schema=schema))
    reader = _make_reader(
        _hook(project_id='proj'), read_client=client, config=BigQueryStorageReadConfig()
    )
    reader.open()
    reader.close()
    assert client.transport.close_calls == 0


# --- Read session request options -----------------------------------------


@pytest.mark.parametrize(
    ('compression', 'expected_codec'),
    [
        (
            'uncompressed',
            _bqs_types().ArrowSerializationOptions.CompressionCodec.COMPRESSION_UNSPECIFIED,
        ),
        (
            'lz4',
            _bqs_types().ArrowSerializationOptions.CompressionCodec.LZ4_FRAME,
        ),
        ('zstd', _bqs_types().ArrowSerializationOptions.CompressionCodec.ZSTD),
    ],
)
def test_reader_sets_payload_compression_codec(
    compression: str, expected_codec: Any
) -> None:
    schema = pa.schema([pa.field('id', pa.int64())])
    client = _FakeReadClient(session=_session(schema=schema))
    reader = _make_reader(
        _hook(project_id='proj'),
        read_client=client,
        config=cast('Any', BigQueryStorageReadConfig)(
            project_id='proj', arrow_compression=compression
        ),
    )
    reader.open()
    _, request, _ = client.create_calls[0]
    assert (
        request.read_options.arrow_serialization_options.buffer_compression
        == expected_codec
    )


def test_reader_table_create_read_session_request_options() -> None:
    arrow_schema = pa.schema([
        pa.field('id', pa.int64()),
        pa.field('name', pa.string()),
    ])
    streams = [
        SimpleNamespace(name='projects/proj/locations/US/streams/1'),
        SimpleNamespace(name='projects/proj/locations/US/streams/2'),
    ]
    client = _FakeReadClient(session=_session(streams=streams, schema=arrow_schema))
    config = BigQueryStorageReadConfig(
        selected_fields=('id', 'name'),
        row_restriction='id > 0',
        snapshot_time=datetime(
            2026, 1, 2, 6, 4, 5, tzinfo=timezone(timedelta(hours=-3))
        ),
        max_stream_count=2,
        arrow_compression='lz4',
        project_id='proj',
    )
    reader = _make_reader(
        _hook(project_id='proj'), table='ds.events', config=config, read_client=client
    )
    assert reader.open() == arrow_schema
    assert reader.schema == arrow_schema
    assert reader.bq_schema == {'id': 'INT64', 'name': 'STRING'}
    parent, request, max_stream_count = client.create_calls[0]
    assert parent == 'projects/proj'
    assert request.table == 'projects/proj/datasets/ds/tables/events'
    assert request.data_format == _bqs_types().DataFormat.ARROW
    assert list(request.read_options.selected_fields) == ['id', 'name']
    assert request.read_options.row_restriction == 'id > 0'
    assert (
        request.read_options.arrow_serialization_options.buffer_compression
        == _bqs_types().ArrowSerializationOptions.CompressionCodec.LZ4_FRAME
    )
    assert request.table_modifiers.snapshot_time == datetime(
        2026, 1, 2, 9, 4, 5, tzinfo=UTC
    )
    assert max_stream_count == 2
    info = reader.session_info
    assert info is not None
    assert info.session_name == 'projects/proj/locations/US/sessions/sess-1'
    assert info.stream_count == 2
    assert info.estimated_row_count == 123
    assert info.estimated_total_bytes_scanned == 456
    assert info.estimated_total_physical_file_size == 789
    assert info.source_mode == 'direct_storage_read'
    assert info.destination_table is None
    assert info.query_job_id is None


def test_reader_table_without_snapshot_omits_table_modifiers() -> None:
    schema = pa.schema([pa.field('id', pa.int64())])
    client = _FakeReadClient(session=_session(schema=schema))
    reader = _make_reader(
        _hook(project_id='proj'), read_client=client, config=BigQueryStorageReadConfig()
    )
    reader.open()
    _, request, _ = client.create_calls[0]
    assert not request._pb.HasField('table_modifiers')


# --- IPC decoding, heartbeats, parallel streams ---------------------------


def test_reader_decodes_ipc_schema_and_batches_without_warnings() -> None:
    schema = pa.schema([pa.field('id', pa.int64()), pa.field('name', pa.string())])
    batch = pa.RecordBatch.from_arrays(
        [pa.array([1, 2], type=pa.int64()), pa.array(['a', 'b'])], schema=schema
    )
    stream = SimpleNamespace(name='projects/proj/locations/US/streams/1')
    handle = _FakeStreamHandle([_response(batch=batch)])
    client = _FakeReadClient(
        session=_session(streams=[stream], schema=schema),
        read_handles={stream.name: handle},
    )
    reader = _make_reader(_hook(project_id='proj'), read_client=client)
    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter('always')
        warnings.simplefilter('error', PendingDeprecationWarning)
        assert reader.open() == schema
        batches = list(reader.iter_batches())
    assert list(caught) == []
    assert len(batches) == 1
    assert batches[0].equals(batch)
    reader.close()


def test_reader_schema_from_first_response_skips_empty_and_zero_rows() -> None:
    schema = pa.schema([pa.field('id', pa.int64()), pa.field('name', pa.string())])
    first = pa.RecordBatch.from_arrays(
        [pa.array([1, 2], type=pa.int64()), pa.array(['a', 'b'])], schema=schema
    )
    second = pa.RecordBatch.from_arrays(
        [pa.array([3], type=pa.int64()), pa.array(['c'])], schema=schema
    )
    zero = pa.RecordBatch.from_arrays(
        [pa.array([], type=pa.int64()), pa.array([], type=pa.string())], schema=schema
    )
    stream = SimpleNamespace(name='projects/proj/locations/US/streams/1')
    handle = _FakeStreamHandle([
        _response(schema=schema, batch=first),
        _FakeResponse(),
        _response(batch=zero),
        _response(batch=second),
    ])
    client = _FakeReadClient(
        session=_session(streams=[stream]),
        read_handles={stream.name: handle},
    )
    reader = _make_reader(_hook(project_id='proj'), read_client=client)
    assert reader.open() == pa.schema([])
    batches = list(reader.iter_batches())
    assert len(batches) == 2
    assert batches[0].equals(first)
    assert batches[1].equals(second)
    assert reader.schema == schema
    assert reader.bq_schema == {'id': 'INT64', 'name': 'STRING'}
    reader.close()


def test_reader_passes_through_predecoded_record_batch() -> None:
    batch = _table_batch(3)
    stream = SimpleNamespace(name='projects/proj/locations/US/streams/1')
    handle = _FakeStreamHandle([_FakeResponse(), batch])
    client = _FakeReadClient(
        session=_session(streams=[stream]),
        read_handles={stream.name: handle},
    )
    reader = _make_reader(_hook(project_id='proj'), read_client=client)
    batches = list(reader.iter_batches())
    assert len(batches) == 1
    assert batches[0] is batch
    assert reader.schema == batch.schema
    reader.close()


def test_reader_merges_parallel_streams() -> None:
    schema = pa.schema([pa.field('id', pa.int64())])
    streams = []
    handles: dict[str, _FakeStreamHandle] = {}
    for stream_index in range(3):
        name = f'projects/proj/locations/US/streams/{stream_index}'
        streams.append(SimpleNamespace(name=name))
        responses = []
        for chunk in range(2):
            start = stream_index * 4 + chunk * 2
            batch = pa.RecordBatch.from_arrays(
                [pa.array([start, start + 1], type=pa.int64())], schema=schema
            )
            responses.append(_response(batch=batch))
        handles[name] = _FakeStreamHandle(responses)
    client = _FakeReadClient(
        session=_session(streams=streams, schema=schema),
        read_handles=handles,
    )
    config = BigQueryStorageReadConfig(
        max_queue_batches=2,
        max_queue_bytes=10_000_000,
        max_workers=2,
        max_stream_count=3,
    )
    reader = _make_reader(_hook(project_id='proj'), config=config, read_client=client)
    reader.open()
    batches = list(reader.iter_batches())
    values = sorted(value for batch in batches for value in batch.column(0).to_pylist())
    assert values == list(range(12))
    assert sorted(client.read_rows_calls) == sorted(handles)
    assert _bqs_threads() == []
    reader.close()


def test_reader_empty_table_returns_no_batches() -> None:
    schema = pa.schema([pa.field('id', pa.int64())])
    client = _FakeReadClient(session=_session(schema=schema))
    reader = _make_reader(_hook(project_id='proj'), read_client=client)
    assert reader.open() == schema
    assert list(reader.iter_batches()) == []
    info = reader.session_info
    assert info is not None
    assert info.stream_count == 0
    reader.close()


# --- bq_schema mapping -----------------------------------------------------


def _extension_field(name: str, extension: str) -> pa.Field[Any]:
    return pa.field(
        name,
        pa.string(),
        metadata={b'ARROW:extension:name': extension.encode()},
    )


def test_reader_bq_schema_maps_bq_and_arrow_types() -> None:
    arrow_schema = pa.schema([
        pa.field('tags', pa.list_(pa.int64())),
        pa.field('nums', pa.list_(pa.int64())),
        _extension_field('payload', 'google:sqlType:json'),
        _extension_field('geo', 'google:sqlType:geography'),
        _extension_field('dt', 'google:sqlType:datetime'),
        pa.field('amount', pa.decimal128(10, 2)),
        pa.field('big', pa.decimal256(40, 10)),
        pa.field('ts', pa.timestamp('us', tz='UTC')),
        pa.field('naive_ts', pa.timestamp('us')),
    ])
    bq_fields = [bq.SchemaField('tags', 'INT64', mode='REPEATED')]
    job = _FakeQueryJob(
        destination=_bq_destination(),
        row_iter=_FakeRowIter(schema=bq_fields, total_rows=4),
    )
    bq_client = _FakeQueryBQClient(job)
    hook = _Hook(project_id='proj', location='EU', client=bq_client)
    read_client = _FakeReadClient(session=_session(schema=arrow_schema))
    reader = _make_reader(
        hook, table=None, sql='SELECT * FROM ds.events', read_client=read_client
    )
    reader.open()
    assert reader.bq_schema == {
        'tags': 'ARRAY<INT64>',
        'nums': 'ARRAY<INT64>',
        'payload': 'JSON',
        'geo': 'GEOGRAPHY',
        'dt': 'DATETIME',
        'amount': 'NUMERIC',
        'big': 'BIGNUMERIC',
        'ts': 'TIMESTAMP',
        'naive_ts': 'DATETIME',
    }


# --- Query job / view fallback --------------------------------------------


def test_reader_query_read_session_mode_uses_destination_temp_table() -> None:
    schema = pa.schema([pa.field('id', pa.int64())])
    job = _FakeQueryJob(
        destination=_bq_destination(), row_iter=_FakeRowIter(total_rows=10)
    )
    bq_client = _FakeQueryBQClient(job)
    hook = _Hook(project_id='proj', location='EU', client=bq_client)
    read_client = _FakeReadClient(session=_session(schema=schema))
    config = BigQueryStorageReadConfig(
        selected_fields=('ignored',),
        row_restriction='ignored > 0',
        max_stream_count=3,
        maximum_bytes_billed=12_345,
        location='asia-east1',
        job_timeout_ms=5_000,
        project_id='proj',
    )
    reader = _make_reader(
        hook, table=None, sql='SELECT 1', config=config, read_client=read_client
    )
    assert reader.open() == schema
    sql, job_config, location = bq_client.queries[0]
    assert sql == 'SELECT 1'
    assert job_config.use_legacy_sql is False
    assert job_config.maximum_bytes_billed == 12_345
    assert int(job_config.job_timeout_ms) == 5_000
    assert location == 'asia-east1'
    assert hook.get_client_calls == [('proj', 'asia-east1')]
    assert job.timeouts == [5.0]
    parent, request, max_stream_count = read_client.create_calls[0]
    assert parent == 'projects/proj'
    assert request.table == 'projects/proj/datasets/ds/tables/tmp'
    assert request.read_options.selected_fields == []
    assert request.read_options.row_restriction == ''
    assert max_stream_count == 3
    info = reader.session_info
    assert info is not None
    assert info.source_mode == 'query_temp_table'
    assert info.destination_table == 'proj.ds.tmp'
    assert info.query_job_id == 'job-1'
    assert info.stream_count == 0


@pytest.mark.parametrize(('max_stream_count', 'expected_arg'), [(0, None), (4, 4)])
def test_reader_query_to_arrow_iterable_mode(
    max_stream_count: int, expected_arg: int | None
) -> None:
    schema = pa.schema([pa.field('id', pa.int64()), pa.field('name', pa.string())])
    zero = pa.RecordBatch.from_arrays(
        [pa.array([], type=pa.int64()), pa.array([], type=pa.string())], schema=schema
    )
    first = pa.RecordBatch.from_arrays(
        [pa.array([1, 2], type=pa.int64()), pa.array(['a', 'b'])], schema=schema
    )
    second = pa.RecordBatch.from_arrays(
        [pa.array([3], type=pa.int64()), pa.array(['c'])], schema=schema
    )
    row_iter = _FakeRowIter(
        schema=[bq.SchemaField('id', 'INT64')],
        total_rows=3,
        batches=[zero, first, second],
    )
    job = _FakeQueryJob(destination=_bq_destination(), row_iter=row_iter)
    bq_client = _FakeQueryBQClient(job)
    hook = _Hook(project_id='proj', location='EU', client=bq_client)
    read_client = _FakeReadClient()
    config = BigQueryStorageReadConfig(
        query_read_mode='to_arrow_iterable',
        max_stream_count=max_stream_count,
        project_id='proj',
    )
    reader = _make_reader(
        hook, table=None, sql='SELECT 1', config=config, read_client=read_client
    )
    assert reader.open() == pa.schema([])
    assert reader.bq_schema == {'id': 'INT64'}
    batches = list(reader.iter_batches())
    assert [batch.num_rows for batch in batches] == [2, 1]
    assert row_iter.to_arrow_calls == [(read_client, expected_arg)]
    assert reader.schema == schema
    assert reader.bq_schema == {'id': 'INT64', 'name': 'STRING'}
    info = reader.session_info
    assert info is not None
    assert info.source_mode == 'query_temp_table'
    assert info.destination_table == 'proj.ds.tmp'
    assert info.query_job_id == 'job-1'
    assert info.stream_count == max_stream_count
    assert _bqs_threads() == []
    reader.close()


def test_reader_query_without_destination_raises() -> None:
    job = _FakeQueryJob(destination=None, row_iter=_FakeRowIter())
    bq_client = _FakeQueryBQClient(job)
    hook = _Hook(project_id='proj', location='EU', client=bq_client)
    reader = _make_reader(
        hook, table=None, sql='SELECT 1', read_client=_FakeReadClient()
    )
    with pytest.raises(BigQueryStorageReadError, match='destination table'):
        reader.open()


def test_reader_permission_error_on_create_session() -> None:
    denied = PermissionDenied('Permission denied on create')
    client = _FakeReadClient(create_errors=[denied])
    reader = _make_reader(_hook(project_id='proj'), read_client=client)
    with pytest.raises(
        BigQueryStoragePermissionError, match=r'bigquery\.readSessionUser'
    ) as excinfo:
        reader.open()
    assert 'proj.ds.events' in str(excinfo.value)


def test_reader_permission_error_mid_stream() -> None:
    schema = pa.schema([pa.field('id', pa.int64())])
    stream = SimpleNamespace(name='projects/proj/locations/US/streams/1')
    client = _FakeReadClient(
        session=_session(streams=[stream], schema=schema),
        read_error=PermissionDenied('Permission denied on read rows'),
    )
    reader = _make_reader(_hook(project_id='proj'), read_client=client)
    with pytest.raises(
        BigQueryStoragePermissionError, match=r'bigquery\.readSessionUser'
    ):
        list(reader.iter_batches())
    assert _bqs_threads() == []
    reader.close()


@pytest.mark.parametrize(
    'message',
    [
        'Cannot read view',
        'Materialized view is not supported',
        'External table cannot be read',
        'BigLake tables are unsupported',
        'Wildcard table not supported',
    ],
)
def test_reader_unsupported_table_direct_read_raises(message: str) -> None:
    error = (
        FailedPrecondition(message)
        if 'Materialized' in message
        else InvalidArgument(message)
    )
    client = _FakeReadClient(create_errors=[error])
    config = BigQueryStorageReadConfig(allow_query_fallback=False, project_id='proj')
    reader = _make_reader(_hook(project_id='proj'), config=config, read_client=client)
    with pytest.raises(BigQueryStorageUnsupportedTableError) as excinfo:
        reader.open()
    assert 'proj.ds.events' in str(excinfo.value)
    assert 'allow_query_fallback' in str(excinfo.value)


def test_reader_unsupported_table_with_snapshot_time_raises() -> None:
    error = InvalidArgument('external table')
    client = _FakeReadClient(create_errors=[error])
    hook = _Hook(project_id='proj', location='EU')
    config = BigQueryStorageReadConfig(
        snapshot_time=datetime(2026, 1, 2, tzinfo=UTC),
        allow_query_fallback=True,
        project_id='proj',
    )
    reader = _make_reader(hook, config=config, read_client=client)
    with pytest.raises(BigQueryStorageUnsupportedTableError):
        reader.open()
    assert hook.get_client_calls == []


def test_reader_falls_back_to_sql_query_job() -> None:
    schema = pa.schema([pa.field('id', pa.int64())])
    job = _FakeQueryJob(
        destination=_bq_destination(), row_iter=_FakeRowIter(total_rows=10)
    )
    bq_client = _FakeQueryBQClient(job)
    hook = _Hook(project_id='proj', location='EU', client=bq_client)
    temp_session = _session(schema=schema)
    client = _FakeReadClient(
        session=temp_session, create_errors=[InvalidArgument('external table')]
    )
    config = BigQueryStorageReadConfig(
        selected_fields=('id', 'name'),
        row_restriction='id > 0',
        project_id='proj',
    )
    reader = _make_reader(hook, config=config, read_client=client)
    assert reader.open() == schema
    assert bq_client.queries[0][0] == (
        'SELECT `id`, `name` FROM `proj.ds.events` WHERE id > 0'
    )
    assert hook.get_client_calls == [('proj', 'EU')]
    assert len(client.create_calls) == 2
    assert client.create_calls[0][1].table == (
        'projects/proj/datasets/ds/tables/events'
    )
    assert list(client.create_calls[0][1].read_options.selected_fields) == [
        'id',
        'name',
    ]
    assert client.create_calls[0][1].read_options.row_restriction == 'id > 0'
    assert client.create_calls[1][1].table == ('projects/proj/datasets/ds/tables/tmp')
    assert client.create_calls[1][1].read_options.selected_fields == []
    assert client.create_calls[1][1].read_options.row_restriction == ''
    info = reader.session_info
    assert info is not None
    assert info.source_mode == 'query_temp_table'
    assert info.destination_table == 'proj.ds.tmp'
    assert info.query_job_id == 'job-1'


# --- Mid-stream cancel, early close, lifecycle ----------------------------


def _read_session_cancel_reader(
    *, infinite: bool = True
) -> tuple[BigQueryStorageArrowReader, _FakeStreamHandle, pa.RecordBatch]:
    batch = _table_batch(2)
    stream = SimpleNamespace(name='projects/proj/locations/US/streams/1')
    handle = _FakeStreamHandle([_response(batch=batch)], infinite=infinite)
    client = _FakeReadClient(
        session=_session(streams=[stream], schema=batch.schema),
        read_handles={stream.name: handle},
    )
    config = BigQueryStorageReadConfig(
        max_queue_batches=1, max_queue_bytes=10_000_000, project_id='proj'
    )
    reader = _make_reader(_hook(project_id='proj'), config=config, read_client=client)
    return (reader, handle, batch)


def test_reader_cancel_mid_stream_via_stream_arrow_batches_read_session() -> None:
    reader, handle, batch = _read_session_cancel_reader()
    writer = _CancelWriter(reader)
    with pytest.raises(BigQueryStorageReadError, match='cancelled'):
        stream_arrow_batches(
            reader, writer, config=ArrowTransportConfig(max_queue_batches=1)
        )
    assert writer.batches
    assert writer.batches[0].equals(batch)
    assert writer.finalized is False
    assert len(writer.aborts) == 1
    assert isinstance(writer.aborts[0], BigQueryStorageReadError)
    assert writer.close_calls == 1
    assert handle.cancel_calls >= 1
    assert reader._closed is True
    assert _bqs_threads() == []


def test_reader_cancel_mid_stream_via_stream_arrow_batches_to_arrow() -> None:
    batch = _table_batch(2)
    row_iter = _FakeRowIter(
        schema=[bq.SchemaField('id', 'INT64')],
        batches=[batch, batch, batch],
    )
    job = _FakeQueryJob(destination=_bq_destination(), row_iter=row_iter)
    bq_client = _FakeQueryBQClient(job)
    hook = _Hook(project_id='proj', location='EU', client=bq_client)
    read_client = _FakeReadClient()
    config = BigQueryStorageReadConfig(
        query_read_mode='to_arrow_iterable',
        max_queue_batches=1,
        max_queue_bytes=10_000_000,
        project_id='proj',
    )
    reader = _make_reader(
        hook, table=None, sql='SELECT 1', config=config, read_client=read_client
    )
    writer = _CancelWriter(reader)
    with pytest.raises(BigQueryStorageReadError, match='cancelled'):
        stream_arrow_batches(
            reader, writer, config=ArrowTransportConfig(max_queue_batches=1)
        )
    assert writer.batches
    assert writer.batches[0].equals(batch)
    assert writer.finalized is False
    assert len(writer.aborts) == 1
    assert isinstance(writer.aborts[0], BigQueryStorageReadError)
    assert reader._closed is True
    assert _bqs_threads() == []


def test_reader_early_close_cancels_read_session_streams() -> None:
    reader, handle, _ = _read_session_cancel_reader(infinite=True)
    iterator = cast('Iterator[pa.RecordBatch]', reader.iter_batches())
    first = next(cast('Iterator[pa.RecordBatch]', iterator))
    assert first.num_rows == 2
    cast('Any', iterator).close()
    assert handle.cancel_calls >= 1
    assert reader._active_streams == []
    assert reader._executor is None
    assert _bqs_threads() == []
    reader.close()


def test_reader_early_break_cancels_read_session_streams() -> None:
    reader, handle, _ = _read_session_cancel_reader(infinite=True)
    iterator = reader.iter_batches()
    for batch in iterator:
        assert batch.num_rows == 2
        break
    del iterator
    assert handle.cancel_calls >= 1
    assert reader._active_streams == []
    assert _bqs_threads() == []
    reader.close()


def test_reader_early_close_cancels_to_arrow_iterable() -> None:
    batch = _table_batch(2)
    row_iter = _FakeRowIter(
        schema=[bq.SchemaField('id', 'INT64')], infinite_batch=batch
    )
    job = _FakeQueryJob(destination=_bq_destination(), row_iter=row_iter)
    bq_client = _FakeQueryBQClient(job)
    hook = _Hook(project_id='proj', location='EU', client=bq_client)
    read_client = _FakeReadClient()
    config = BigQueryStorageReadConfig(
        query_read_mode='to_arrow_iterable',
        max_queue_batches=1,
        max_queue_bytes=10_000_000,
        project_id='proj',
    )
    reader = _make_reader(
        hook, table=None, sql='SELECT 1', config=config, read_client=read_client
    )
    iterator = cast('Any', reader.iter_batches())
    first = next(iterator)
    assert first.num_rows == 2
    iterator.close()
    assert reader._producer_thread is None
    assert reader._active_queue is None
    assert _bqs_threads() == []
    reader.close()


def test_reader_cancel_before_open_never_queries() -> None:
    job = _FakeQueryJob(destination=_bq_destination())
    bq_client = _FakeQueryBQClient(job)
    hook = _Hook(project_id='proj', location='EU', client=bq_client)
    reader = _make_reader(
        hook, table=None, sql='SELECT 1', read_client=_FakeReadClient()
    )
    reader.cancel()
    with pytest.raises(BigQueryStorageReadError, match='cancelled'):
        reader.open()
    assert bq_client.queries == []
    assert job.result_calls == 0
    reader.close()


def test_reader_cancel_racing_inside_query_cancels_job() -> None:
    job = _FakeQueryJob(destination=_bq_destination())
    bq_client = _FakeQueryBQClient(job)
    hook = _Hook(project_id='proj', location='EU', client=bq_client)
    reader = _make_reader(
        hook, table=None, sql='SELECT 1', read_client=_FakeReadClient()
    )
    bq_client.on_query = lambda *_: reader.cancel()
    with pytest.raises(BigQueryStorageReadError, match='cancelled'):
        reader.open()
    assert job.result_calls == 0
    assert bq_client.cancelled == [('job-1', 'proj', 'EU')]
    reader.close()


def test_reader_ensure_read_client_after_close_raises() -> None:
    client = _FakeReadClient(session=_session(schema=pa.schema([])))
    reader = _make_reader(_hook(project_id='proj'), read_client=client)
    reader.close()
    with pytest.raises(BigQueryStorageReadError, match='closed'):
        reader._ensure_read_client()


# --- Operator validation and execution ------------------------------------


def _direct_arrow_op(**overrides: Any) -> BigQueryToPostgresOperator:
    params: dict[str, Any] = {
        'task_id': 'direct_arrow_task',
        'source_project_dataset_table': 'proj.ds.events',
        'postgres_conn_id': 'pg_dest',
        'destination_table': 'public.events',
        'gcp_conn_id': 'bq_src',
        'transfer_mode': 'direct_arrow',
        'location': 'EU',
        'replace': False,
        'create_if_missing': True,
        'primary_key': ('id',),
        'check_source_exists': False,
        'emit_asset': False,
        'where': 'id > 1',
        'selected_fields': ('id', 'name'),
        'snapshot_time': datetime(2026, 1, 2, 6, 4, 5, tzinfo=UTC),
        'max_stream_count': 3,
        'arrow_compression': 'zstd',
        'copy_format': 'auto',
        'parallel_copy_workers': 2,
        'max_queue_batches': 5,
        'max_queue_bytes': 1_048_576,
        'maximum_bytes_billed': 5_000,
        'job_timeout_ms': 7_000,
        'allow_query_fallback': False,
        'grant_table_privileges': True,
        'lock_timeout': 7,
        'statement_timeout': 11,
        'schema_contract': SchemaContract.compatible(),
    }
    params.update(overrides)
    return BigQueryToPostgresOperator(**params)


def test_operator_direct_arrow_does_not_require_gcs_bucket() -> None:
    op = BigQueryToPostgresOperator(
        task_id='t',
        source_project_dataset_table='proj.ds.t',
        postgres_conn_id='pg',
        destination_table='public.t',
        gcp_conn_id='bq',
        transfer_mode='direct_arrow',
        emit_asset=False,
        check_source_exists=False,
    )
    assert op.gcs_bucket is None
    assert op.transfer_mode == 'direct_arrow'
    assert op.selected_fields == ()


def test_operator_gcs_staging_requires_gcs_bucket() -> None:
    with pytest.raises(ValueError, match='gcs_bucket is required'):
        BigQueryToPostgresOperator(
            task_id='t',
            source_project_dataset_table='proj.ds.t',
            postgres_conn_id='pg',
            destination_table='public.t',
            transfer_mode='gcs_staging',
            emit_asset=False,
        )


def test_operator_rejects_deferrable_direct_arrow() -> None:
    with pytest.raises(
        ValueError,
        match="deferrable=True is not supported when transfer_mode='direct_arrow'",
    ):
        _direct_arrow_op(deferrable=True)


def test_operator_rejects_snapshot_time_with_sql() -> None:
    with pytest.raises(ValueError, match='snapshot_time cannot be used with sql'):
        _direct_arrow_op(source_project_dataset_table=None, sql='SELECT 1')


@pytest.mark.parametrize(
    ('selected_fields', 'match'),
    [
        ('id', 'not str'),
        (['id', ''], 'non-empty strings'),
        (['id', '  '], 'non-empty strings'),
        ([123], 'non-empty strings'),
    ],
)
def test_operator_validates_selected_fields(selected_fields: Any, match: str) -> None:
    with pytest.raises(ValueError, match=match):
        _direct_arrow_op(selected_fields=selected_fields)


@pytest.mark.parametrize(
    ('snapshot_time', 'match'),
    [
        ('2026-01-02T00:00:00Z', 'timezone-aware datetime'),
        (datetime.fromisoformat('2026-01-02T00:00:00'), 'timezone-aware'),
    ],
)
def test_operator_validates_snapshot_time(snapshot_time: Any, match: str) -> None:
    with pytest.raises(ValueError, match=match):
        _direct_arrow_op(snapshot_time=snapshot_time)


@pytest.mark.parametrize(
    ('overrides', 'match'),
    [
        ({'copy_format': 'json'}, 'Unsupported copy_format'),
        ({'arrow_compression': 'gzip'}, 'Unsupported arrow_compression'),
        ({'max_stream_count': -1}, 'max_stream_count'),
        ({'max_stream_count': True}, 'max_stream_count'),
        ({'parallel_copy_workers': 0}, 'parallel_copy_workers'),
        ({'parallel_copy_workers': True}, 'parallel_copy_workers'),
        ({'max_queue_batches': 0}, 'max_queue_batches'),
        ({'max_queue_bytes': 0}, 'max_queue_bytes'),
    ],
)
def test_operator_validates_arrow_options(
    overrides: dict[str, Any], match: str
) -> None:
    with pytest.raises(ValueError, match=match):
        _direct_arrow_op(**overrides)


def test_operator_dry_run_executes_no_remote_calls(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    def _boom(*args: Any, **kwargs: Any) -> Any:
        raise AssertionError('remote call during dry_run')

    monkeypatch.setattr(bigquery_postgres, '_get_bigquery_hook_cls', lambda: _boom)
    monkeypatch.setattr(_bq_storage_read, 'BigQueryStorageArrowReader', _boom)
    monkeypatch.setattr(_pg_copy, 'load_arrow_to_postgres', _boom)
    monkeypatch.setattr(bigquery_postgres.cmn, 'resolve_bq_location', _boom)
    op = _direct_arrow_op(dry_run=True, check_source_exists=True)
    assert op.execute({}) == 'public.events'
    assert op.last_summary is None


def test_operator_execute_direct_arrow_passes_options_and_sets_summary(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    arrow_schema = pa.schema([
        pa.field('id', pa.int64()),
        pa.field('name', pa.string()),
    ])
    hook_calls: list[dict[str, Any]] = []

    class FakeHook:
        def __init__(self, **kwargs: Any) -> None:
            hook_calls.append(kwargs)

    monkeypatch.setattr(bigquery_postgres, '_get_bigquery_hook_cls', lambda: FakeHook)
    instances: list[Any] = []

    class FakeReader:
        def __init__(
            self,
            hook: Any,
            *,
            table: str | None,
            sql: str | None,
            config: BigQueryStorageReadConfig,
            log: Any,
        ) -> None:
            self.hook = hook
            self.table = table
            self.sql = sql
            self.config = config
            self.log = log
            self.open_calls = 0
            self.close_calls = 0
            instances.append(self)

        def open(self) -> pa.Schema:
            self.open_calls += 1
            return arrow_schema

        @property
        def bq_schema(self) -> dict[str, str]:
            assert self.open_calls == 1
            return {'id': 'INT64', 'name': 'STRING'}

        @property
        def schema(self) -> pa.Schema:
            assert self.open_calls == 1
            return arrow_schema

        def close(self) -> None:
            self.close_calls += 1

    monkeypatch.setattr(_bq_storage_read, 'BigQueryStorageArrowReader', FakeReader)
    sentinel = object()
    load_calls: list[tuple[tuple[Any, ...], dict[str, Any]]] = []

    def fake_load(*args: Any, **kwargs: Any) -> object:
        load_calls.append((args, kwargs))
        return sentinel

    monkeypatch.setattr(_pg_copy, 'load_arrow_to_postgres', fake_load)
    op = _direct_arrow_op()
    contract = op.schema_contract
    assert op.execute({}) == 'public.events'
    reader = instances[0]
    assert op.last_summary is sentinel
    assert op._active_arrow_reader is None
    assert reader.open_calls == 1
    assert reader.close_calls == 1
    assert reader.table == 'proj.ds.events'
    assert reader.sql is None
    assert hook_calls == [
        {'gcp_conn_id': 'bq_src', 'use_legacy_sql': False, 'location': 'EU'}
    ]
    cfg = reader.config
    assert (cfg.selected_fields, cfg.row_restriction, cfg.snapshot_time) == (
        ('id', 'name'),
        'id > 1',
        datetime(2026, 1, 2, 6, 4, 5, tzinfo=UTC),
    )
    assert (
        cfg.max_stream_count,
        cfg.arrow_compression,
        cfg.maximum_bytes_billed,
    ) == (3, 'zstd', 5_000)
    assert (
        cfg.max_queue_batches,
        cfg.max_queue_bytes,
        cfg.location,
        cfg.job_timeout_ms,
        cfg.allow_query_fallback,
    ) == (5, 1_048_576, 'EU', 7_000, False)
    assert len(load_calls) == 1
    args, kwargs = load_calls[0]
    assert args[0] == 'pg_dest'
    assert args[1] == 'public.events'
    assert args[2] is reader
    assert isinstance(args[3], modes.LoadAppend)
    assert args[4] == modes.CreateTable(
        False, {}, {'id': 'INT64', 'name': 'STRING'}, ('id',), False
    )
    assert kwargs['schema'] is arrow_schema
    assert kwargs['source_schema'] == {'id': 'INT64', 'name': 'STRING'}
    assert kwargs['copy_format'] == 'auto'
    assert kwargs['parallel_copy_workers'] == 2
    assert kwargs['grant_table_privileges'] is True
    assert kwargs['lock_timeout'] == 7
    assert kwargs['statement_timeout'] == 11
    assert kwargs['schema_contract'] is contract
    assert kwargs['stream_config'] == ArrowTransportConfig(
        max_queue_batches=5, max_queue_bytes=1_048_576
    )


def test_operator_on_kill_cancels_reader_and_bq_job(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    class FailingReader:
        def __init__(self) -> None:
            self.cancel_calls = 0

        def cancel(self) -> None:
            self.cancel_calls += 1
            raise RuntimeError('reader cancel failed')

    cancelled: list[tuple[str, str | None, str | None]] = []
    hook_kwargs: list[dict[str, Any]] = []

    class FakeClient:
        def cancel_job(
            self,
            job_id: str,
            project: str | None = None,
            location: str | None = None,
        ) -> None:
            cancelled.append((job_id, project, location))

    class FakeHook:
        def __init__(self, **kwargs: Any) -> None:
            hook_kwargs.append(kwargs)

        def get_client(self, location: str | None = None) -> FakeClient:
            hook_kwargs.append({'get_client_location': location})
            return FakeClient()

    monkeypatch.setattr(bigquery_postgres, '_get_bigquery_hook_cls', lambda: FakeHook)
    op = _direct_arrow_op()
    reader = FailingReader()
    op._active_arrow_reader = reader
    op._active_bq_job = ('job-123', 'proj-x', 'US')
    op.on_kill()
    assert reader.cancel_calls == 1
    assert cancelled == [('job-123', 'proj-x', 'US')]
    assert hook_kwargs == [
        {'gcp_conn_id': 'bq_src', 'use_legacy_sql': False, 'location': 'US'},
        {'get_client_location': 'US'},
    ]


def test_operator_on_kill_respects_cancel_on_kill_false(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    def _boom(*args: Any, **kwargs: Any) -> Any:
        raise AssertionError('on_kill should be a no-op')

    monkeypatch.setattr(bigquery_postgres, '_get_bigquery_hook_cls', lambda: _boom)

    class Reader:
        def cancel(self) -> None:
            raise AssertionError('reader cancel should be skipped')

    op = _direct_arrow_op(cancel_on_kill=False)
    op._active_arrow_reader = Reader()
    op._active_bq_job = ('job-123', 'proj-x', 'US')
    op.on_kill()


# --- Optional ADBC PostgreSQL ---------------------------------------------


@pytest.mark.parametrize(
    ('arrow_type', 'pg_type', 'expected'),
    [
        (pa.int16(), 'int2', True),
        (pa.int16(), 'int4', False),
        (pa.int32(), 'int8', False),
        (pa.int8(), 'int2', False),
        (pa.float32(), 'float8', False),
        (pa.float64(), 'float8', True),
        (pa.decimal256(76, 38), 'numeric', False),
        (pa.struct([pa.field('a', pa.int64())]), 'jsonb', False),
        (pa.list_(pa.int64()), 'jsonb', False),
        (pa.string(), 'jsonb', False),
        (pa.int64(), 'jsonb', False),
    ],
)
def test_adbc_schema_supported_matrix(
    arrow_type: pa.DataType, pg_type: str, expected: bool
) -> None:
    schema = pa.schema([pa.field('c', arrow_type)])
    assert is_adbc_schema_supported(schema, {'c': pg_type}) is expected


def test_adbc_schema_supported_matches_only_overlapping_columns() -> None:
    schema = pa.schema([
        pa.field('id', pa.int64()),
        pa.field('payload', pa.struct([pa.field('a', pa.int64())])),
    ])
    assert is_adbc_schema_supported(schema, {'id': 'bigint'}) is True
    assert is_adbc_schema_supported(schema, {'other': 'bigint'}) is False


def test_adbc_missing_raises_import_error_on_explicit_adbc(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(_pg_copy, 'is_adbc_postgresql_available', lambda: False)
    batch = _table_batch(1)
    with pytest.raises(ImportError, match='adbc-driver-postgresql'):
        load_arrow_to_postgres(
            _hook(),
            'public.events',
            [batch],
            copy_format='adbc',
            dry_run=True,
        )


def test_adbc_missing_falls_back_cleanly_on_auto(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(_pg_copy, 'is_adbc_postgresql_available', lambda: False)
    batch = _table_batch(1)
    pg_hook = cast('Any', SimpleNamespace(_connection_url='postgresql://u@h/db'))
    chosen = _resolve_copy_format(
        'auto',
        cols=['id', 'name'],
        pg_cols={'id': 'bigint', 'name': 'text'},
        schema=batch.schema,
        parallel_workers=1,
        pg_hook=pg_hook,
    )
    assert chosen == 'csv'


def test_adbc_available_parallel_workers_auto_selects_csv(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(_pg_copy, 'is_adbc_postgresql_available', lambda: True)
    batch = _table_batch(1)
    pg_hook = cast('Any', SimpleNamespace(_connection_url='postgresql://u@h/db'))
    chosen = _resolve_copy_format(
        'auto',
        cols=['id', 'name'],
        pg_cols={'id': 'bigint', 'name': 'text'},
        schema=batch.schema,
        parallel_workers=4,
        pg_hook=pg_hook,
    )
    assert chosen == 'csv'


def test_adbc_available_auto_selects_adbc(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(_pg_copy, 'is_adbc_postgresql_available', lambda: True)
    batch = _table_batch(1)
    pg_hook = cast('Any', SimpleNamespace(_connection_url='postgresql://u@h/db'))
    chosen = _resolve_copy_format(
        'auto',
        cols=['id', 'name'],
        pg_cols={'id': 'bigint', 'name': 'text'},
        schema=batch.schema,
        parallel_workers=1,
        pg_hook=pg_hook,
    )
    assert chosen == 'adbc'


def test_adbc_available_probe_uses_find_spec(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(importlib.util, 'find_spec', lambda name: None)
    assert is_adbc_postgresql_available() is False
    monkeypatch.setattr(importlib.util, 'find_spec', lambda name: object())
    assert is_adbc_postgresql_available() is True


@pytest.mark.parametrize(
    ('attrs', 'expected'),
    [
        ({'_connection_url': 'postgresql+psycopg://u@h/db'}, 'postgresql://u@h/db'),
        (
            {'_connection_url': 'postgresql+psycopg2://u@h/db'},
            'postgresql://u@h/db',
        ),
        ({'_connection_url': 'postgresql://u@h/db'}, 'postgresql://u@h/db'),
        (
            {'_connection_url': 'postgresql+asyncpg://u@h/db'},
            'postgresql+asyncpg://u@h/db',
        ),
        ({'_connection_url': ''}, None),
        ({}, None),
    ],
)
def test_adbc_extract_pg_uri_normalizes_driver_prefixes(
    attrs: dict[str, Any], expected: str | None
) -> None:
    hook = SimpleNamespace(**attrs)
    assert _extract_pg_uri(hook) == expected


def test_adbc_extract_pg_uri_callable_and_fallback() -> None:
    callable_url = SimpleNamespace(
        _connection_url=lambda: 'postgresql+psycopg://u@h/db'
    )
    assert _extract_pg_uri(callable_url) == 'postgresql://u@h/db'
    fallback = SimpleNamespace(
        _connection_url=lambda: None,
        get_uri=lambda: 'postgresql+psycopg2://u@h/db',
    )
    assert _extract_pg_uri(fallback) == 'postgresql://u@h/db'
    no_uri = SimpleNamespace(_connection_url=123, get_uri=None)
    assert _extract_pg_uri(no_uri) is None


def test_adbc_write_batches_ingests_append_via_fake_dbapi(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    schema = pa.schema([pa.field('id', pa.int64()), pa.field('name', pa.string())])
    batch = pa.RecordBatch.from_arrays(
        [pa.array([1, 2, 3], type=pa.int64()), pa.array(['a', 'b', 'c'])], schema=schema
    )
    empty = pa.RecordBatch.from_arrays(
        [pa.array([], type=pa.int64()), pa.array([], type=pa.string())], schema=schema
    )
    hook = SimpleNamespace(
        _connection_url='postgresql+psycopg://user:pw@localhost:5432/analytics'
    )
    uri = _extract_pg_uri(hook)
    assert uri == 'postgresql://user:pw@localhost:5432/analytics'
    log: dict[str, Any] = {}
    dbapi = cast('Any', ModuleType('adbc_driver_postgresql.dbapi'))
    dbapi.connect = lambda dsn: _FakeAdbcConn(dsn, log)
    parent = cast('Any', ModuleType('adbc_driver_postgresql'))
    parent.__path__ = []
    monkeypatch.setitem(sys.modules, 'adbc_driver_postgresql', parent)
    monkeypatch.setitem(sys.modules, 'adbc_driver_postgresql.dbapi', dbapi)
    rows, nbytes = _write_batches_adbc(
        uri,
        'public',
        'events',
        ['id', 'name'],
        iter([batch, empty]),
        schema,
    )
    assert rows == 3
    assert nbytes == int(batch.nbytes)
    assert log['commit'] == 1
    table_name, mode, db_schema_name, projected = log['ingest']
    assert (table_name, mode, db_schema_name) == ('events', 'append', 'public')
    assert len(projected) == 1
    assert projected[0].num_rows == 3
    assert projected[0].column_names == ['id', 'name']


def test_postgres_copy_writer_rejects_adbc_format() -> None:
    with pytest.raises(ValueError, match='supports csv and binary'):
        PostgresArrowCopyWriter(_hook(), 'public.events', copy_format='adbc')


# --- Planner route profiles and readiness ---------------------------------


def _endpoint(
    engine: EngineKind,
    conn_id: str,
    *,
    read_only: bool = False,
    feature_overrides: dict[str, CapabilityState] | None = None,
) -> EffectiveCapabilities:
    return EffectiveCapabilities(
        engine=get_engine_capabilities(engine),
        connector=ConnectorCapabilities(
            conn_id=conn_id,
            engine=engine,
            read_only=read_only,
            feature_overrides=feature_overrides or {},
        ),
    )


def _all_modules(_name: str) -> bool:
    return True


def test_route_cost_profile_fits_size_boundaries() -> None:
    profile = RouteCostProfile(
        route=cast('Any', 'direct_arrow_stream'),
        source_engine=cast('Any', 'bigquery'),
        target_engine=cast('Any', 'postgres'),
        recommended_min_bytes=100,
        recommended_max_bytes=1_000,
        recommended_max_rows=10,
    )
    assert profile.route is TransferRouteKind.DIRECT_ARROW_STREAM
    assert profile.source_engine is EngineKind.BIGQUERY
    assert profile.target_engine is EngineKind.POSTGRES
    assert profile.relative_setup_cost == 1.0
    assert profile.recommended_max_bytes == 1_000
    assert profile.recommended_min_bytes == 100
    assert profile.fits_size() is True
    assert profile.fits_size(estimated_bytes=100) is True
    assert profile.fits_size(estimated_bytes=99) is False
    assert profile.fits_size(estimated_bytes=1_000) is True
    assert profile.fits_size(estimated_bytes=1_001) is False
    assert profile.fits_size(estimated_bytes=500, estimated_rows=10) is True
    assert profile.fits_size(estimated_bytes=500, estimated_rows=11) is False
    assert profile.fits_size(estimated_rows=11) is False
    assert profile.fits_size(estimated_rows=10) is True


def test_route_cost_profile_to_dict_is_json_safe() -> None:
    profile = RouteCostProfile(
        route=TransferRouteKind.DIRECT_ARROW_STREAM,
        source_engine=EngineKind.BIGQUERY,
        target_engine=EngineKind.POSTGRES,
        recommended_min_bytes=0,
        recommended_max_bytes=2 * 1024**3,
        required_modules=('pyarrow', 'psycopg'),
        optional_accelerators=('adbc_driver_postgresql',),
        required_permissions=('bigquery.readSessionUser',),
        supported_copy_formats=('csv', 'binary'),
        notes=('fast path',),
    )
    payload = profile.to_dict()
    assert payload['route'] == 'direct_arrow_stream'
    assert payload['source_engine'] == 'bigquery'
    assert payload['target_engine'] == 'postgres'
    assert payload['required_modules'] == ['pyarrow', 'psycopg']
    assert payload['optional_accelerators'] == ['adbc_driver_postgresql']
    assert payload['notes'] == ['fast path']
    assert json.loads(json.dumps(payload)) == payload
    assert profile.to_dict() == payload


def test_transfer_route_profiles_cover_bigquery_pairs() -> None:
    assert len(TRANSFER_ROUTE_PROFILES) == 4
    assert all(
        isinstance(profile, RouteCostProfile) for profile in TRANSFER_ROUTE_PROFILES
    )
    triples = {
        (profile.route, profile.source_engine, profile.target_engine)
        for profile in TRANSFER_ROUTE_PROFILES
    }
    assert triples == {
        (
            TransferRouteKind.DIRECT_ARROW_STREAM,
            EngineKind.BIGQUERY,
            EngineKind.POSTGRES,
        ),
        (
            TransferRouteKind.STAGED_OBJECT_STORAGE,
            EngineKind.BIGQUERY,
            EngineKind.POSTGRES,
        ),
        (
            TransferRouteKind.DIRECT_ARROW_STREAM,
            EngineKind.BIGQUERY,
            EngineKind.ALLOYDB,
        ),
        (
            TransferRouteKind.STAGED_OBJECT_STORAGE,
            EngineKind.BIGQUERY,
            EngineKind.ALLOYDB,
        ),
    }
    direct = get_transfer_route_profiles(
        'bigquery', 'postgres', route='direct_arrow_stream'
    )
    assert len(direct) == 1
    profile = direct[0]
    assert profile.requires_staging_bucket is False
    assert profile.supports_snapshot_time is True
    assert profile.recommended_min_bytes == 0
    assert profile.recommended_max_bytes == 2 * 1024**3
    assert 'google.cloud.bigquery_storage' in profile.required_modules
    assert 'adbc_driver_postgresql' in profile.optional_accelerators
    assert profile.required_permissions == ('bigquery.readSessionUser',)
    staged = get_transfer_route_profiles(
        EngineKind.BIGQUERY,
        EngineKind.ALLOYDB,
        route=TransferRouteKind.STAGED_OBJECT_STORAGE,
    )
    assert len(staged) == 1
    assert staged[0].requires_staging_bucket is True
    assert staged[0].supports_snapshot_time is False
    assert staged[0].recommended_min_bytes == 256 * 1024**2


def test_get_transfer_route_profiles_filters_by_pair() -> None:
    assert len(get_transfer_route_profiles('BIGQUERY', 'POSTGRES')) == 2
    assert [
        profile.route for profile in get_transfer_route_profiles('bigquery', 'alloydb')
    ] == [
        TransferRouteKind.DIRECT_ARROW_STREAM,
        TransferRouteKind.STAGED_OBJECT_STORAGE,
    ]
    assert get_transfer_route_profiles('bigquery', 'bigquery') == ()
    assert get_transfer_route_profiles('postgres', 'bigquery') == ()
    with pytest.raises(ValueError, match='sqlite'):
        get_transfer_route_profiles('sqlite', 'postgres')


def test_direct_arrow_readiness_eligible_when_all_modules_present() -> None:
    source = _endpoint(EngineKind.BIGQUERY, 'bq_src')
    target = _endpoint(EngineKind.POSTGRES, 'pg_dst')
    readiness = describe_direct_arrow_readiness(
        source, target, module_checker=_all_modules
    )
    assert readiness.eligible is True
    assert readiness.recommended_route is TransferRouteKind.DIRECT_ARROW_STREAM
    assert readiness.profile is not None
    assert readiness.storage_read_available is CapabilityState.SUPPORTED
    assert readiness.adbc_available is CapabilityState.SUPPORTED
    assert readiness.within_recommended_size is True
    assert readiness.reasons == ()


def test_direct_arrow_readiness_separates_storage_read_from_psycopg() -> None:
    source = _endpoint(EngineKind.BIGQUERY, 'bq_src')
    target = _endpoint(EngineKind.POSTGRES, 'pg_dst')

    def checker(name: str) -> bool:
        return name != 'psycopg'

    readiness = describe_direct_arrow_readiness(source, target, module_checker=checker)
    assert readiness.eligible is False
    assert readiness.recommended_route is TransferRouteKind.STAGED_OBJECT_STORAGE
    assert readiness.storage_read_available is CapabilityState.SUPPORTED
    assert readiness.adbc_available is CapabilityState.SUPPORTED
    assert readiness.reasons == ('Missing required module(s): psycopg',)


def test_direct_arrow_readiness_storage_read_missing_module_and_feature() -> None:
    source = _endpoint(EngineKind.BIGQUERY, 'bq_src')
    target = _endpoint(EngineKind.POSTGRES, 'pg_dst')
    missing_storage = describe_direct_arrow_readiness(
        source, target, module_checker=lambda name: name != 'pyarrow'
    )
    assert missing_storage.eligible is False
    assert missing_storage.storage_read_available is CapabilityState.UNSUPPORTED
    assert any('pyarrow' in reason for reason in missing_storage.reasons)
    disabled_source = _endpoint(
        EngineKind.BIGQUERY,
        'bq_src',
        feature_overrides={'direct_arrow_read': CapabilityState.UNSUPPORTED},
    )
    disabled = describe_direct_arrow_readiness(
        disabled_source, target, module_checker=_all_modules
    )
    assert disabled.eligible is False
    assert disabled.storage_read_available is CapabilityState.UNSUPPORTED
    assert disabled.adbc_available is CapabilityState.SUPPORTED
    assert any('direct_arrow_read' in reason for reason in disabled.reasons)


def test_direct_arrow_readiness_unknown_storage_and_read_only_target() -> None:
    unknown_source = _endpoint(
        EngineKind.BIGQUERY,
        'bq_src',
        feature_overrides={'direct_arrow_read': CapabilityState.UNKNOWN},
    )
    target = _endpoint(EngineKind.POSTGRES, 'pg_dst')
    unknown = describe_direct_arrow_readiness(
        unknown_source, target, module_checker=_all_modules
    )
    assert unknown.storage_read_available is CapabilityState.UNKNOWN
    assert unknown.eligible is False
    read_only_target = _endpoint(EngineKind.POSTGRES, 'pg_ro', read_only=True)
    read_only = describe_direct_arrow_readiness(
        _endpoint(EngineKind.BIGQUERY, 'bq_src'),
        read_only_target,
        module_checker=_all_modules,
    )
    assert read_only.eligible is False
    assert 'Target connection is read-only' in read_only.reasons


def test_direct_arrow_readiness_reports_only_out_of_bounds_dimension() -> None:
    source = _endpoint(EngineKind.BIGQUERY, 'bq_src')
    target = _endpoint(EngineKind.POSTGRES, 'pg_dst')
    too_big = describe_direct_arrow_readiness(
        source,
        target,
        estimated_bytes=2 * 1024**3 + 1,
        estimated_rows=10,
        module_checker=_all_modules,
    )
    assert too_big.eligible is False
    assert too_big.within_recommended_size is False
    assert len(too_big.reasons) == 1
    assert 'estimated_bytes=2147483649' in too_big.reasons[0]
    assert 'estimated_rows' not in too_big.reasons[0]
    rows_ok = describe_direct_arrow_readiness(
        source,
        target,
        estimated_bytes=1024,
        estimated_rows=10**12,
        module_checker=_all_modules,
    )
    assert rows_ok.eligible is True
    assert rows_ok.within_recommended_size is True
    assert rows_ok.reasons == ()


def test_direct_arrow_readiness_to_dict_is_json_safe() -> None:
    profile = RouteCostProfile(
        route=TransferRouteKind.DIRECT_ARROW_STREAM,
        source_engine=EngineKind.BIGQUERY,
        target_engine=EngineKind.POSTGRES,
        recommended_max_rows=100,
    )
    assert profile.fits_size(estimated_rows=101) is False
    assert profile.fits_size(estimated_rows=100) is True
    assert profile.fits_size(estimated_bytes=0, estimated_rows=100) is True
    readiness = DirectArrowReadiness(
        eligible=True,
        profile=profile,
        storage_read_available=cast('Any', 'supported'),
        adbc_available=cast('Any', 'unsupported'),
        within_recommended_size=True,
        recommended_route=cast('Any', 'direct_arrow_stream'),
        reasons=cast('Any', ['ok']),
    )
    assert readiness.storage_read_available is CapabilityState.SUPPORTED
    assert readiness.adbc_available is CapabilityState.UNSUPPORTED
    assert readiness.reasons == ('ok',)
    payload = readiness.to_dict()
    assert payload['eligible'] is True
    assert payload['recommended_route'] == 'direct_arrow_stream'
    assert payload['profile'] == profile.to_dict()
    assert payload['storage_read_available'] == 'supported'
    assert payload['adbc_available'] == 'unsupported'
    assert payload['within_recommended_size'] is True
    assert payload['reasons'] == ['ok']
    assert json.loads(json.dumps(payload)) == payload


# --- Lazy exports ----------------------------------------------------------


def test_transfers_package_does_not_eagerly_import_heavy_modules() -> None:
    repo_src = Path(__file__).resolve().parents[1] / 'src'
    env = dict(os.environ)
    env['PYTHONPATH'] = str(repo_src) + os.pathsep + env.get('PYTHONPATH', '')
    code = '\n'.join([
        'import json, sys',
        'import airsql.transfers',
        'names = (',
        "    'pyarrow',",
        "    'psycopg',",
        "    'pandas',",
        "    'google.cloud.bigquery_storage',",
        "    'adbc_driver_postgresql',",
        ')',
        'print(json.dumps([name for name in names if name in sys.modules]))',
    ])
    result = subprocess.run(  # noqa: S603
        [sys.executable, '-c', code],
        capture_output=True,
        text=True,
        env=env,
        timeout=60,
        check=False,
    )
    assert result.returncode == 0, result.stderr
    loaded = json.loads(result.stdout.strip().splitlines()[-1])
    assert loaded == []
