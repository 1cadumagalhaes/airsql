"""Live-cloud-gated BigQuery & GCS release qualification suite (issue #74).

Every test in this module requires live GCP credentials and target resources
and skips cleanly with an ``UNVERIFIED_LIVE_CLOUD`` diagnostic reason when they
are absent. Live-cloud success is never faked.
"""

from __future__ import annotations

import json
import os
import uuid
from dataclasses import dataclass
from pathlib import Path
from types import SimpleNamespace
from typing import TYPE_CHECKING, Any, cast

import pytest
from google.cloud import bigquery as bq
from google.cloud import storage
from google.cloud.storage.fileio import BlobWriter

from airsql import modes
from airsql._recovery import (
    TaskStateCheckpointStore,
    build_deterministic_job_id,
    extract_task_identity,
    reconcile_external_job,
)
from airsql.backends.bigquery import BigQueryBackend
from airsql.staging import (
    StagedCheckFailedError,
    StagedValidationConfig,
    execute_staged_replace,
    pre_publish_check,
)
from airsql.table import Table
from airsql.transfers import _common as cmn
from airsql.transfers import _pg_copy
from airsql.transfers._pg_copy import _open_gcs

if TYPE_CHECKING:
    from airsql._recovery import ExternalJobState

pytestmark = pytest.mark.integration

LIVE_CLOUD_REQUIRED_ENV_VARS: tuple[str, ...] = (
    'GOOGLE_APPLICATION_CREDENTIALS',
    'AIRSQL_QUAL_LIVE_GCP',
    'AIRSQL_QUAL_GCP_PROJECT',
    'GOOGLE_CLOUD_PROJECT',
    'AIRSQL_QUAL_BQ_DATASET',
    'AIRSQL_QUAL_GCS_BUCKET',
)

UNVERIFIED_LIVE_CLOUD_COMBINATIONS: tuple[dict[str, Any], ...] = (
    {
        'name': 'BigQuery',
        'status': 'UNVERIFIED_LIVE_CLOUD',
        'required_env_vars': (
            'GOOGLE_APPLICATION_CREDENTIALS (or AIRSQL_QUAL_LIVE_GCP=1)',
            'AIRSQL_QUAL_GCP_PROJECT (or GOOGLE_CLOUD_PROJECT)',
            'AIRSQL_QUAL_BQ_DATASET',
        ),
        'offline_or_local_coverage': (
            'tests/test_release_qualification.py, tests/test_backends.py, '
            'tests/test_bigquery_deferrable.py, tests/test_staged_validation.py'
        ),
    },
    {
        'name': 'GCS',
        'status': 'UNVERIFIED_LIVE_CLOUD',
        'required_env_vars': (
            'GOOGLE_APPLICATION_CREDENTIALS (or AIRSQL_QUAL_LIVE_GCP=1)',
            'AIRSQL_QUAL_GCP_PROJECT (or GOOGLE_CLOUD_PROJECT)',
            'AIRSQL_QUAL_GCS_BUCKET',
        ),
        'offline_or_local_coverage': (
            'tests/test_release_qualification.py, tests/test_postgres_gcs.py, '
            'tests/integration/test_postgres_export.py, '
            'tests/integration/test_gcs_postgres_import.py'
        ),
    },
    {
        'name': 'BigQuery EXTERNAL_QUERY',
        'status': 'UNVERIFIED_LIVE_CLOUD',
        'required_env_vars': (
            'GOOGLE_APPLICATION_CREDENTIALS (or AIRSQL_QUAL_LIVE_GCP=1)',
            'AIRSQL_QUAL_GCP_PROJECT (or GOOGLE_CLOUD_PROJECT)',
            'AIRSQL_QUAL_BQ_DATASET',
            'AIRSQL_QUAL_BQ_CONNECTION_ID',
        ),
        'offline_or_local_coverage': (
            'tests/test_bigquery_federation.py, tests/test_dialect_pushdown.py'
        ),
    },
    {
        'name': 'AlloyDB FDW',
        'status': 'UNVERIFIED_LIVE_CLOUD',
        'required_env_vars': (
            'AIRSQL_QUAL_ALLOYDB_DSN',
            'GOOGLE_APPLICATION_CREDENTIALS (or AIRSQL_QUAL_LIVE_GCP=1)',
        ),
        'offline_or_local_coverage': 'tests/test_alloydb_fdw.py',
    },
    {
        'name': 'BigQuery External/BigLake tables',
        'status': 'UNVERIFIED_LIVE_CLOUD',
        'required_env_vars': (
            'GOOGLE_APPLICATION_CREDENTIALS (or AIRSQL_QUAL_LIVE_GCP=1)',
            'AIRSQL_QUAL_GCP_PROJECT (or GOOGLE_CLOUD_PROJECT)',
            'AIRSQL_QUAL_BQ_DATASET',
            'AIRSQL_QUAL_GCS_BUCKET',
        ),
        'offline_or_local_coverage': 'tests/test_bigquery_external_tables.py',
    },
    {
        'name': 'BigQuery Storage Read API',
        'status': 'UNVERIFIED_LIVE_CLOUD',
        'required_env_vars': (
            'GOOGLE_APPLICATION_CREDENTIALS (or AIRSQL_QUAL_LIVE_GCP=1)',
            'AIRSQL_QUAL_GCP_PROJECT (or GOOGLE_CLOUD_PROJECT)',
            'AIRSQL_QUAL_BQ_DATASET',
        ),
        'offline_or_local_coverage': 'tests/test_arrow_streaming.py',
    },
    {
        'name': 'Trino',
        'status': 'UNVERIFIED_LIVE_CLOUD',
        'required_env_vars': ('AIRSQL_QUAL_TRINO_HOST',),
        'offline_or_local_coverage': (
            'tests/test_trino_backend.py, tests/test_trino_federation.py'
        ),
    },
)


def get_live_gcp_skip_reason() -> str | None:
    """Return an UNVERIFIED_LIVE_CLOUD reason when live GCP config is incomplete."""
    missing: list[str] = []
    creds_path = os.environ.get('GOOGLE_APPLICATION_CREDENTIALS', '').strip()
    live_flag = os.environ.get('AIRSQL_QUAL_LIVE_GCP', '').strip() == '1'
    if creds_path:
        if not Path(creds_path).is_file():
            missing.append(
                f'GOOGLE_APPLICATION_CREDENTIALS file not found ({creds_path})'
            )
    elif not live_flag:
        missing.append('GOOGLE_APPLICATION_CREDENTIALS (or AIRSQL_QUAL_LIVE_GCP=1)')

    project = (
        os.environ.get('AIRSQL_QUAL_GCP_PROJECT', '').strip()
        or os.environ.get('GOOGLE_CLOUD_PROJECT', '').strip()
    )
    if not project:
        missing.append('AIRSQL_QUAL_GCP_PROJECT (or GOOGLE_CLOUD_PROJECT)')
    if not os.environ.get('AIRSQL_QUAL_BQ_DATASET', '').strip():
        missing.append('AIRSQL_QUAL_BQ_DATASET')
    if not os.environ.get('AIRSQL_QUAL_GCS_BUCKET', '').strip():
        missing.append('AIRSQL_QUAL_GCS_BUCKET')

    if missing:
        return (
            'UNVERIFIED_LIVE_CLOUD: missing live GCP configuration '
            f'({", ".join(missing)})'
        )
    return None


@dataclass(frozen=True, slots=True)
class LiveGCPConfig:
    """Validated live GCP configuration for release qualification tests."""

    project: str
    dataset: str
    bucket: str
    location: str


@pytest.fixture
def live_gcp_config() -> LiveGCPConfig:
    """Skip unless valid live GCP configuration is explicitly provided."""
    reason = get_live_gcp_skip_reason()
    if reason is not None:
        pytest.skip(reason)
    project = (
        os.environ.get('AIRSQL_QUAL_GCP_PROJECT', '').strip()
        or os.environ.get('GOOGLE_CLOUD_PROJECT', '').strip()
    )
    dataset = os.environ['AIRSQL_QUAL_BQ_DATASET'].strip()
    bucket = os.environ['AIRSQL_QUAL_GCS_BUCKET'].strip()
    location = os.environ.get('AIRSQL_QUAL_BQ_LOCATION', 'US').strip() or 'US'
    return LiveGCPConfig(
        project=project,
        dataset=dataset,
        bucket=bucket,
        location=location,
    )


class _LiveGCSHook:
    """Minimal GCSHook-compatible wrapper over a real google.cloud.storage.Client."""

    def __init__(self, client: storage.Client) -> None:
        self._client = client

    def get_conn(self) -> storage.Client:
        return self._client


class _LiveBQHook:
    """Minimal BigQueryHook-compatible wrapper over a real google.cloud.bigquery.Client."""

    def __init__(self, client: bq.Client, *, location: str) -> None:
        self._client = client
        self.project_id = client.project
        self.location = location

    def get_client(
        self, project_id: str | None = None, location: str | None = None
    ) -> bq.Client:
        _ = (project_id, location)
        return self._client


class _MemStore:
    """In-memory task_state_store for live deterministic job ID recovery checks."""

    def __init__(self) -> None:
        self.data: dict[str, Any] = {}

    def get(self, key: str, default: Any = None) -> Any:
        return self.data.get(key, default)

    def set(self, key: str, value: Any, **_kwargs: Any) -> None:
        self.data[key] = value


class _LiveBQReconcileAdapter:
    """ExternalJobAdapter backed by a live BigQueryBackend and Client."""

    def __init__(
        self,
        backend: BigQueryBackend,
        client: bq.Client,
        *,
        sql: str,
        location: str,
    ) -> None:
        self._backend = backend
        self._client = client
        self._sql = sql
        self._location = location

    def lookup(
        self, job_id: str, project_id: str | None, location: str | None
    ) -> tuple[ExternalJobState, Any]:
        return self._backend.inspect_job_state(
            job_id, project_id=project_id, location=location
        )

    def submit(
        self, job_id: str | None
    ) -> tuple[str, bq.QueryJob, str | None, str | None]:
        cfg = bq.QueryJobConfig(use_legacy_sql=False)
        job = self._client.query(
            self._sql,
            job_config=cfg,
            location=self._location,
            job_id=job_id,
        )
        return (
            str(job.job_id),
            job,
            self._client.project,
            self._location,
        )

    def extract_state(self, job: bq.QueryJob) -> ExternalJobState:
        return cmn.classify_bq_job_state(job)

    def is_conflict(self, exc: Exception) -> bool:
        from google.api_core.exceptions import Conflict  # noqa: PLC0415

        return isinstance(exc, Conflict)


def _qual_bq_schema() -> list[dict[str, str]]:
    specs = [
        cmn.PgColumnSpec('id', 20, 'int8', None, 'b'),
        cmn.PgColumnSpec('label', 25, 'text', None, 'b'),
        cmn.PgColumnSpec('created_ts', 1114, 'timestamp', None, 'b'),
        cmn.PgColumnSpec('seen_tstz', 1184, 'timestamptz', None, 'b'),
        cmn.PgColumnSpec('amount', 1700, 'numeric', None, 'b'),
        cmn.PgColumnSpec('active', 16, 'bool', None, 'b'),
    ]
    return cmn.build_bq_schema(specs)


def _verify_live_empty_and_merge(
    client: bq.Client,
    backend: BigQueryBackend,
    cfg: LiveGCPConfig,
    run_uuid: str,
    created_tables: list[str],
) -> None:
    empty_tid = f'{cfg.project}.{cfg.dataset}.qual_empty_{run_uuid}'
    created_tables.append(empty_tid)
    schema = [bq.SchemaField.from_api_repr(f) for f in _qual_bq_schema()]
    client.create_table(bq.Table(empty_tid, schema=schema), exists_ok=False)
    loaded_empty = client.get_table(empty_tid)
    assert loaded_empty.num_rows == 0

    merge_tid = f'{cfg.project}.{cfg.dataset}.qual_merge_{run_uuid}'
    created_tables.append(merge_tid)
    merge_tbl = Table(
        conn_id='bigquery_live',
        table_name=merge_tid,
        location=cfg.location,
        db_type='bigquery',
    )
    backend.execute_sql_to_table(
        "SELECT 1 AS id, 'initial' AS label UNION ALL SELECT 2 AS id, 'keep' AS label",
        merge_tbl,
        modes.Replace(truncate=True),
    )
    backend.execute_sql_to_table(
        "SELECT 1 AS id, 'updated' AS label UNION ALL SELECT 3 AS id, 'new' AS label",
        merge_tbl,
        modes.Merge(conflict_columns=('id',)),
    )
    rows = backend.read_records(
        f'SELECT id, label FROM `{merge_tid}` ORDER BY id',  # noqa: S608
    )
    assert rows == [
        {'id': 1, 'label': 'updated'},
        {'id': 2, 'label': 'keep'},
        {'id': 3, 'label': 'new'},
    ]


def _verify_live_staged_replace_and_recovery(
    client: bq.Client,
    backend: BigQueryBackend,
    cfg: LiveGCPConfig,
    run_uuid: str,
    created_tables: list[str],
) -> None:
    staged_tid = f'{cfg.project}.{cfg.dataset}.qual_staged_{run_uuid}'
    created_tables.append(staged_tid)
    target = Table(
        conn_id='bigquery_live',
        table_name=staged_tid,
        location=cfg.location,
        db_type='bigquery',
    )
    backend.execute_sql_to_table(
        'SELECT 10 AS id', target, modes.Replace(truncate=True)
    )

    with pytest.raises(StagedCheckFailedError):
        execute_staged_replace(
            src_backend=backend,
            dst_backend=backend,
            sql='SELECT 99 AS id',
            target=target,
            mode=modes.Replace(),
            config=StagedValidationConfig(
                pre_publish_checks=(
                    pre_publish_check(
                        name='fail_on_purpose',
                        sql=f'SELECT COUNT(*) > 5 FROM `{staged_tid}`',  # noqa: S608
                    ),
                )
            ),
        )
    assert backend.read_scalar(f'SELECT id FROM `{staged_tid}`') == 10  # noqa: S608

    res = execute_staged_replace(
        src_backend=backend,
        dst_backend=backend,
        sql='SELECT 20 AS id UNION ALL SELECT 21 AS id',
        target=target,
        mode=modes.Replace(),
        config=StagedValidationConfig(
            pre_publish_checks=(
                pre_publish_check(
                    name='expect_two',
                    sql=f'SELECT COUNT(*) = 2 FROM `{staged_tid}`',  # noqa: S608
                ),
            )
        ),
    )
    assert res.promoted is True
    assert res.cleaned_up is True
    assert backend.read_scalar(f'SELECT COUNT(*) FROM `{staged_tid}`') == 2  # noqa: S608

    store = _MemStore()
    ctx = {
        'task_state_store': store,
        'ti': SimpleNamespace(
            dag_id=f'qual_dag_{run_uuid}',
            run_id='qual_run',
            task_id='qual_task',
            map_index=-1,
            try_number=1,
        ),
    }
    ident = extract_task_identity(ctx)
    assert ident is not None
    fp = f'qual_fp_{run_uuid}'
    det_id = build_deterministic_job_id(ident, operation='query', fingerprint=fp)
    adapter = _LiveBQReconcileAdapter(
        backend, client, sql='SELECT 1 AS ok', location=cfg.location
    )
    first = reconcile_external_job(
        _build_reconcile_req(ctx, ident, cfg, fp),
        adapter,
    )
    assert first.checkpoint.job_id == det_id
    first.job.result(timeout=60)

    second = reconcile_external_job(
        _build_reconcile_req(ctx, ident, cfg, fp),
        adapter,
    )
    assert second.reattached is True
    assert second.checkpoint.job_id == det_id


def _build_reconcile_req(
    ctx: dict[str, Any],
    ident: Any,
    cfg: LiveGCPConfig,
    fp: str,
) -> Any:
    from airsql._recovery import ReconciliationRequest  # noqa: PLC0415

    return ReconciliationRequest(
        store=TaskStateCheckpointStore(ctx),
        identity=ident,
        backend='bigquery',
        operation='query',
        fingerprint=fp,
        project_id=cfg.project,
        location=cfg.location,
    )


class TestLiveGCPReleaseQualification:
    """Live GCP tests gated on explicit environment configuration."""

    def test_live_gcs_direct_blobwriter_streaming_generation_and_cleanup(
        self,
        live_gcp_config: LiveGCPConfig,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        client = storage.Client(project=live_gcp_config.project)
        hook = _LiveGCSHook(client)
        obj_name = f'airsql-qual/{uuid.uuid4().hex}/stream.csv'
        receipt: dict[str, object] = {}

        monkeypatch.setattr(
            _pg_copy,
            'tempfile',
            SimpleNamespace(
                NamedTemporaryFile=lambda **kw: pytest.fail(
                    'Live streaming upload must not touch local temp files'
                ),
                mkstemp=lambda **kw: pytest.fail(
                    'Live streaming upload must not call mkstemp'
                ),
            ),
        )

        payload = ('id,label\n1,"São Paulo — café ☕"\n2,"東京🚀データ"\n').encode()
        try:
            with _open_gcs(
                cast('Any', hook),
                live_gcp_config.bucket,
                obj_name,
                'wb',
                'text/csv',
                vt=False,
                create_only=True,
                receipt=receipt,
            ) as writer:
                assert isinstance(writer, BlobWriter)
                writer.write(payload)

            assert obj_name in receipt
            assert receipt[obj_name] is not None
            blob = client.bucket(live_gcp_config.bucket).get_blob(obj_name)
            assert blob is not None
            assert blob.download_as_bytes() == payload
        finally:
            if receipt:
                cmn.cleanup_gcs_owned(
                    cast('Any', hook), live_gcp_config.bucket, receipt
                )
            else:
                blob = client.bucket(live_gcp_config.bucket).get_blob(obj_name)
                if blob is not None:
                    blob.delete()
            assert client.bucket(live_gcp_config.bucket).get_blob(obj_name) is None

    def test_live_bigquery_schema_unicode_empty_merge_staging_and_recovery(
        self,
        live_gcp_config: LiveGCPConfig,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        run_uuid = uuid.uuid4().hex[:12]
        bq_client = bq.Client(
            project=live_gcp_config.project, location=live_gcp_config.location
        )
        gcs_client = storage.Client(project=live_gcp_config.project)
        gcs_hook = _LiveGCSHook(gcs_client)
        backend = BigQueryBackend('bigquery_live', location=live_gcp_config.location)
        monkeypatch.setattr(
            backend,
            '_get_hook',
            lambda: _LiveBQHook(bq_client, location=live_gcp_config.location),
        )

        created_tables: list[str] = []
        gcs_receipt: dict[str, object] = {}
        obj_name = f'airsql-qual/{run_uuid}/unicode_types.jsonl'
        main_tid = (
            f'{live_gcp_config.project}.{live_gcp_config.dataset}.qual_main_{run_uuid}'
        )
        created_tables.append(main_tid)

        try:
            schema_dicts = _qual_bq_schema()
            assert {f['name']: f['type'] for f in schema_dicts}['id'] == 'INTEGER'
            assert {f['name']: f['type'] for f in schema_dicts}[
                'created_ts'
            ] == 'TIMESTAMP'
            bq_schema = [bq.SchemaField.from_api_repr(f) for f in schema_dicts]
            rows_jsonl = '\n'.join(
                json.dumps(row, ensure_ascii=False)
                for row in (
                    {
                        'id': 1,
                        'label': 'São Paulo — café ☕',
                        'created_ts': '2024-02-29T23:59:59.123456',
                        'seen_tstz': '2026-03-15T10:30:00.000001-03:00',
                        'amount': '12.34',
                        'active': True,
                    },
                    {
                        'id': 2,
                        'label': '東京🚀データ',
                        'created_ts': '1970-01-01T00:00:00',
                        'seen_tstz': '1970-01-01T00:00:00+00:00',
                        'amount': '0.01',
                        'active': False,
                    },
                )
            )
            with _open_gcs(
                cast('Any', gcs_hook),
                live_gcp_config.bucket,
                obj_name,
                'wb',
                'application/x-ndjson',
                vt=False,
                create_only=True,
                receipt=gcs_receipt,
            ) as writer:
                writer.write((rows_jsonl + '\n').encode('utf-8'))

            load_cfg = bq.LoadJobConfig(
                source_format=bq.SourceFormat.NEWLINE_DELIMITED_JSON,
                schema=bq_schema,
                write_disposition='WRITE_TRUNCATE',
                create_disposition='CREATE_IF_NEEDED',
            )
            load_job = bq_client.load_table_from_uri(
                f'gs://{live_gcp_config.bucket}/{obj_name}',
                main_tid,
                job_config=load_cfg,
                location=live_gcp_config.location,
            )
            load_job.result(timeout=120)
            loaded = backend.read_records(
                f'SELECT id, label FROM `{main_tid}` ORDER BY id'  # noqa: S608
            )
            assert loaded == [
                {'id': 1, 'label': 'São Paulo — café ☕'},
                {'id': 2, 'label': '東京🚀データ'},
            ]

            _verify_live_empty_and_merge(
                bq_client, backend, live_gcp_config, run_uuid, created_tables
            )
            _verify_live_staged_replace_and_recovery(
                bq_client, backend, live_gcp_config, run_uuid, created_tables
            )
        finally:
            if gcs_receipt:
                cmn.cleanup_gcs_owned(
                    cast('Any', gcs_hook), live_gcp_config.bucket, gcs_receipt
                )
            for tid in created_tables:
                bq_client.delete_table(tid, not_found_ok=True)
