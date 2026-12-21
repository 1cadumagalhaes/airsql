"""Offline release qualification suite for AirSQL 1.0.0rc1 (issue #74).

Exercises every contract verified prior to 1.0.0rc1 in deterministic offline
mode (``pytest -m "not integration"``):
1. Exhaustive ``PG_TO_BQ_TYPE_MAP`` & ``build_bq_schema`` BigQuery API contracts.
2. Named-column append & default handling in ``PostgresBackend`` and
   ``BigQueryBackend``.
3. Multibyte UTF-8 Unicode & microsecond/timezone/leap-day/epoch timestamps.
4. Empty loads across ``PostgresToBigQueryOperator``,
   ``BigQueryToPostgresOperator``, and ``PostgresToGCSOperator``.
5. Merge / Upsert SQL & conflict-column contracts.
6. Staged replace pre-publish validation, promotion, rollback, and stale
   approval rejection on ``BigQueryBackend``.
7. Direct zero-temp-file ``BlobWriter`` streaming, post-close ``blob.reload()``
   generation capture, and generation-matched GCS cleanup.
8. Recovery, worker crash/``on_kill``, plan mismatch rejection, and composite
   transfer retry idempotency preserving foreign GCS objects.
"""

from __future__ import annotations

import csv
import io
import json
from datetime import UTC, datetime, timedelta, timezone
from types import SimpleNamespace
from typing import TYPE_CHECKING, Any, cast

import pytest
from google.api_core.exceptions import PreconditionFailed
from google.cloud import bigquery as bq
from google.cloud.storage import Client as GCSClient
from google.cloud.storage.fileio import BlobWriter

import airsql._recovery as recovery
import airsql.transfers.bigquery_ops as bq_ops
from airsql import modes
from airsql._recovery import (
    RecoveryPlanMismatchError,
    TaskStateCheckpointStore,
    build_deterministic_job_id,
    extract_task_identity,
    reconcile_external_job,
)
from airsql.backends.bigquery import BigQueryBackend
from airsql.backends.postgres import PostgresBackend
from airsql.planner.fingerprint import (
    ExecutionPlanSpec,
    PlanComponent,
    StaleApprovalError,
    create_approval_token,
    fingerprint_execution_plan,
)
from airsql.schema import SchemaContract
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
from airsql.transfers.bigquery_ops import BigQueryLoadRecordsOperator
from airsql.transfers.bigquery_postgres import BigQueryToPostgresOperator
from airsql.transfers.postgres_bigquery import PostgresToBigQueryOperator
from airsql.transfers.postgres_gcs import PostgresToGCSOperator
from tests.conftest import (
    FakeBigQueryHook,
    FakeBQClient,
    FakeBQJob,
    FakeGCSHook,
    FakePGConn,
    FakePostgresHook,
)
from tests.test_composite_transfer_deferrable import (
    CompositeBQClient,
    CrashStore,
    GenGCSHook,
    GenGCSStore,
    SimulatedCrash,
    _decode_checkpoint,
    _drain,
    _install_fake_pg_export,
    _patch_bq,
    _patch_gcs,
    _patch_sensor,
    _pg_to_bq_op,
    _seed_bq_source,
    _start_defer,
)
from tests.test_composite_transfer_deferrable import (
    _context as _composite_context,
)
from tests.test_job_recovery import (
    FakeAdapter,
    FakeExternalBackend,
    FakeTI,
    RichStore,
)

if TYPE_CHECKING:
    from collections.abc import Callable


# Types accepted by the BigQuery API in table/load schema definitions.
# BIGINT is deliberately excluded: BigQuery rejects it with
# "Invalid value for type: BIGINT".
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

_UNICODE_PAYLOADS: tuple[str, ...] = (
    'São Paulo — café ☕',
    '東京🚀データ',
    'Ñoño naïve résumé',
    '👨\u200d👩\u200d👧\u200d👦🎉',
    'O\'Reilly, "quoted"\nline2',
    'NULL',
)

_SAO_PAULO_TZ = timezone(timedelta(hours=-3))
_TIMESTAMP_CASES: tuple[tuple[str, datetime, str], ...] = (
    (
        'utc_micro_123456',
        datetime(2026, 6, 15, 14, 22, 33, 123456, tzinfo=UTC),
        '2026-06-15T14:22:33.123456+00:00',
    ),
    (
        'non_utc_micro_000001',
        datetime(2026, 3, 15, 10, 30, 0, 1, tzinfo=_SAO_PAULO_TZ),
        '2026-03-15T10:30:00.000001-03:00',
    ),
    (
        'naive_micro_123456',
        datetime(2026, 1, 1, 0, 0, 0, 123456),  # noqa: DTZ001
        '2026-01-01T00:00:00.123456',
    ),
    (
        'leap_day',
        datetime(2024, 2, 29, 23, 59, 59, 123456, tzinfo=UTC),
        '2024-02-29T23:59:59.123456+00:00',
    ),
    (
        'unix_epoch',
        datetime(1970, 1, 1, 0, 0, 0, tzinfo=UTC),
        '1970-01-01T00:00:00+00:00',
    ),
)


def _make_bq_schema_client() -> FakeBQClient:
    return FakeBQClient(project='proj')


class _QualStagedBQClient(FakeBQClient):
    """Fake BQ client supporting staged materialize, check, copy, and drop."""

    def __init__(self, project: str = 'test-project') -> None:
        super().__init__(project=project)
        self.copy_configs: list[Any] = []
        self.check_handler: Callable[[str], list[tuple[Any, ...]]] | None = None

    def query(
        self,
        sql: str,
        job_config: Any = None,
        location: str | None = None,
        project: str | None = None,
    ) -> FakeBQJob:
        _ = project
        self.queries.append((sql, job_config, location))
        dest = getattr(job_config, 'destination', None)
        if dest is not None:
            dest_key = str(dest)
            tbl = bq.Table(dest_key, schema=self.default_schema or None)
            tbl._properties['numRows'] = str(len(self.default_rows))
            tbl._properties['etag'] = 'cand-etag-1'
            self.tables[dest_key] = tbl
            return FakeBQJob(
                total_bytes_processed=512,
                num_dml_affected_rows=len(self.default_rows),
            )
        if self.check_handler is not None:
            return FakeBQJob(
                rows=self.check_handler(sql),
                schema=[bq.SchemaField('ok', 'BOOL')],
            )
        return FakeBQJob(
            rows=self.default_rows,
            df=self.default_df,
            schema=self.default_schema,
        )

    def copy_table(
        self,
        sources: Any,
        destination: Any,
        job_config: Any = None,
        location: str | None = None,
    ) -> FakeBQJob:
        self.copy_configs.append(job_config)
        return super().copy_table(
            sources, destination, job_config=job_config, location=location
        )


# ---------------------------------------------------------------------------
# 1. Exhaustive PG_TO_BQ_TYPE_MAP & build_bq_schema contract
# ---------------------------------------------------------------------------


class TestReleaseQualificationSchemaMapping:
    """Verify PG_TO_BQ_TYPE_MAP and build_bq_schema BigQuery API contracts."""

    def test_every_pg_to_bq_entry_is_valid_and_never_bigint(self) -> None:
        assert cmn.PG_TO_BQ_TYPE_MAP
        for pg_type, bq_type in cmn.PG_TO_BQ_TYPE_MAP.items():
            assert bq_type in _BQ_VALID_SCHEMA_TYPES, (
                f'{pg_type!r} mapped to invalid BigQuery type {bq_type!r}'
            )
            assert bq_type != 'BIGINT'

        specs = [
            cmn.PgColumnSpec(f'col_{idx}', idx + 1, pg_type, None, 'b')
            for idx, pg_type in enumerate(cmn.PG_TO_BQ_TYPE_MAP)
        ]
        for normalize in (False, True):
            schema = cmn.build_bq_schema(specs, normalize_types=normalize)
            assert len(schema) == len(specs)
            for field in schema:
                assert field['type'] in _BQ_VALID_SCHEMA_TYPES
                parsed = bq.SchemaField.from_api_repr(field)
                assert parsed.field_type == field['type']

    def test_1edd245_regressions_and_type_variants(self) -> None:
        specs = [
            cmn.PgColumnSpec('id_int8', 20, 'int8', None, 'b'),
            cmn.PgColumnSpec('id_bigint', 20, 'bigint', None, 'b'),
            cmn.PgColumnSpec('ts', 1114, 'timestamp', None, 'b'),
            cmn.PgColumnSpec('tstz', 1184, 'timestamptz', None, 'b'),
            cmn.PgColumnSpec('amt_num', 1700, 'numeric', None, 'b'),
            cmn.PgColumnSpec('amt_dec', 1700, 'decimal', None, 'b'),
            cmn.PgColumnSpec('raw_json', 114, 'json', None, 'b'),
            cmn.PgColumnSpec('raw_jsonb', 3802, 'jsonb', None, 'b'),
            cmn.PgColumnSpec('blob', 17, 'bytea', None, 'b'),
            cmn.PgColumnSpec('uid', 2950, 'uuid', None, 'b'),
            cmn.PgColumnSpec('ip_inet', 869, 'inet', None, 'b'),
            cmn.PgColumnSpec('ip_cidr', 650, 'cidr', None, 'b'),
            cmn.PgColumnSpec('mac', 829, 'macaddr', None, 'b'),
            cmn.PgColumnSpec('tags', 1009, '_text', elem_typname='text', typtype='b'),
            cmn.PgColumnSpec('custom', 99999, 'citext_custom', None, 'b'),
        ]

        standard = {f['name']: f for f in cmn.build_bq_schema(specs)}
        assert standard['id_int8'] == {
            'name': 'id_int8',
            'type': 'INTEGER',
            'mode': 'NULLABLE',
        }
        assert standard['id_bigint']['type'] == 'INTEGER'
        assert standard['ts']['type'] == 'TIMESTAMP'
        assert standard['tstz']['type'] == 'TIMESTAMP'
        assert standard['amt_num']['type'] == 'NUMERIC'
        assert standard['amt_dec']['type'] == 'NUMERIC'
        assert standard['raw_json']['type'] == 'JSON'
        assert standard['raw_jsonb']['type'] == 'JSON'
        assert standard['blob']['type'] == 'BYTES'
        assert standard['uid']['type'] == 'STRING'
        assert standard['ip_inet']['type'] == 'STRING'
        assert standard['ip_cidr']['type'] == 'STRING'
        assert standard['mac']['type'] == 'STRING'
        assert standard['tags'] == {
            'name': 'tags',
            'type': 'STRING',
            'mode': 'REPEATED',
        }
        assert standard['custom']['type'] == 'STRING'

        normalized = {
            f['name']: f for f in cmn.build_bq_schema(specs, normalize_types=True)
        }
        assert normalized['ts']['type'] == 'TIMESTAMP'
        assert normalized['tstz']['type'] == 'TIMESTAMP'
        assert normalized['amt_num']['type'] == 'FLOAT64'
        assert normalized['amt_dec']['type'] == 'FLOAT64'
        assert normalized['raw_json']['type'] == 'STRING'
        assert normalized['raw_jsonb']['type'] == 'STRING'

        json_mode = {f['name']: f for f in cmn.build_bq_schema(specs, json_mode=True)}
        assert json_mode['tags'] == {
            'name': 'tags',
            'type': 'JSON',
            'mode': 'NULLABLE',
        }

        overridden = {
            f['name']: f
            for f in cmn.build_bq_schema(specs, schema_overrides={'ts': 'DATETIME'})
        }
        assert overridden['ts'] == {
            'name': 'ts',
            'type': 'DATETIME',
            'mode': 'NULLABLE',
        }


# ---------------------------------------------------------------------------
# 2. Named columns & defaults contract (1edd245 regression #1)
# ---------------------------------------------------------------------------


class TestReleaseQualificationNamedColumns:
    """Verify explicit named-column SQL contracts for Postgres and BigQuery."""

    def test_postgres_append_emits_named_columns_omitting_serial_and_defaults(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        target_cols = [
            ('id', 'bigint'),
            ('table_name', 'text'),
            ('status', 'text'),
            ('created_at', 'timestamp without time zone'),
        ]
        src_cols = ['status', 'table_name']
        src_sql = 'SELECT status, table_name FROM analytics.staging_events'

        def _handler(sql_text: str, params: Any) -> dict[str, Any] | None:
            _ = params
            if 'information_schema.tables' in sql_text:
                return {'rows': [(True,)]}
            if 'information_schema.columns' in sql_text:
                return {'rows': target_cols}
            if sql_text.startswith('SELECT * FROM (') and sql_text.endswith(
                'WHERE false'
            ):
                return {'description': [SimpleNamespace(name=c) for c in src_cols]}
            return {'rowcount': 4}

        conn = FakePGConn(query_handler=_handler)
        bk = PostgresBackend('postgres_conn')
        monkeypatch.setattr(
            bk, '_get_hook', lambda: FakePostgresHook('postgres_conn', conn)
        )
        target = Table(conn_id='postgres_conn', table_name='analytics.audit_log')

        summary = bk.execute_sql_to_table(src_sql, target, modes.Append())
        assert summary.rows_loaded == 4

        inserts = [q for q, _ in conn.executed if q.startswith('INSERT INTO')]
        assert len(inserts) == 1
        expected_insert = (
            'INSERT INTO "analytics"."audit_log" ("status", "table_name") '
            'SELECT "status", "table_name" '
            'FROM (SELECT status, table_name FROM analytics.staging_events) AS _src'
        )
        assert inserts[0] == expected_insert
        assert '"id"' not in inserts[0]
        assert '"created_at"' not in inserts[0]

    def test_postgres_append_zero_matching_columns_raises_without_insert(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        def _handler(sql_text: str, params: Any) -> dict[str, Any] | None:
            _ = params
            if 'information_schema.tables' in sql_text:
                return {'rows': [(True,)]}
            if 'information_schema.columns' in sql_text:
                return {'rows': [('id', 'bigint'), ('name', 'text')]}
            return {'description': [SimpleNamespace(name='unrelated')], 'rowcount': 1}

        conn = FakePGConn(query_handler=_handler)
        bk = PostgresBackend('postgres_conn')
        monkeypatch.setattr(
            bk, '_get_hook', lambda: FakePostgresHook('postgres_conn', conn)
        )
        target = Table(conn_id='postgres_conn', table_name='public.dst')

        with pytest.raises(ValueError, match='No incoming columns match'):
            bk.execute_sql_to_table('SELECT 1 AS unrelated', target, modes.Append())

        assert not any(q.startswith('INSERT INTO') for q, _ in conn.executed)

    def test_bigquery_named_column_append_replace_and_merge_contracts(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        client = _make_bq_schema_client()
        client.tables['proj.ds.events'] = bq.Table(
            'proj.ds.events',
            schema=[
                bq.SchemaField('id', 'INT64'),
                bq.SchemaField('name', 'STRING'),
                bq.SchemaField('extra_default', 'STRING'),
            ],
        )

        def _query_handler(sql_text: str, cfg: Any, loc: str | None) -> FakeBQJob:
            _ = loc
            if getattr(cfg, 'dry_run', False):
                return FakeBQJob(
                    schema=[
                        bq.SchemaField('name', 'STRING'),
                        bq.SchemaField('id', 'INT64'),
                    ]
                )
            return FakeBQJob(total_bytes_processed=256, num_dml_affected_rows=2)

        client.query_handler = _query_handler
        hook = FakeBigQueryHook(project_id='proj', location='US', client=client)
        bk = BigQueryBackend('bigquery_conn', location='US')
        monkeypatch.setattr(bk, '_get_hook', lambda: hook)
        target = Table(conn_id='bigquery_conn', table_name='proj.ds.events')
        src_sql = 'SELECT name, id FROM proj.ds.raw_events'

        contract = SchemaContract(missing_columns='allow_nullable')
        bk.execute_sql_to_table(
            src_sql, target, modes.Append(), schema_contract=contract
        )
        append_sql, append_cfg, _ = client.queries[-1]
        assert append_cfg.write_disposition == 'WRITE_APPEND'
        expected_append = f'SELECT `name`, `id` FROM ({src_sql}) AS _src'  # noqa: S608
        assert append_sql == expected_append

        bk.execute_sql_to_table(src_sql, target, modes.Replace(truncate=True))
        _, replace_cfg, _ = client.queries[-1]
        assert replace_cfg.write_disposition == 'WRITE_TRUNCATE'

        bk.execute_sql_to_table(src_sql, target, modes.Merge(conflict_columns=('id',)))
        merge_sql, _, _ = client.queries[-1]
        assert 'MERGE `proj.ds.events` AS target' in merge_sql
        assert 'ON target.`id` = source.`id`' in merge_sql
        assert 'WHEN MATCHED THEN UPDATE SET `name` = source.`name`' in merge_sql
        assert (
            'WHEN NOT MATCHED THEN INSERT (`name`, `id`) '
            'VALUES (source.`name`, source.`id`)'
        ) in merge_sql


# ---------------------------------------------------------------------------
# 3. Unicode & Timestamps contracts
# ---------------------------------------------------------------------------


class TestReleaseQualificationUnicodeAndTimestamps:
    """Verify multibyte UTF-8 and microsecond/tz/leap/epoch timestamps."""

    def test_postgres_to_gcs_csv_and_jsonl_preserve_unicode_and_timestamps(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        pairs = [
            (txt, _TIMESTAMP_CASES[idx % len(_TIMESTAMP_CASES)][2])
            for idx, txt in enumerate(_UNICODE_PAYLOADS)
        ]
        csv_buf = io.StringIO()
        writer = csv.writer(csv_buf, lineterminator='\n')
        writer.writerow(['id', 'label', 'ts'])
        for idx, (txt, iso) in enumerate(pairs, start=1):
            writer.writerow([idx, txt, iso])
        csv_bytes = csv_buf.getvalue().encode()

        jsonl_lines = [
            json.dumps({'id': idx, 'label': txt, 'ts': iso}, ensure_ascii=False)
            for idx, (txt, iso) in enumerate(pairs, start=1)
        ]
        jsonl_bytes = ('\n'.join(jsonl_lines) + '\n').encode()

        def _pg_handler(sql_text: str, params: Any) -> dict[str, Any] | None:
            _ = params
            if 'LIMIT 0' in sql_text:
                return {
                    'description': [
                        ('id', 23, None, None, None, None, None),
                        ('label', 25, None, None, None, None, None),
                        ('ts', 1184, None, None, None, None, None),
                    ],
                    'rows': [],
                }
            if 'FROM pg_type' in sql_text:
                return {
                    'rows': [
                        (23, 'int4', None, 'b'),
                        (25, 'text', None, 'b'),
                        (1184, 'timestamptz', None, 'b'),
                    ]
                }
            return {'rows': []}

        pg_conn = FakePGConn(query_handler=_pg_handler)
        pg_conn.copy_out_chunks = [csv_bytes]
        pg_conn.copy_out_rowcount = len(pairs)
        pg_hook = FakePostgresHook('postgres_conn', pg_conn)
        gcs_hook = FakeGCSHook()

        monkeypatch.setattr(
            'airsql.transfers._pg_copy.PostgresHook', lambda *a, **kw: pg_hook
        )
        monkeypatch.setattr(
            'airsql.transfers._pg_copy.GCSHook', lambda *a, **kw: gcs_hook
        )

        op_csv = PostgresToGCSOperator(
            task_id='unicode_csv',
            postgres_conn_id='postgres_conn',
            source_table='public.utf8_src',
            bucket_name='qual-bkt',
            object_name='exports/utf8.csv',
            export_format='csv',
        )
        op_csv.execute({})
        stored_csv = gcs_hook.store[('qual-bkt', 'exports/utf8.csv')].decode('utf-8')
        parsed_csv = list(csv.reader(io.StringIO(stored_csv)))[1:]
        assert [(r[1], r[2]) for r in parsed_csv] == pairs

        pg_conn.copy_out_chunks = [jsonl_bytes]
        pg_conn.copy_out_rowcount = len(jsonl_lines)
        op_jsonl = PostgresToGCSOperator(
            task_id='unicode_jsonl',
            postgres_conn_id='postgres_conn',
            source_table='public.utf8_src',
            bucket_name='qual-bkt',
            object_name='exports/utf8.jsonl',
            export_format='jsonl',
        )
        op_jsonl.execute({})
        parsed = [
            json.loads(line)
            for line in gcs_hook
            .store[('qual-bkt', 'exports/utf8.jsonl')]
            .decode('utf-8')
            .splitlines()
        ]
        assert [(r['label'], r['ts']) for r in parsed] == pairs

    def test_postgres_to_bigquery_serializes_unicode_and_timestamp_schema(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        gcs_store = GenGCSStore()
        gcs_hook = GenGCSHook(gcs_store)

        jsonl_payload = (
            '\n'.join(
                json.dumps(
                    {
                        'id': idx,
                        'label': txt,
                        'ts': _TIMESTAMP_CASES[idx % len(_TIMESTAMP_CASES)][2],
                    },
                    ensure_ascii=False,
                )
                for idx, txt in enumerate(_UNICODE_PAYLOADS, start=1)
            )
            + '\n'
        ).encode()

        def _pg_handler(sql_text: str, params: Any) -> dict[str, Any] | None:
            _ = params
            if 'LIMIT 0' in sql_text:
                return {
                    'description': [
                        ('id', 20, None, None, None, None, None),
                        ('label', 25, None, None, None, None, None),
                        ('ts', 1114, None, None, None, None, None),
                    ],
                    'rows': [],
                }
            if 'FROM pg_type' in sql_text:
                return {
                    'rows': [
                        (20, 'int8', None, 'b'),
                        (25, 'text', None, 'b'),
                        (1114, 'timestamp', None, 'b'),
                    ]
                }
            return {'rows': []}

        pg_conn = FakePGConn(query_handler=_pg_handler)
        pg_conn.copy_out_chunks = [jsonl_payload]
        pg_conn.copy_out_rowcount = len(_UNICODE_PAYLOADS)
        pg_hook = FakePostgresHook('postgres_conn', pg_conn)

        captured_loads: list[dict[str, Any]] = []
        captured_schemas: list[list[dict[str, Any]]] = []

        class _FakeGcsBq:
            def __init__(self, **kw: Any) -> None:
                captured_loads.append(kw)
                raw_schema = gcs_store.get(
                    kw['schema_object_bucket'], kw['schema_object']
                )
                captured_schemas.append(json.loads(raw_schema.decode('utf-8')))

            def execute(self, ctx: Any) -> None:
                _ = ctx

        monkeypatch.setattr(cmn, 'run_source_sensor', lambda *a, **kw: None)
        monkeypatch.setattr(cmn, 'ensure_bq_dataset', lambda *a, **kw: None)
        monkeypatch.setattr(cmn, 'GCSHook', lambda *a, **kw: gcs_hook)
        monkeypatch.setattr(
            'airsql.transfers._pg_copy.PostgresHook', lambda *a, **kw: pg_hook
        )
        monkeypatch.setattr(
            'airsql.transfers._pg_copy.GCSHook', lambda *a, **kw: gcs_hook
        )
        monkeypatch.setattr(
            'airsql.transfers.postgres_bigquery.gcs_to_bigquery.GCSToBigQueryOperator',
            _FakeGcsBq,
        )

        op = PostgresToBigQueryOperator(
            task_id='pg_bq_utf8',
            postgres_conn_id='postgres_conn',
            source_project_dataset_table='public.utf8_events',
            destination_project_dataset_table='proj.ds.utf8_events',
            gcs_bucket='qual-bkt',
            gcs_temp_path='tmp/utf8_events.jsonl',
            export_format='jsonl',
            cleanup_temp_files=True,
        )
        assert op.execute({}) == 'proj.ds.utf8_events'
        assert len(captured_loads) == 1
        assert captured_schemas[0] == [
            {'name': 'id', 'type': 'INTEGER', 'mode': 'NULLABLE'},
            {'name': 'label', 'type': 'STRING', 'mode': 'NULLABLE'},
            {'name': 'ts', 'type': 'TIMESTAMP', 'mode': 'NULLABLE'},
        ]
        assert gcs_store.objects == {}

    def test_bigquery_to_postgres_loads_unicode_and_timestamps_via_copy(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        gcs_store = GenGCSStore()
        gcs_hook = GenGCSHook(gcs_store)

        def _pg_handler(sql_text: str, params: Any) -> dict[str, Any] | None:
            _ = params
            if 'information_schema.tables' in sql_text:
                return {'rows': [(True,)]}
            if 'information_schema.columns' in sql_text:
                return {
                    'rows': [('id', 'int8'), ('label', 'text'), ('ts', 'timestamptz')]
                }
            return {'rowcount': len(_UNICODE_PAYLOADS)}

        pg_conn = FakePGConn(query_handler=_pg_handler)
        pg_hook = FakePostgresHook('postgres_conn', pg_conn)
        bq_hook = FakeBigQueryHook(project_id='proj', location='US')
        bq_hook.client.tables['proj.ds.utf8_src'] = bq.Table(
            'proj.ds.utf8_src',
            schema=[
                bq.SchemaField('id', 'INT64'),
                bq.SchemaField('label', 'STRING'),
                bq.SchemaField('ts', 'TIMESTAMP'),
            ],
        )

        pairs = [
            (txt, _TIMESTAMP_CASES[idx % len(_TIMESTAMP_CASES)][2])
            for idx, txt in enumerate(_UNICODE_PAYLOADS)
        ]
        csv_buf = io.StringIO()
        writer = csv.writer(csv_buf, lineterminator='\n')
        writer.writerow(['id', 'label', 'ts'])
        for idx, (txt, iso) in enumerate(pairs, start=1):
            writer.writerow([idx, txt, iso])
        csv_bytes = csv_buf.getvalue().encode()

        class _FakeBQToGCS:
            def __init__(self, **kw: Any) -> None:
                self.uri = kw['destination_cloud_storage_uris'][0]

            def execute(self, ctx: Any) -> None:
                _ = ctx
                obj = self.uri.removeprefix('gs://qual-bkt/').replace('*', '00000')
                gcs_store.put('qual-bkt', obj, csv_bytes, generation=301)

        monkeypatch.setattr(cmn, 'run_source_sensor', lambda *a, **kw: None)
        monkeypatch.setattr(cmn, 'BigQueryHook', lambda *a, **kw: bq_hook)
        monkeypatch.setattr(cmn, 'GCSHook', lambda *a, **kw: gcs_hook)
        monkeypatch.setattr(
            'airsql.transfers.bigquery_postgres.bigquery_to_gcs.BigQueryToGCSOperator',
            _FakeBQToGCS,
        )
        monkeypatch.setattr(
            'airsql.transfers._pg_copy.PostgresHook', lambda *a, **kw: pg_hook
        )
        monkeypatch.setattr(
            'airsql.transfers._pg_copy.GCSHook', lambda *a, **kw: gcs_hook
        )

        op = BigQueryToPostgresOperator(
            task_id='bq_pg_utf8',
            source_project_dataset_table='proj.ds.utf8_src',
            postgres_conn_id='postgres_conn',
            destination_table='public.utf8_dst',
            gcs_bucket='qual-bkt',
            export_format='csv',
            replace=True,
        )
        assert op.execute({}) == 'public.utf8_dst'
        copied = b''.join(pg_conn.copy_in_data).decode('utf-8')
        parsed_rows = list(csv.reader(io.StringIO(copied)))[1:]
        assert [(r[1], r[2]) for r in parsed_rows] == pairs
        assert gcs_store.objects == {}

    def test_bigquery_load_records_unicode_and_timestamps(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        json_loads: list[tuple[list[dict[str, Any]], str, Any, str | None]] = []

        class _RecBQClient(FakeBQClient):
            def load_table_from_json(
                self,
                json_rows: Any,
                destination: str,
                job_config: Any = None,
                location: str | None = None,
            ) -> FakeBQJob:
                json_loads.append((list(json_rows), destination, job_config, location))
                return FakeBQJob()

        client = _RecBQClient(project='proj')
        hook = FakeBigQueryHook(project_id='proj', location='US', client=client)
        monkeypatch.setattr(bq_ops, 'BigQueryHook', lambda **kw: hook)

        records = [
            {
                'id': idx,
                'label': txt,
                'ts': _TIMESTAMP_CASES[idx % len(_TIMESTAMP_CASES)][2],
                'raw_dt': _TIMESTAMP_CASES[idx % len(_TIMESTAMP_CASES)][1].isoformat(),
            }
            for idx, txt in enumerate(_UNICODE_PAYLOADS, start=1)
        ]
        op = BigQueryLoadRecordsOperator(
            task_id='load_utf8_records',
            destination_table='proj.ds.utf8_records',
            records=records,
            gcp_conn_id='gcp_conn',
            schema_fields=[
                {'name': 'id', 'type': 'INT64'},
                {'name': 'label', 'type': 'STRING'},
                {'name': 'ts', 'type': 'TIMESTAMP'},
                {'name': 'raw_dt', 'type': 'STRING'},
            ],
        )
        assert op.execute({}) == 'proj.ds.utf8_records'
        assert len(json_loads) == 1
        loaded_rows, dst, cfg, _ = json_loads[0]
        assert dst == 'proj.ds.utf8_records'
        assert loaded_rows == records
        assert [f.field_type for f in cfg.schema] == [
            'INT64',
            'STRING',
            'TIMESTAMP',
            'STRING',
        ]


# ---------------------------------------------------------------------------
# 4. Empty loads
# ---------------------------------------------------------------------------


class TestReleaseQualificationEmptyLoads:
    """Verify empty export handling across PG->BQ, BQ->PG, and PG->GCS."""

    @pytest.mark.parametrize('create_if_empty', [True, False])
    def test_postgres_to_bigquery_empty_export_create_if_empty(
        self, monkeypatch: pytest.MonkeyPatch, create_if_empty: bool
    ) -> None:
        bq_hook = FakeBigQueryHook(project_id='proj', location='US')
        gcs_store = GenGCSStore()
        gcs_hook = GenGCSHook(gcs_store)

        def _pg_handler(sql_text: str, params: Any) -> dict[str, Any] | None:
            _ = params
            if 'LIMIT 0' in sql_text:
                return {
                    'description': [
                        ('id', 20, None, None, None, None, None),
                        ('ts', 1114, None, None, None, None, None),
                    ],
                    'rows': [],
                }
            if 'FROM pg_type' in sql_text:
                return {
                    'rows': [
                        (20, 'int8', None, 'b'),
                        (1114, 'timestamp', None, 'b'),
                    ]
                }
            return {'rows': []}

        pg_conn = FakePGConn(query_handler=_pg_handler)
        pg_conn.copy_out_chunks = [b'id,ts\n']
        pg_conn.copy_out_rowcount = 0
        pg_hook = FakePostgresHook('postgres_conn', pg_conn)

        monkeypatch.setattr(cmn, 'run_source_sensor', lambda *a, **kw: None)
        monkeypatch.setattr(cmn, 'BigQueryHook', lambda *a, **kw: bq_hook)
        monkeypatch.setattr(cmn, 'PostgresHook', lambda *a, **kw: pg_hook)
        monkeypatch.setattr(cmn, 'GCSHook', lambda *a, **kw: gcs_hook)
        monkeypatch.setattr(
            'airsql.transfers._pg_copy.PostgresHook', lambda *a, **kw: pg_hook
        )
        monkeypatch.setattr(
            'airsql.transfers._pg_copy.GCSHook', lambda *a, **kw: gcs_hook
        )
        monkeypatch.setattr(
            'airsql.transfers.postgres_bigquery.gcs_to_bigquery.GCSToBigQueryOperator',
            lambda **kw: pytest.fail('Empty export must not trigger BQ load job'),
        )

        op = PostgresToBigQueryOperator(
            task_id=f'empty_pg_bq_{create_if_empty}',
            postgres_conn_id='postgres_conn',
            source_project_dataset_table='public.empty_src',
            destination_project_dataset_table='proj.ds.empty_dst',
            gcs_bucket='qual-bkt',
            gcs_temp_path='tmp/empty.csv',
            create_if_empty=create_if_empty,
        )
        assert op.execute({}) == 'proj.ds.empty_dst'
        assert len(bq_hook.client.created_datasets) == 1
        if create_if_empty:
            assert len(bq_hook.client.created_tables) == 1
            created = bq_hook.client.created_tables[0]
            assert [(f.name, f.field_type) for f in created.schema] == [
                ('id', 'INTEGER'),
                ('ts', 'TIMESTAMP'),
            ]
        else:
            assert bq_hook.client.created_tables == []
        assert gcs_store.objects == {}
        assert op.last_summary is not None
        assert op.last_summary.rows_loaded == 0

    @pytest.mark.parametrize('allow_empty_snapshot', [False, True])
    def test_bigquery_to_postgres_empty_export_allow_empty_snapshot(
        self, monkeypatch: pytest.MonkeyPatch, allow_empty_snapshot: bool
    ) -> None:
        gcs_store = GenGCSStore()
        gcs_hook = GenGCSHook(gcs_store)

        def _pg_handler(sql_text: str, params: Any) -> dict[str, Any] | None:
            _ = params
            if 'information_schema.tables' in sql_text:
                return {'rows': [(True,)]}
            if 'information_schema.columns' in sql_text:
                return {'rows': [('id', 'int8'), ('name', 'text')]}
            if 'SELECT c.oid, c.relkind FROM pg_class c' in sql_text:
                return {'rows': [(4242, 'r')]}
            if 'pg_advisory_xact_lock' in sql_text:
                return {'rows': [(None,)]}
            if sql_text.startswith('DELETE FROM'):
                return {'rowcount': 3}
            return {'rows': []}

        pg_conn = FakePGConn(query_handler=_pg_handler)
        pg_hook = FakePostgresHook('postgres_conn', pg_conn)
        bq_hook = FakeBigQueryHook(project_id='proj', location='US')
        bq_hook.client.tables['proj.ds.empty_src'] = bq.Table(
            'proj.ds.empty_src',
            schema=[bq.SchemaField('id', 'INT64'), bq.SchemaField('name', 'STRING')],
        )

        class _FakeBQToGCS:
            def __init__(self, **kw: Any) -> None:
                self.uri = kw['destination_cloud_storage_uris'][0]

            def execute(self, ctx: Any) -> None:
                _ = ctx
                obj = self.uri.removeprefix('gs://qual-bkt/').replace('*', '00000')
                gcs_store.put('qual-bkt', obj, b'id,name\n', generation=401)

        monkeypatch.setattr(cmn, 'run_source_sensor', lambda *a, **kw: None)
        monkeypatch.setattr(cmn, 'BigQueryHook', lambda *a, **kw: bq_hook)
        monkeypatch.setattr(cmn, 'GCSHook', lambda *a, **kw: gcs_hook)
        monkeypatch.setattr(
            'airsql.transfers.bigquery_postgres.bigquery_to_gcs.BigQueryToGCSOperator',
            _FakeBQToGCS,
        )
        monkeypatch.setattr(
            'airsql.transfers._pg_copy.PostgresHook', lambda *a, **kw: pg_hook
        )
        monkeypatch.setattr(
            'airsql.transfers._pg_copy.GCSHook', lambda *a, **kw: gcs_hook
        )

        op = BigQueryToPostgresOperator(
            task_id=f'bq_pg_empty_{allow_empty_snapshot}',
            source_project_dataset_table='proj.ds.empty_src',
            postgres_conn_id='postgres_conn',
            destination_table='public.dst',
            gcs_bucket='qual-bkt',
            export_format='csv',
            replace=True,
            replace_mode='reader_safe',
            allow_empty_snapshot=allow_empty_snapshot,
        )
        if allow_empty_snapshot:
            assert op.execute({}) == 'public.dst'
            executed = [q for q, _ in pg_conn.executed]
            assert any('pg_advisory_xact_lock' in q for q in executed)
            assert 'DELETE FROM "public"."dst"' in executed
        else:
            with pytest.raises(ValueError, match='allow_empty_snapshot=False'):
                op.execute({})
            executed = [q for q, _ in pg_conn.executed]
            assert not any(q.startswith('DELETE FROM') for q in executed)
        assert gcs_store.objects == {}

    @pytest.mark.parametrize(
        ('fmt', 'payload'),
        [('csv', b'id,name\n'), ('jsonl', b'')],
    )
    def test_postgres_to_gcs_empty_export_csv_and_jsonl(
        self, monkeypatch: pytest.MonkeyPatch, fmt: str, payload: bytes
    ) -> None:
        def _pg_handler(sql_text: str, params: Any) -> dict[str, Any] | None:
            _ = params
            if 'LIMIT 0' in sql_text:
                return {
                    'description': [
                        ('id', 23, None, None, None, None, None),
                        ('name', 25, None, None, None, None, None),
                    ],
                    'rows': [],
                }
            if 'FROM pg_type' in sql_text:
                return {'rows': [(23, 'int4', None, 'b'), (25, 'text', None, 'b')]}
            return {'rows': []}

        pg_conn = FakePGConn(query_handler=_pg_handler)
        pg_conn.copy_out_chunks = [payload] if payload else []
        pg_conn.copy_out_rowcount = 0
        pg_hook = FakePostgresHook('postgres_conn', pg_conn)
        gcs_hook = FakeGCSHook()

        monkeypatch.setattr(
            'airsql.transfers._pg_copy.PostgresHook', lambda *a, **kw: pg_hook
        )
        monkeypatch.setattr(
            'airsql.transfers._pg_copy.GCSHook', lambda *a, **kw: gcs_hook
        )

        op = PostgresToGCSOperator(
            task_id=f'pg_gcs_empty_{fmt}',
            postgres_conn_id='postgres_conn',
            source_table='public.empty_src',
            bucket_name='qual-bkt',
            object_name=f'exports/empty.{fmt}',
            export_format=fmt,
        )
        uri = op.execute({})
        assert uri == f'gs://qual-bkt/exports/empty.{fmt}'
        assert gcs_hook.store[('qual-bkt', f'exports/empty.{fmt}')] == payload
        assert op.last_summary is not None
        assert op.last_summary.rows_extracted == 0


# ---------------------------------------------------------------------------
# 5. Merge / Upsert
# ---------------------------------------------------------------------------


class TestReleaseQualificationMergeAndUpsert:
    """Verify BigQuery MERGE, PostgresToBigQuery disposition, and BQ->PG upsert."""

    def test_bigquery_backend_merge_and_pg_to_bq_disposition(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        client = FakeBQClient(project='proj')
        client.tables['proj.ds.accounts'] = bq.Table(
            'proj.ds.accounts',
            schema=[
                bq.SchemaField('tenant_id', 'STRING'),
                bq.SchemaField('id', 'INT64'),
                bq.SchemaField('balance', 'NUMERIC'),
                bq.SchemaField('created_at', 'TIMESTAMP'),
            ],
        )

        def _query_handler(sql_text: str, cfg: Any, loc: str | None) -> FakeBQJob:
            _ = loc
            if getattr(cfg, 'dry_run', False):
                return FakeBQJob(
                    schema=[
                        bq.SchemaField('tenant_id', 'STRING'),
                        bq.SchemaField('id', 'INT64'),
                        bq.SchemaField('balance', 'NUMERIC'),
                        bq.SchemaField('created_at', 'TIMESTAMP'),
                    ]
                )
            return FakeBQJob(total_bytes_processed=1024, num_dml_affected_rows=3)

        client.query_handler = _query_handler
        hook = FakeBigQueryHook(project_id='proj', location='US', client=client)
        bk = BigQueryBackend('bigquery_conn', location='US')
        monkeypatch.setattr(bk, '_get_hook', lambda: hook)
        target = Table(conn_id='bigquery_conn', table_name='proj.ds.accounts')

        bk.execute_sql_to_table(
            'SELECT tenant_id, id, balance, created_at FROM proj.ds.stg_accounts',
            target,
            modes.Merge(
                conflict_columns=('tenant_id', 'id'),
                update_where='source.balance >= 0',
                pre_truncate=True,
            ),
        )
        tx_sql = client.queries[-1][0]
        assert tx_sql.startswith('BEGIN TRANSACTION;\nDELETE FROM `proj.ds.accounts`')
        assert (
            'ON target.`tenant_id` = source.`tenant_id` AND target.`id` = source.`id`'
        ) in tx_sql
        assert (
            'WHEN MATCHED AND (source.balance >= 0) '
            'THEN UPDATE SET `balance` = source.`balance`'
        ) in tx_sql
        assert (
            'created_at'
            not in tx_sql.split('WHEN NOT MATCHED', 1)[0].split('UPDATE SET', 1)[1]
        )

        captured_load: list[dict[str, Any]] = []

        class _FakeExt:
            def __init__(self, **kw: Any) -> None:
                self._obj = kw['object_name']
                self.schema_filename = kw.get('schema_filename')
                self.actual_export_format = 'csv'
                self.last_uploaded_objects = {self._obj: 11}
                self.last_summary = modes.OperationSummary(
                    'export', rows_extracted=2, rows_loaded=2, format_used='csv'
                )

            def execute(self, ctx: Any) -> str:
                _ = ctx
                return f'gs://qual-bkt/{self._obj}'

        class _FakeLoad:
            def __init__(self, **kw: Any) -> None:
                captured_load.append(kw)

            def execute(self, ctx: Any) -> None:
                _ = ctx

        monkeypatch.setattr(cmn, 'run_source_sensor', lambda *a, **kw: None)
        monkeypatch.setattr(cmn, 'ensure_bq_dataset', lambda *a, **kw: None)
        monkeypatch.setattr(cmn, 'GCSHook', lambda *a, **kw: FakeGCSHook())
        monkeypatch.setattr(
            'airsql.transfers.postgres_bigquery.PostgresToGCSOperator', _FakeExt
        )
        monkeypatch.setattr(
            'airsql.transfers.postgres_bigquery.gcs_to_bigquery.GCSToBigQueryOperator',
            _FakeLoad,
        )

        op = PostgresToBigQueryOperator(
            task_id='pg_bq_append_disp',
            postgres_conn_id='postgres_conn',
            source_project_dataset_table='public.src',
            destination_project_dataset_table='proj.ds.accounts',
            gcs_bucket='qual-bkt',
            write_disposition='WRITE_APPEND',
        )
        assert op.execute({}) == 'proj.ds.accounts'
        assert captured_load[0]['write_disposition'] == 'WRITE_APPEND'

    def test_bigquery_to_postgres_conflict_upsert_emits_on_conflict_sql(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        gcs_store = GenGCSStore()
        gcs_hook = GenGCSHook(gcs_store)

        def _pg_handler(sql_text: str, params: Any) -> dict[str, Any] | None:
            _ = params
            if 'information_schema.tables' in sql_text:
                return {'rows': [(True,)]}
            if 'information_schema.columns' in sql_text:
                return {
                    'rows': [
                        ('tenant_id', 'text'),
                        ('id', 'int8'),
                        ('val', 'text'),
                        ('updated_at', 'timestamptz'),
                    ]
                }
            return {'rowcount': 2}

        pg_conn = FakePGConn(query_handler=_pg_handler)
        pg_hook = FakePostgresHook('postgres_conn', pg_conn)
        bq_hook = FakeBigQueryHook(project_id='proj', location='US')
        bq_hook.client.tables['proj.ds.src'] = bq.Table(
            'proj.ds.src',
            schema=[
                bq.SchemaField('tenant_id', 'STRING'),
                bq.SchemaField('id', 'INT64'),
                bq.SchemaField('val', 'STRING'),
                bq.SchemaField('updated_at', 'TIMESTAMP'),
            ],
        )

        csv_bytes = (
            b'tenant_id,id,val,updated_at\n'
            b't1,1,alpha,2026-06-15T12:00:00Z\n'
            b't1,2,beta,2026-06-15T12:05:00Z\n'
        )

        class _FakeBQToGCS:
            def __init__(self, **kw: Any) -> None:
                self.uri = kw['destination_cloud_storage_uris'][0]

            def execute(self, ctx: Any) -> None:
                _ = ctx
                obj = self.uri.removeprefix('gs://qual-bkt/').replace('*', '00000')
                gcs_store.put('qual-bkt', obj, csv_bytes, generation=501)

        monkeypatch.setattr(cmn, 'run_source_sensor', lambda *a, **kw: None)
        monkeypatch.setattr(cmn, 'BigQueryHook', lambda *a, **kw: bq_hook)
        monkeypatch.setattr(cmn, 'GCSHook', lambda *a, **kw: gcs_hook)
        monkeypatch.setattr(
            'airsql.transfers.bigquery_postgres.bigquery_to_gcs.BigQueryToGCSOperator',
            _FakeBQToGCS,
        )
        monkeypatch.setattr(
            'airsql.transfers._pg_copy.PostgresHook', lambda *a, **kw: pg_hook
        )
        monkeypatch.setattr(
            'airsql.transfers._pg_copy.GCSHook', lambda *a, **kw: gcs_hook
        )

        op = BigQueryToPostgresOperator(
            task_id='bq_pg_upsert',
            source_project_dataset_table='proj.ds.src',
            postgres_conn_id='postgres_conn',
            destination_table='public.upsert_dst',
            gcs_bucket='qual-bkt',
            export_format='csv',
            replace=False,
            conflict_columns=['tenant_id', 'id'],
            update_where='EXCLUDED.updated_at > target.updated_at',
        )
        assert op.execute({}) == 'public.upsert_dst'
        executed = [q for q, _ in pg_conn.executed]
        upsert_sql = next(q for q in executed if 'ON CONFLICT' in q)
        assert 'ON CONFLICT ("tenant_id", "id") DO UPDATE SET' in upsert_sql
        assert 'EXCLUDED.updated_at > target.updated_at' in upsert_sql
        assert gcs_store.objects == {}


# ---------------------------------------------------------------------------
# 6. Staging pre-publish validation, promotion & rollback (mocked BigQueryBackend)
# ---------------------------------------------------------------------------


class TestReleaseQualificationStagedReplace:
    """Verify staged replace validation, promotion, rollback, and approvals."""

    def test_staged_replace_pass_promotes_and_drops_candidate(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        client = _QualStagedBQClient(project='proj')
        client.tables['proj.ds.orders'] = bq.Table(
            'proj.ds.orders',
            schema=[bq.SchemaField('id', 'INT64')],
        )
        client.default_rows = [(1,), (2,)]
        client.check_handler = lambda sql_text: [(True,)]
        bk = BigQueryBackend('bigquery_conn', location='US')
        monkeypatch.setattr(
            bk,
            '_get_hook',
            lambda: FakeBigQueryHook(project_id='proj', location='US', client=client),
        )
        target = Table(
            conn_id='bigquery_conn', table_name='proj.ds.orders', db_type='bigquery'
        )
        res = execute_staged_replace(
            src_backend=bk,
            dst_backend=bk,
            sql='SELECT 1 AS id UNION ALL SELECT 2 AS id',
            target=target,
            mode=modes.Replace(),
            config=StagedValidationConfig(
                pre_publish_checks=(
                    pre_publish_check(
                        name='non_empty',
                        sql='SELECT COUNT(*) > 0 FROM `proj.ds.orders`',
                    ),
                )
            ),
        )
        assert res.promoted is True
        assert res.cleaned_up is True
        assert len(client.copies) == 1
        assert client.copies[0][1] == 'proj.ds.orders'
        assert any('_airsql_stg_orders_' in d for d in client.deleted_tables)

    def test_staged_replace_failing_check_rolls_back_and_leaves_target_untouched(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        client = _QualStagedBQClient(project='proj')
        client.tables['proj.ds.orders'] = bq.Table(
            'proj.ds.orders',
            schema=[bq.SchemaField('id', 'INT64')],
        )
        client.default_rows = [(1,)]
        client.check_handler = lambda sql_text: [(False,)]
        bk = BigQueryBackend('bigquery_conn', location='US')
        monkeypatch.setattr(
            bk,
            '_get_hook',
            lambda: FakeBigQueryHook(project_id='proj', location='US', client=client),
        )
        target = Table(
            conn_id='bigquery_conn', table_name='proj.ds.orders', db_type='bigquery'
        )
        with pytest.raises(StagedCheckFailedError) as exc_info:
            execute_staged_replace(
                src_backend=bk,
                dst_backend=bk,
                sql='SELECT 1 AS id',
                target=target,
                mode=modes.Replace(),
                config=StagedValidationConfig(
                    pre_publish_checks=(
                        pre_publish_check(
                            name='must_pass',
                            sql='SELECT COUNT(*) > 100 FROM `proj.ds.orders`',
                        ),
                    )
                ),
            )
        assert exc_info.value.promoted is False
        assert client.copies == []
        assert any('_airsql_stg_orders_' in d for d in client.deleted_tables)

    def test_staged_replace_stale_approval_raises_before_promotion(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        client = _QualStagedBQClient(project='proj')
        client.tables['proj.ds.orders'] = bq.Table(
            'proj.ds.orders',
            schema=[bq.SchemaField('id', 'INT64')],
        )
        client.default_rows = [(1,)]
        bk = BigQueryBackend('bigquery_conn', location='US')
        monkeypatch.setattr(
            bk,
            '_get_hook',
            lambda: FakeBigQueryHook(project_id='proj', location='US', client=client),
        )
        target = Table(
            conn_id='bigquery_conn', table_name='proj.ds.orders', db_type='bigquery'
        )
        expected_plan = fingerprint_execution_plan(
            ExecutionPlanSpec(
                engine='bigquery',
                sql='SELECT 1 AS id',
                write_mode='replace',
            )
        )
        stale_plan = fingerprint_execution_plan(
            ExecutionPlanSpec(
                engine='bigquery',
                sql='SELECT 999 AS id',
                write_mode='replace',
            )
        )
        stale_token = create_approval_token(stale_plan, approved_by='reviewer')

        with pytest.raises(StaleApprovalError):
            execute_staged_replace(
                src_backend=bk,
                dst_backend=bk,
                sql='SELECT 1 AS id',
                target=target,
                mode=modes.Replace(),
                config=StagedValidationConfig(
                    approval_token=stale_token,
                    plan_fingerprint=expected_plan,
                ),
            )
        assert client.copies == []
        assert any('_airsql_stg_orders_' in d for d in client.deleted_tables)


# ---------------------------------------------------------------------------
# 7. Streaming zero-temp-file + post-close blob.reload() generation (1edd245 #4)
# ---------------------------------------------------------------------------


class TestReleaseQualificationStreamingAndCleanup:
    """Verify direct BlobWriter streaming, post-close reload, and cleanup."""

    def test_open_gcs_uses_blob_writer_zero_temp_files_and_generation_cleanup(
        self, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
    ) -> None:
        anon_client = GCSClient.create_anonymous_client()
        real_blob = anon_client.bucket('qual-bkt').blob('exports/streamed.csv')
        real_blob._properties.pop('generation', None)
        reloads: list[str] = []
        deletes: list[int | None] = []

        def _fake_reload(*args: Any, **kwargs: Any) -> None:
            _ = (args, kwargs)
            reloads.append('reload')
            real_blob._properties['generation'] = '9123'

        def _fake_delete(*, if_generation_match: int | None = None) -> None:
            deletes.append(if_generation_match)
            if if_generation_match != 9123:
                raise PreconditionFailed('generation mismatch')

        monkeypatch.setattr(real_blob, 'reload', _fake_reload)
        monkeypatch.setattr(real_blob, 'delete', _fake_delete)
        monkeypatch.setattr(
            BlobWriter, '_upload_chunks_from_buffer', lambda self, n: None
        )
        monkeypatch.setattr(
            _pg_copy,
            'tempfile',
            SimpleNamespace(
                NamedTemporaryFile=lambda **kw: pytest.fail(
                    'NamedTemporaryFile must not be called during streaming upload'
                ),
                mkstemp=lambda **kw: pytest.fail(
                    'mkstemp must not be called during streaming upload'
                ),
            ),
        )

        hook = SimpleNamespace(
            get_conn=lambda: SimpleNamespace(
                bucket=lambda b: SimpleNamespace(blob=lambda o: real_blob)
            ),
            upload=lambda **kw: pytest.fail('hook.upload must not be called'),
        )

        receipt: dict[str, object] = {}
        with _open_gcs(
            cast('Any', hook),
            'qual-bkt',
            'exports/streamed.csv',
            'wb',
            'text/csv',
            vt=False,
            create_only=True,
            receipt=receipt,
        ) as writer:
            assert isinstance(writer, BlobWriter)
            assert cast('Any', writer)._upload_kwargs['if_generation_match'] == 0
            writer.write(b'id,txt\n1,hello\n')

        assert reloads == ['reload']
        assert receipt == {'exports/streamed.csv': 9123}

        caplog.set_level('WARNING')
        cmn.cleanup_gcs_owned(
            cast('Any', hook), 'qual-bkt', {'exports/streamed.csv': None}
        )
        assert deletes == []
        assert 'missing generation precondition' in caplog.text

        cmn.cleanup_gcs_owned(
            cast('Any', hook), 'qual-bkt', {'exports/streamed.csv': 1111}
        )
        assert deletes == [1111]
        assert 'generation mismatch' in caplog.text

        cmn.cleanup_gcs_owned(cast('Any', hook), 'qual-bkt', receipt)
        assert deletes == [1111, 9123]

    def test_postgres_to_gcs_operator_streaming_end_to_end_zero_temp_files(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        anon_client = GCSClient.create_anonymous_client()
        data_blob = anon_client.bucket('qual-bkt').blob('exports/e2e.csv')
        schema_blob = anon_client.bucket('qual-bkt').blob('exports/e2e.schema.json')
        data_blob._properties.pop('generation', None)
        reloads: list[str] = []

        def _data_reload(*args: Any, **kwargs: Any) -> None:
            _ = (args, kwargs)
            reloads.append('data_reload')
            data_blob._properties['generation'] = '7001'

        def _schema_upload(
            file_obj: Any,
            *,
            content_type: str = '',
            if_generation_match: int | None = None,
        ) -> None:
            _ = (file_obj, content_type)
            assert if_generation_match == 0
            schema_blob._properties['generation'] = '7002'

        monkeypatch.setattr(data_blob, 'reload', _data_reload)
        monkeypatch.setattr(schema_blob, 'upload_from_file', _schema_upload)
        monkeypatch.setattr(
            BlobWriter, '_upload_chunks_from_buffer', lambda self, n: None
        )
        monkeypatch.setattr(
            _pg_copy,
            'tempfile',
            SimpleNamespace(
                NamedTemporaryFile=lambda **kw: pytest.fail(
                    'NamedTemporaryFile must not be called in streaming mode'
                ),
                mkstemp=lambda **kw: pytest.fail(
                    'mkstemp must not be called in streaming mode'
                ),
            ),
        )

        blobs = {
            'exports/e2e.csv': data_blob,
            'exports/e2e.schema.json': schema_blob,
        }
        gcs_hook = SimpleNamespace(
            get_conn=lambda: SimpleNamespace(
                bucket=lambda b: SimpleNamespace(blob=lambda o: blobs[o])
            )
        )

        def _pg_handler(sql_text: str, params: Any) -> dict[str, Any] | None:
            _ = params
            if 'LIMIT 0' in sql_text:
                return {
                    'description': [('id', 20, None, None, None, None, None)],
                    'rows': [],
                }
            if 'FROM pg_type' in sql_text:
                return {'rows': [(20, 'int8', None, 'b')]}
            return {'rows': []}

        pg_conn = FakePGConn(query_handler=_pg_handler)
        pg_conn.copy_out_chunks = [b'id\n1\n2\n']
        pg_conn.copy_out_rowcount = 2
        pg_hook = FakePostgresHook('postgres_conn', pg_conn)

        monkeypatch.setattr(
            'airsql.transfers._pg_copy.PostgresHook', lambda *a, **kw: pg_hook
        )
        monkeypatch.setattr(
            'airsql.transfers._pg_copy.GCSHook', lambda *a, **kw: gcs_hook
        )

        op = PostgresToGCSOperator(
            task_id='stream_e2e',
            postgres_conn_id='postgres_conn',
            source_table='public.events',
            bucket_name='qual-bkt',
            object_name='exports/e2e.csv',
            schema_filename='exports/e2e.schema.json',
            use_temp_file=False,
            create_only=True,
        )
        assert op.execute({}) == 'gs://qual-bkt/exports/e2e.csv'
        assert reloads == ['data_reload']
        assert op.last_uploaded_objects == {
            'exports/e2e.schema.json': 7002,
            'exports/e2e.csv': 7001,
        }


# ---------------------------------------------------------------------------
# 8. Recovery, worker termination & retry idempotency
# ---------------------------------------------------------------------------


class TestReleaseQualificationRecoveryAndIdempotency:
    """Verify deterministic job IDs, crash recovery, plan mismatch, and on_kill."""

    def test_submit_crash_recovery_reattaches_done_job_without_double_append(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setattr(recovery, '_read_airflow_version', lambda: '3.4.1')
        backend = FakeExternalBackend()
        backend.initial_state = 'succeeded'
        adapter = FakeAdapter(backend)

        store = RichStore()
        ctx_1 = {'task_state_store': store, 'ti': FakeTI(try_number=1)}
        ctx_2 = {'task_state_store': store, 'ti': FakeTI(try_number=2)}
        id_1 = extract_task_identity(ctx_1)
        id_2 = extract_task_identity(ctx_2)
        assert id_1 is not None
        assert id_2 is not None

        job_id_1 = build_deterministic_job_id(
            id_1, operation='bq_load', fingerprint='fp_load_v1', phase_key='main'
        )
        job_id_2 = build_deterministic_job_id(
            id_2, operation='bq_load', fingerprint='fp_load_v1', phase_key='main'
        )
        assert job_id_1 == job_id_2

        def _crash_after_submit(job_id: str | None) -> None:
            assert job_id == job_id_1
            backend.put(job_id, 'succeeded')
            raise SimulatedCrash('worker died before checkpoint write')

        backend.on_submit = _crash_after_submit
        req_1 = recovery.ReconciliationRequest(
            store=TaskStateCheckpointStore(ctx_1),
            identity=id_1,
            backend='bigquery',
            operation='bq_load',
            fingerprint='fp_load_v1',
        )
        with pytest.raises(SimulatedCrash):
            reconcile_external_job(req_1, adapter)
        assert store.data == {}
        assert len(backend.submit_calls) == 1

        backend.on_submit = None
        req_2 = recovery.ReconciliationRequest(
            store=TaskStateCheckpointStore(ctx_2),
            identity=id_2,
            backend='bigquery',
            operation='bq_load',
            fingerprint='fp_load_v1',
        )
        recovered = reconcile_external_job(req_2, adapter)
        assert recovered.reattached is True
        assert recovered.state == 'succeeded'
        assert recovered.job.job_id == job_id_1
        assert len(backend.submit_calls) == 1

    def test_recovery_plan_mismatch_error_when_sql_changes_on_retry(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setattr(recovery, '_read_airflow_version', lambda: '3.4.1')
        backend = FakeExternalBackend()
        adapter = FakeAdapter(backend)
        store = RichStore()
        ctx = {'task_state_store': store, 'ti': FakeTI(try_number=1)}
        identity = extract_task_identity(ctx)
        assert identity is not None
        cp_store = TaskStateCheckpointStore(ctx)

        plan_a = fingerprint_execution_plan(
            ExecutionPlanSpec(
                engine='bigquery',
                sql='SELECT id FROM ds.src_v1',
                write_mode='append',
            )
        )
        plan_b = fingerprint_execution_plan(
            ExecutionPlanSpec(
                engine='bigquery',
                sql='SELECT id, extra FROM ds.src_v2',
                write_mode='append',
            )
        )

        reconcile_external_job(
            recovery.ReconciliationRequest(
                store=cp_store,
                identity=identity,
                backend='bigquery',
                operation='append',
                plan_fingerprint=plan_a,
            ),
            adapter,
        )
        assert len(backend.submit_calls) == 1

        with pytest.raises(RecoveryPlanMismatchError) as exc_info:
            reconcile_external_job(
                recovery.ReconciliationRequest(
                    store=cp_store,
                    identity=identity,
                    backend='bigquery',
                    operation='append',
                    plan_fingerprint=plan_b,
                    reject_on_plan_mismatch=True,
                ),
                adapter,
            )
        assert PlanComponent.SQL in exc_info.value.changed_components
        assert len(backend.submit_calls) == 1

    def test_composite_transfer_interruption_retry_preserves_foreign_gcs_and_on_kill(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        store_gcs = GenGCSStore()
        foreign_obj = 'temp/postgres_to_bq/foreign_attempt/data.csv'
        store_gcs.put('staging-bkt', foreign_obj, b'foreign-untouched')
        foreign_gen = store_gcs.generation_of('staging-bkt', foreign_obj)

        client = CompositeBQClient(store_gcs)
        _seed_bq_source(
            client,
            table_id='test-project.analytics.dst',
            schema=[bq.SchemaField('id', 'INTEGER')],
        )
        client.table_rows['test-project.analytics.dst'] = [{'id': 0}]
        hook = GenGCSHook(store_gcs)
        _patch_bq(monkeypatch, client)
        _patch_gcs(monkeypatch, hook)
        _patch_sensor(monkeypatch)
        exports = _install_fake_pg_export(monkeypatch, store_gcs, export_format='csv')

        store = CrashStore(lambda key, _v: key == 'airsql:recovery:v1:bq_load')
        op = _pg_to_bq_op(export_format='csv', write_disposition='WRITE_APPEND')
        with pytest.raises(SimulatedCrash):
            op.execute(_composite_context(store, try_number=1))
        assert len(exports) == 1
        assert len(client.uri_loads) == 1
        first_job_id = client.uri_loads[0]['job_id']

        monkeypatch.setattr(
            PostgresToGCSOperator,
            'execute',
            lambda *a, **kw: pytest.fail('PG extraction must not rerun on retry'),
        )
        retry = _pg_to_bq_op(export_format='csv', write_disposition='WRITE_APPEND')
        _exc, trigger_kwargs, deferred_kwargs, rebuilt = _start_defer(
            retry, _composite_context(store, try_number=2), client
        )
        assert trigger_kwargs['job_id'] == first_job_id
        assert len(client.uri_loads) == 1

        payload = _drain(rebuilt)
        fresh = _pg_to_bq_op(export_format='csv', write_disposition='WRITE_APPEND')
        assert (
            fresh.execute_complete(
                _composite_context(store, try_number=2),
                event=payload,
                **deferred_kwargs,
            )
            == 'test-project.analytics.dst'
        )
        assert client.table_rows['test-project.analytics.dst'] == [
            {'id': 0},
            {'id': 1},
            {'id': 2},
        ]
        assert _decode_checkpoint(store, 'airsql:recovery:v1:transfer')['phase'] == (
            'completed'
        )
        assert store_gcs.exists('staging-bkt', foreign_obj)
        assert store_gcs.generation_of('staging-bkt', foreign_obj) == foreign_gen

        # on_kill cancels active BigQuery job only when cancel_on_kill=True
        kill_op = _pg_to_bq_op(cancel_on_kill=True)
        kill_op._active_bq_job = ('active-job-kill', 'test-project', 'us-central1')
        client.jobs['active-job-kill'] = client._make_job(
            job_id='active-job-kill', location='us-central1', force_state='RUNNING'
        )
        kill_op.on_kill()
        assert ('active-job-kill', 'test-project', 'us-central1') in (
            client.cancel_job_calls
        )

        no_kill_op = _pg_to_bq_op(cancel_on_kill=False)
        no_kill_op._active_bq_job = ('active-job-keep', 'test-project', 'us-central1')
        no_kill_op.on_kill()
        assert ('active-job-keep', 'test-project', 'us-central1') not in (
            client.cancel_job_calls
        )
