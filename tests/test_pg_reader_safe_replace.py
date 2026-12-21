"""Unit tests for reader-safe PostgreSQL snapshot replacement."""

from __future__ import annotations

import io
from types import SimpleNamespace
from typing import Any, cast

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

import airsql
from airsql import modes
from airsql.backends.postgres import PostgresBackend
from airsql.decorators import sql
from airsql.operators import SQLReplaceOperator
from airsql.staging import StagedCheck
from airsql.table import Table
from airsql.transfers._pg_copy import load_gcs_to_postgres
from airsql.transfers.bigquery_postgres import BigQueryToPostgresOperator
from airsql.transfers.gcs_postgres import GCSToPostgresOperator
from airsql.transfers.multi import MultiTransferOperator
from tests.conftest import FakeGCSHook, FakePGConn, FakePostgresHook


def _parquet_bytes(table: pa.Table) -> bytes:
    buf = io.BytesIO()
    pq.write_table(table, buf)
    return buf.getvalue()


def _gcs_op(**kwargs: Any) -> GCSToPostgresOperator:
    base: dict[str, Any] = {
        'task_id': 'reader_safe_load',
        'target_table_name': 'public.dst',
        'bucket_name': 'my-bucket',
        'object_name': 'data.parquet',
        'postgres_conn_id': 'postgres_conn',
    }
    base.update(kwargs)
    return GCSToPostgresOperator(**base)


def _bq_op(**kwargs: Any) -> BigQueryToPostgresOperator:
    base: dict[str, Any] = {
        'task_id': 'bq_reader_safe',
        'source_project_dataset_table': 'proj.ds.events',
        'destination_table': 'public.dst',
        'postgres_conn_id': 'postgres_conn',
        'gcs_bucket': 'my-bucket',
    }
    base.update(kwargs)
    return BigQueryToPostgresOperator(**base)


def _handler(
    *,
    table_exists: bool = True,
    pg_cols: tuple[tuple[str, str], ...] = (('id', 'int8'), ('name', 'text')),
    oid: int = 1234,
    relkind: str = 'r',
    pg_class_row: bool = True,
    try_lock_ok: bool = True,
    insert_rowcount: int = 2,
) -> Any:
    def _h(sql_text: str, params: Any) -> dict[str, Any]:
        _ = params
        if 'information_schema.tables' in sql_text:
            result: dict[str, Any] = {'rows': [(table_exists,)]}
        elif 'information_schema.columns' in sql_text:
            result = {'rows': list(pg_cols)}
        elif 'FROM pg_class c' in sql_text:
            result = {'rows': [(oid, relkind)] if pg_class_row else []}
        elif 'pg_try_advisory_xact_lock' in sql_text:
            result = {'rows': [(try_lock_ok,)]}
        elif 'pg_advisory_xact_lock' in sql_text:
            result = {'rows': []}
        elif sql_text.startswith('INSERT INTO'):
            result = {'rowcount': insert_rowcount}
        else:
            result = {'rowcount': 0}
        return result

    return _h


def _load(
    pg_conn: FakePGConn,
    gcs: FakeGCSHook,
    object_name: str,
    *,
    strategy: modes.LoadStrategy | None = None,
    table_creation: modes.TableCreation | None = None,
    source_schema: dict[str, str] | None = None,
) -> modes.OperationSummary:
    return load_gcs_to_postgres(
        cast('Any', FakePostgresHook('postgres_conn', pg_conn)),
        cast('Any', gcs),
        'public.dst',
        'bkt',
        object_name,
        strategy if strategy is not None else modes.LoadReaderSafeReplace(),
        table_creation if table_creation is not None else modes.RequireExisting(),
        source_schema=source_schema,
    )


def _sqls(pg_conn: FakePGConn) -> list[str]:
    return [q for q, _ in pg_conn.executed]


class TestExportsAndOperatorDefaults:
    """Verify exports, backward compatibility, and option forwarding."""

    def test_public_exports_and_invalid_writer_lock(self) -> None:
        assert (
            airsql.ConcurrentSnapshotReplaceError
            is modes.ConcurrentSnapshotReplaceError
        )
        assert airsql.LoadReaderSafeReplace is modes.LoadReaderSafeReplace
        assert 'ConcurrentSnapshotReplaceError' in airsql.__all__
        assert 'LoadReaderSafeReplace' in airsql.__all__
        with pytest.raises(ValueError, match='Invalid writer_lock'):
            modes.LoadReaderSafeReplace(writer_lock=cast('Any', 'bogus'))

    def test_gcs_replace_modes_keep_backward_compatible_strategy(self) -> None:
        default = _gcs_op(replace=True)
        assert isinstance(default.strategy, modes.LoadReplace)
        assert default.replace_mode is None
        assert default.replace_writer_lock is None
        assert default.allow_empty_snapshot is None

        truncate = _gcs_op(replace=True, replace_mode='truncate')
        assert isinstance(truncate.strategy, modes.LoadReplace)
        assert truncate.replace_mode == 'truncate'

        reader_safe = _gcs_op(replace=True, replace_mode='reader_safe')
        assert isinstance(reader_safe.strategy, modes.LoadReaderSafeReplace)
        assert reader_safe.strategy == modes.LoadReaderSafeReplace(
            writer_lock='serialize', allow_empty_snapshot=True
        )

        configured = _gcs_op(
            replace=True,
            replace_mode='reader_safe',
            replace_writer_lock='fail_fast',
            allow_empty_snapshot=False,
        )
        assert configured.strategy == modes.LoadReaderSafeReplace(
            writer_lock='fail_fast', allow_empty_snapshot=False
        )

    def test_bq_defaults_stay_replace_true_with_mode_none(self) -> None:
        op = _bq_op()
        assert op.replace is True
        assert op.replace_mode is None
        assert op.replace_writer_lock is None
        assert op.allow_empty_snapshot is None

    def test_bq_reader_safe_binds_and_forwards_all_options(self) -> None:
        op = _bq_op(
            replace_mode='reader_safe',
            replace_writer_lock='fail_fast',
            allow_empty_snapshot=False,
        )
        kwargs = op._load_kwargs({'id': 'INT64'})
        assert kwargs['replace'] is True
        assert kwargs['replace_mode'] == 'reader_safe'
        assert kwargs['replace_writer_lock'] == 'fail_fast'
        assert kwargs['allow_empty_snapshot'] is False

        child = GCSToPostgresOperator(
            target_table_name=op.destination_table,
            bucket_name=op.gcs_bucket,
            object_name=['part-000.parquet'],
            **kwargs,
        )
        assert isinstance(child.strategy, modes.LoadReaderSafeReplace)
        assert child.strategy.writer_lock == 'fail_fast'
        assert child.strategy.allow_empty_snapshot is False

    def test_gcs_strategy_revalidates_mutated_options_before_execute(self) -> None:
        mutated_lock = _gcs_op(replace=True, replace_mode='reader_safe')
        mutated_lock.replace_writer_lock = cast('Any', 'bogus')
        with pytest.raises(ValueError, match='Invalid replace_writer_lock'):
            mutated_lock.execute({})

        mutated_ddl = _gcs_op(replace=True, replace_mode='reader_safe')
        mutated_ddl.create_if_missing = True
        with pytest.raises(ValueError, match='does not allow target DDL'):
            mutated_ddl.execute({})


class TestReplaceOptionValidation:
    """Verify validation matrix on GCS and BigQuery operators."""

    @pytest.mark.parametrize('factory', [_gcs_op, _bq_op])
    @pytest.mark.parametrize(
        'kwargs',
        [
            {'replace_mode': 'bogus'},
            {'replace': False, 'replace_mode': 'reader_safe'},
            {'replace': False, 'replace_mode': 'truncate'},
            {
                'replace': True,
                'replace_mode': 'reader_safe',
                'replace_writer_lock': 'bogus',
            },
            {'replace': True, 'replace_writer_lock': 'serialize'},
            {
                'replace': True,
                'replace_mode': 'truncate',
                'replace_writer_lock': 'serialize',
            },
            {'replace': True, 'allow_empty_snapshot': True},
            {
                'replace': True,
                'replace_mode': 'truncate',
                'allow_empty_snapshot': False,
            },
            {
                'replace': True,
                'replace_mode': 'reader_safe',
                'create_if_missing': True,
            },
            {
                'replace': True,
                'replace_mode': 'reader_safe',
                'create_if_empty': True,
            },
            {'replace': True, 'replace_mode': 'reader_safe', 'evolve_schema': True},
            {
                'replace': True,
                'replace_mode': 'reader_safe',
                'conflict_columns': ['id'],
            },
            {
                'replace': True,
                'replace_mode': 'reader_safe',
                'partition_column': 'dt',
            },
            {
                'replace': True,
                'replace_mode': 'reader_safe',
                'delete_where': "dt = '2026-01-01'",
            },
        ],
    )
    def test_rejects_invalid_replace_options(self, factory: Any, kwargs: Any) -> None:
        with pytest.raises(ValueError):
            factory(**kwargs)

    def test_execute_forwards_source_schema_only_for_reader_safe(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        captured: list[dict[str, Any]] = []

        def _fake_load(
            pg: Any,
            gcs: Any,
            tbl: Any,
            bkt: Any,
            obj: Any,
            strat: Any,
            tc: Any,
            bsz: Any,
            gp: Any,
            lto: Any,
            sto: Any,
            *,
            log: Any = None,
            **extra: Any,
        ) -> modes.OperationSummary:
            _ = (pg, gcs, tbl, bkt, obj, strat, tc, bsz, gp, lto, sto, log)
            captured.append(extra)
            return modes.OperationSummary('reader_safe_replace')

        monkeypatch.setattr(
            'airsql.transfers.gcs_postgres.load_gcs_to_postgres', _fake_load
        )
        _gcs_op(
            replace=True, replace_mode='reader_safe', source_schema={'id': 'INT64'}
        ).execute({})
        _gcs_op(replace=True, replace_mode='reader_safe').execute({})
        _gcs_op(replace=True, source_schema={'id': 'INT64'}).execute({})
        assert captured == [
            {'source_schema': {'id': 'INT64'}},
            {},
            {},
        ]

    def test_multi_transfer_accepts_reader_safe_options(self) -> None:
        op = MultiTransferOperator(
            task_id='multi_reader_safe',
            transfers=[
                {
                    'direction': 'gcs_to_postgres',
                    'target_table_name': 'public.gcs_dst',
                    'bucket_name': 'raw-bkt',
                    'object_name': 'users.parquet',
                    'postgres_conn_id': 'pg_conn',
                    'replace': True,
                    'replace_mode': 'reader_safe',
                    'replace_writer_lock': 'fail_fast',
                    'allow_empty_snapshot': False,
                },
                {
                    'direction': 'bigquery_to_postgres',
                    'source_project_dataset_table': 'proj.ds.events',
                    'destination_table': 'public.bq_dst',
                    'postgres_conn_id': 'pg_conn',
                    'gcs_bucket': 'staging-bkt',
                    'replace_mode': 'reader_safe',
                    'replace_writer_lock': 'serialize',
                    'allow_empty_snapshot': True,
                },
            ],
        )
        cfg_gcs = op._resolved_items[0][1]
        assert cfg_gcs['replace_mode'] == 'reader_safe'
        assert cfg_gcs['replace_writer_lock'] == 'fail_fast'
        assert cfg_gcs['allow_empty_snapshot'] is False
        cfg_bq = op._resolved_items[1][1]
        assert cfg_bq['replace_mode'] == 'reader_safe'
        assert cfg_bq['replace_writer_lock'] == 'serialize'
        assert cfg_bq['allow_empty_snapshot'] is True


class TestReaderSafeEngine:
    """Verify lock behavior, SQL sequence, summaries, and empty snapshots."""

    def test_rejects_create_table_before_any_io(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setattr(
            'airsql.transfers._pg_copy.PostgresHook',
            lambda *a, **kw: pytest.fail('PostgresHook must not be constructed'),
        )
        monkeypatch.setattr(
            'airsql.transfers._pg_copy.GCSHook',
            lambda *a, **kw: pytest.fail('GCSHook must not be constructed'),
        )
        with pytest.raises(ValueError, match='does not allow target DDL'):
            load_gcs_to_postgres(
                'postgres_conn',
                'google_cloud_default',
                'public.dst',
                'bkt',
                'data.parquet',
                modes.LoadReaderSafeReplace(),
                modes.CreateTable(),
            )

    def test_rejects_missing_target_and_non_table_relkind(self) -> None:
        gcs = FakeGCSHook()
        data = pa.table({'id': [1, 2], 'name': ['a', 'b']})
        gcs.store[('bkt', 'data.parquet')] = _parquet_bytes(data)

        missing = FakePGConn(query_handler=_handler(table_exists=False))
        with pytest.raises(ValueError, match='missing'):
            _load(missing, gcs, 'data.parquet')
        assert not any('DELETE FROM' in q for q in _sqls(missing))

        view = FakePGConn(query_handler=_handler(relkind='v'))
        with pytest.raises(ValueError, match='regular or partitioned table'):
            _load(view, gcs, 'data.parquet')
        assert not any('DELETE FROM' in q for q in _sqls(view))
        assert not view.copy_statements

        no_row = FakePGConn(query_handler=_handler(pg_class_row=False))
        with pytest.raises(ValueError, match='missing'):
            _load(no_row, gcs, 'data.parquet')
        assert not any('DELETE FROM' in q for q in _sqls(no_row))

    def test_serialize_uses_advisory_xact_lock(self) -> None:
        gcs = FakeGCSHook()
        data = pa.table({'id': [1, 2], 'name': ['a', 'b']})
        gcs.store[('bkt', 'data.parquet')] = _parquet_bytes(data)
        pg_conn = FakePGConn(query_handler=_handler(insert_rowcount=2))
        summary = _load(pg_conn, gcs, 'data.parquet')
        assert summary.rows_loaded == 2
        locks = [(q, p) for q, p in pg_conn.executed if 'advisory_xact_lock' in q]
        assert len(locks) == 1
        sql, params = locks[0]
        assert sql == 'SELECT pg_advisory_xact_lock(%s)'
        assert isinstance(params, tuple)
        key = params[0]
        assert isinstance(key, int)
        assert 0 < key <= (1 << 63) - 1

    def test_fail_fast_lock_contention_raises_and_blocks_writes(self) -> None:
        gcs = FakeGCSHook()
        data = pa.table({'id': [1, 2], 'name': ['a', 'b']})
        gcs.store[('bkt', 'data.parquet')] = _parquet_bytes(data)
        strategy = modes.LoadReaderSafeReplace(writer_lock='fail_fast')

        blocked = FakePGConn(query_handler=_handler(try_lock_ok=False))
        with pytest.raises(airsql.ConcurrentSnapshotReplaceError):
            _load(blocked, gcs, 'data.parquet', strategy=strategy)
        assert any('pg_try_advisory_xact_lock' in q for q in _sqls(blocked))
        assert not any('DELETE FROM' in q for q in _sqls(blocked))
        assert not any('CREATE TEMP TABLE' in q for q in _sqls(blocked))
        assert not blocked.copy_statements

        acquired = FakePGConn(query_handler=_handler(try_lock_ok=True))
        summary = _load(acquired, gcs, 'data.parquet', strategy=strategy)
        assert summary.rows_loaded == 2
        assert any('DELETE FROM' in q for q in _sqls(acquired))

    def test_lock_key_for_large_oid_uses_unsigned_32_bit_tail(self) -> None:
        gcs = FakeGCSHook()
        data = pa.table({'id': [1], 'name': ['a']})
        gcs.store[('bkt', 'data.parquet')] = _parquet_bytes(data)
        oid = 3_000_000_000
        pg_conn = FakePGConn(query_handler=_handler(oid=oid, insert_rowcount=1))
        _load(pg_conn, gcs, 'data.parquet')
        params = next(p for q, p in pg_conn.executed if 'pg_advisory_xact_lock' in q)
        key = params[0]
        assert isinstance(key, int)
        assert 0 < key <= (1 << 63) - 1
        assert key & 0xFFFFFFFF == oid

    def test_sql_sequence_avoids_ddl_and_truncate(self) -> None:
        gcs = FakeGCSHook()
        data = pa.table({'id': [1, 2], 'name': ['a', 'b']})
        gcs.store[('bkt', 'data.parquet')] = _parquet_bytes(data)
        pg_conn = FakePGConn(query_handler=_handler(insert_rowcount=2))
        summary = _load(pg_conn, gcs, 'data.parquet')

        assert summary.operation_type == 'reader_safe_replace'
        assert summary.rows_extracted == 2
        assert summary.rows_loaded == 2
        assert summary.rows_skipped == 0
        assert summary.format_used == 'parquet'

        sqls = _sqls(pg_conn)
        upper = [q.upper() for q in sqls]
        assert not any('TRUNCATE' in q for q in upper)
        assert not any('ALTER TABLE' in q for q in upper)
        assert not any('DROP TABLE' in q for q in upper)
        assert not any('RENAME' in q for q in upper)
        assert not any('CREATE TABLE' in q for q in upper)

        create_idx = next(
            idx
            for idx, q in enumerate(sqls)
            if 'CREATE TEMP TABLE' in q
            and 'ON COMMIT DROP AS SELECT' in q
            and 'FROM "public"."dst"' in q
            and 'WITH NO DATA' in q
            and 'COPY' not in q
        )
        delete_idx = next(
            idx
            for idx, q in enumerate(sqls)
            if q.startswith('DELETE FROM "public"."dst"')
        )
        insert_idx = next(
            idx
            for idx, q in enumerate(sqls)
            if q.startswith('INSERT INTO "public"."dst"')
        )
        assert create_idx < delete_idx < insert_idx
        insert_sql = sqls[insert_idx]
        assert 'SELECT' in insert_sql
        assert 'FROM "_snap_' in insert_sql
        assert len(pg_conn.copy_statements) == 1
        copy_sql = pg_conn.copy_statements[0]
        assert copy_sql.startswith('COPY "_snap_')
        assert '"public"."dst"' not in copy_sql

    def test_summary_reports_trigger_reduced_inserts_and_zero_insert_aborts(
        self,
    ) -> None:
        gcs = FakeGCSHook()
        data = pa.table({'id': [1, 2], 'name': ['a', 'b']})
        gcs.store[('bkt', 'data.parquet')] = _parquet_bytes(data)

        reduced = FakePGConn(query_handler=_handler(insert_rowcount=1))
        summary = _load(reduced, gcs, 'data.parquet')
        assert summary.operation_type == 'reader_safe_replace'
        assert summary.rows_extracted == 2
        assert summary.rows_loaded == 1
        assert summary.rows_skipped == 1

        zero = FakePGConn(query_handler=_handler(insert_rowcount=0))
        with pytest.raises(ValueError, match='0 rows were inserted'):
            _load(zero, gcs, 'data.parquet')

    @pytest.mark.parametrize(
        ('object_name', 'payload', 'source_schema'),
        [
            (
                'empty.parquet',
                _parquet_bytes(
                    pa.table({
                        'id': pa.array([], type=pa.int64()),
                        'name': pa.array([], type=pa.string()),
                    })
                ),
                None,
            ),
            ('empty.csv', b'id,name\n', None),
            (
                'empty.jsonl',
                b'',
                {'id': 'INT64', 'name': 'STRING'},
            ),
        ],
    )
    def test_empty_snapshot_deletes_target_without_truncate(
        self,
        object_name: str,
        payload: bytes,
        source_schema: dict[str, str] | None,
    ) -> None:
        gcs = FakeGCSHook()
        gcs.store[('bkt', object_name)] = payload
        pg_conn = FakePGConn(query_handler=_handler())
        summary = _load(pg_conn, gcs, object_name, source_schema=source_schema)
        assert summary.operation_type == 'reader_safe_replace'
        assert summary.rows_loaded == 0
        sqls = _sqls(pg_conn)
        assert any(q.startswith('DELETE FROM "public"."dst"') for q in sqls)
        assert not any('TRUNCATE' in q.upper() for q in sqls)
        assert not pg_conn.copy_statements

    @pytest.mark.parametrize(
        ('object_name', 'payload', 'source_schema'),
        [
            ('empty.csv', b'', {'id': 'INT64', 'name': 'STRING'}),
            ('empty.jsonl', b'', None),
            (
                'mismatch.parquet',
                _parquet_bytes(pa.table({'other': pa.array([], type=pa.int64())})),
                None,
            ),
            (
                'badtype.parquet',
                _parquet_bytes(
                    pa.table({
                        'id': pa.array([], type=pa.list_(pa.int64())),
                        'name': pa.array([], type=pa.string()),
                    })
                ),
                None,
            ),
        ],
    )
    def test_invalid_empty_snapshot_rejected_before_delete(
        self,
        object_name: str,
        payload: bytes,
        source_schema: dict[str, str] | None,
    ) -> None:
        gcs = FakeGCSHook()
        gcs.store[('bkt', object_name)] = payload
        pg_conn = FakePGConn(query_handler=_handler())
        with pytest.raises(ValueError):
            _load(pg_conn, gcs, object_name, source_schema=source_schema)
        assert not any('DELETE FROM' in q for q in _sqls(pg_conn))

    def test_empty_snapshot_rejected_when_not_allowed(self) -> None:
        gcs = FakeGCSHook()
        gcs.store[('bkt', 'empty.parquet')] = _parquet_bytes(
            pa.table({
                'id': pa.array([], type=pa.int64()),
                'name': pa.array([], type=pa.string()),
            })
        )
        pg_conn = FakePGConn(query_handler=_handler())
        strategy = modes.LoadReaderSafeReplace(allow_empty_snapshot=False)
        with pytest.raises(ValueError, match='allow_empty_snapshot=False'):
            _load(pg_conn, gcs, 'empty.parquet', strategy=strategy)
        assert not any('DELETE FROM' in q for q in _sqls(pg_conn))


class TestStagedReaderSafeReplace:
    """Verify staged validation integration with reader_safe PostgreSQL replace."""

    @staticmethod
    def _staged_pg_handler(
        *,
        oid: int = 1234,
        try_lock_ok: bool = True,
        staged_rows: int = 2,
        insert_rowcount: int = 2,
    ) -> Any:
        prefix_rows: tuple[tuple[str, dict[str, Any]], ...] = (
            (
                'SELECT table_schema FROM information_schema.tables',
                {'rows': [('pg_temp_1',)]},
            ),
            (
                'SELECT EXISTS (SELECT 1 FROM information_schema.tables',
                {'rows': [(True,)]},
            ),
            (
                'SELECT column_name, data_type FROM information_schema.columns',
                {'rows': [('id', 'int8'), ('name', 'text')]},
            ),
            ('SELECT c.oid, c.relkind FROM pg_class c', {'rows': [(oid, 'r')]}),
            ('SELECT pg_try_advisory_xact_lock', {'rows': [(try_lock_ok,)]}),
            (
                'SELECT * FROM (',
                {
                    'description': [
                        SimpleNamespace(name='id'),
                        SimpleNamespace(name='name'),
                    ]
                },
            ),
            ('CREATE TEMP TABLE', {'rowcount': staged_rows}),
            (
                'SELECT COUNT(*)',
                {'description': [SimpleNamespace(name='ok')], 'rows': [(True,)]},
            ),
            ('INSERT INTO "public"."dst"', {'rowcount': insert_rowcount}),
        )

        def _h(sql_text: str, _params: Any) -> dict[str, Any]:
            for prefix, reply in prefix_rows:
                if sql_text.startswith(prefix):
                    return reply
            return {'rows': [], 'rowcount': 0}

        return _h

    def test_decorator_and_operator_preserve_reader_safe_run_check_and_promote_in_place(
        self, monkeypatch: pytest.MonkeyPatch, conn_registry: dict[str, str]
    ) -> None:
        _ = conn_registry
        dst = Table(conn_id='postgres_conn', table_name='public.dst')

        @sql.replace(
            output_table=dst,
            source_conn='postgres_conn',
            method='reader_safe',
            checks=[
                StagedCheck(
                    name='row_count',
                    sql='SELECT COUNT(*) > 0 FROM {{ candidate }}',
                )
            ],
        )
        def build_dst() -> str:
            return "SELECT 1 AS id, 'a' AS name"

        dec_op = cast('SQLReplaceOperator', cast('Any', build_dst()).operator)
        assert isinstance(dec_op, SQLReplaceOperator)
        assert isinstance(dec_op.mode, modes.Replace)
        assert dec_op.mode.reader_safe is True
        assert dec_op.staged_validation is not None

        for op in (
            dec_op,
            SQLReplaceOperator(
                task_id='direct_rs_staged',
                sql="SELECT 1 AS id, 'a' AS name",
                output_table=dst,
                source_conn='postgres_conn',
                replace_mode='reader_safe',
                checks=[
                    StagedCheck(
                        name='row_count',
                        sql='SELECT COUNT(*) > 0 FROM {{ candidate }}',
                    )
                ],
            ),
        ):
            assert isinstance(op.mode, modes.Replace)
            assert op.mode.reader_safe is True

            pg_conn = FakePGConn(query_handler=self._staged_pg_handler())
            monkeypatch.setattr(
                PostgresBackend,
                '_get_hook',
                lambda self, c=pg_conn: FakePostgresHook(self.conn_id, c),
            )
            res = op.execute({})
            assert res == str(dst)
            assert op.last_staged_result is not None
            assert op.last_staged_result.strategy == 'in_place'
            assert op.last_staged_result.promoted is True
            assert len(op.last_staged_result.pre_publish_results) == 1
            assert op.last_staged_result.pre_publish_results[0].passed is True

            sqls = _sqls(pg_conn)
            assert any(q.startswith('SELECT COUNT(*) > 0 FROM') for q in sqls)
            assert any(q.startswith('DELETE FROM "public"."dst"') for q in sqls)
            assert any(q.startswith('INSERT INTO "public"."dst"') for q in sqls)
            upper = [q.upper() for q in sqls]
            assert not any('ALTER TABLE' in q and 'RENAME' in q for q in upper)
            assert not any('DROP TABLE "PUBLIC"."DST"' in q for q in upper)

    def test_reader_safe_refuses_swap_publication_strategy(self) -> None:
        dst = Table(conn_id='postgres_conn', table_name='public.dst')
        with pytest.raises(
            ValueError, match="publication_strategy='swap' is incompatible"
        ):
            SQLReplaceOperator(
                task_id='rs_swap_op',
                sql='SELECT 1 AS id',
                output_table=dst,
                source_conn='postgres_conn',
                replace_mode='reader_safe',
                publication_strategy='swap',
            )

        @sql.replace(
            output_table=dst,
            source_conn='postgres_conn',
            method='reader_safe',
            publication_strategy='swap',
        )
        def bad_swap() -> str:
            return 'SELECT 1 AS id'

        with pytest.raises(
            ValueError, match="publication_strategy='swap' is incompatible"
        ):
            bad_swap()

    def test_staged_reader_safe_fail_fast_lock_and_allow_empty_snapshot_false(
        self, monkeypatch: pytest.MonkeyPatch, conn_registry: dict[str, str]
    ) -> None:
        _ = conn_registry
        dst = Table(conn_id='postgres_conn', table_name='public.dst')

        locked_conn = FakePGConn(
            query_handler=self._staged_pg_handler(try_lock_ok=False)
        )
        monkeypatch.setattr(
            PostgresBackend,
            '_get_hook',
            lambda self: FakePostgresHook(self.conn_id, locked_conn),
        )
        lock_op = SQLReplaceOperator(
            task_id='rs_fail_fast',
            sql="SELECT 1 AS id, 'a' AS name",
            output_table=dst,
            source_conn='postgres_conn',
            replace_mode='reader_safe',
            replace_writer_lock='fail_fast',
            checks=[
                StagedCheck(
                    name='row_count',
                    sql='SELECT COUNT(*) > 0 FROM {{ candidate }}',
                )
            ],
        )
        with pytest.raises(modes.ConcurrentSnapshotReplaceError):
            lock_op.execute({})
        assert not any(
            q.startswith('DELETE FROM "public"."dst"') for q in _sqls(locked_conn)
        )

        empty_conn = FakePGConn(
            query_handler=self._staged_pg_handler(staged_rows=0, insert_rowcount=0)
        )
        monkeypatch.setattr(
            PostgresBackend,
            '_get_hook',
            lambda self: FakePostgresHook(self.conn_id, empty_conn),
        )
        empty_op = SQLReplaceOperator(
            task_id='rs_no_empty',
            sql="SELECT 1 AS id, 'a' AS name WHERE false",
            output_table=dst,
            source_conn='postgres_conn',
            replace_mode='reader_safe',
            allow_empty_snapshot=False,
            checks=[
                StagedCheck(
                    name='ok',
                    sql='SELECT COUNT(*) >= 0 FROM {{ candidate }}',
                )
            ],
        )
        with pytest.raises(ValueError, match='allow_empty_snapshot=False'):
            empty_op.execute({})
        assert not any(
            q.startswith('DELETE FROM "public"."dst"') for q in _sqls(empty_conn)
        )
