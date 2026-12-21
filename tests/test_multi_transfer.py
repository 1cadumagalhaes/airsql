"""Unit tests for MultiTransferOperator and Wave 2/3 public exports."""

from __future__ import annotations

import logging
import re
import sys
from types import SimpleNamespace
from typing import Any, cast

import pytest
from airflow.sdk import DAG, Asset, BaseOperator
from airflow.sdk.exceptions import AirflowSkipException, TaskDeferred

import airsql
import airsql.transfers as transfers_pkg
import airsql.transfers.multi as multi_module
from airsql.modes import OperationSummary
from airsql.transfers._common import lookback_where
from airsql.transfers._pg_copy import ExportResult
from airsql.transfers.bigquery_ops import (
    BigQueryCopyTableOperator,
    BigQueryLoadRecordsOperator,
)
from airsql.transfers.bigquery_postgres import BigQueryToPostgresOperator
from airsql.transfers.gcs_postgres import GCSToPostgresOperator
from airsql.transfers.multi import (
    AmbiguousNonIdempotentRetryError,
    CheckpointPlanMismatchError,
    MultiTransferCheckpointError,
    MultiTransferOperator,
)
from airsql.transfers.postgres_bigquery import PostgresToBigQueryOperator
from airsql.transfers.postgres_gcs import PostgresToGCSOperator


def _sample_bq_to_pg(**overrides: Any) -> dict[str, Any]:
    base: dict[str, Any] = {
        'direction': 'bigquery_to_postgres',
        'source_project_dataset_table': 'proj.ds.events',
        'destination_table': 'public.events',
        'postgres_conn_id': 'pg_conn',
        'gcs_bucket': 'staging-bkt',
    }
    base.update(overrides)
    return base


def _sample_pg_to_bq(**overrides: Any) -> dict[str, Any]:
    base: dict[str, Any] = {
        'direction': 'postgres_to_bigquery',
        'source_project_dataset_table': 'public.orders',
        'destination_project_dataset_table': 'proj.ds.orders',
        'postgres_conn_id': 'pg_conn',
        'gcs_bucket': 'staging-bkt',
    }
    base.update(overrides)
    return base


def _sample_gcs_to_pg(**overrides: Any) -> dict[str, Any]:
    base: dict[str, Any] = {
        'direction': 'gcs_to_postgres',
        'target_table_name': 'public.users',
        'bucket_name': 'raw-bkt',
        'object_name': 'users.parquet',
        'postgres_conn_id': 'pg_conn',
        'replace': True,
    }
    base.update(overrides)
    return base


def _sample_pg_to_gcs(**overrides: Any) -> dict[str, Any]:
    base: dict[str, Any] = {
        'direction': 'postgres_to_gcs',
        'source_table': 'public.invoices',
        'bucket_name': 'export-bkt',
        'object_name': 'invoices.csv',
        'postgres_conn_id': 'pg_conn',
    }
    base.update(overrides)
    return base


class TestWaveExports:
    """Verify Wave 2/3 public symbols on airsql and airsql.transfers."""

    def test_top_level_and_subpackage_exports(self) -> None:
        assert airsql.lookback_where is lookback_where
        assert 'lookback_where' in airsql.__all__

        assert transfers_pkg.lookback_where is lookback_where
        assert transfers_pkg.MultiTransferOperator is MultiTransferOperator
        assert transfers_pkg.BigQueryCopyTableOperator is BigQueryCopyTableOperator
        assert transfers_pkg.BigQueryLoadRecordsOperator is BigQueryLoadRecordsOperator
        for symbol in (
            'BigQueryCopyTableOperator',
            'BigQueryLoadRecordsOperator',
            'BigQueryToPostgresOperator',
            'GCSToPostgresOperator',
            'MultiTransferOperator',
            'PostgresToBigQueryOperator',
            'PostgresToGCSOperator',
            'lookback_where',
        ):
            assert symbol in transfers_pkg.__all__

        missing_attr = 'DoesNotExistOperator'
        with pytest.raises(AttributeError):
            _ = getattr(transfers_pkg, missing_attr)

    def test_checkpoint_exception_exports_and_inheritance(self) -> None:
        assert transfers_pkg.MultiTransferCheckpointError is (
            multi_module.MultiTransferCheckpointError
        )
        assert transfers_pkg.CheckpointPlanMismatchError is (
            multi_module.CheckpointPlanMismatchError
        )
        assert transfers_pkg.AmbiguousNonIdempotentRetryError is (
            multi_module.AmbiguousNonIdempotentRetryError
        )
        assert issubclass(MultiTransferCheckpointError, RuntimeError)
        assert issubclass(CheckpointPlanMismatchError, MultiTransferCheckpointError)
        assert issubclass(
            AmbiguousNonIdempotentRetryError, MultiTransferCheckpointError
        )
        for symbol in (
            'MultiTransferCheckpointError',
            'CheckpointPlanMismatchError',
            'AmbiguousNonIdempotentRetryError',
        ):
            assert symbol in transfers_pkg.__all__
            assert symbol in multi_module.__all__


class TestMultiTransferValidation:
    """Verify parse-time validation, DAG isolation, warnings, and asset lineage."""

    @pytest.mark.parametrize(
        'bad_transfers',
        [
            [],
            'bigquery_to_postgres',
            b'bytes',
            {'direction': 'bigquery_to_postgres'},
            None,
            123,
        ],
    )
    def test_rejects_empty_or_non_sequence_transfers(self, bad_transfers: Any) -> None:
        with pytest.raises(ValueError, match='non-empty sequence'):
            MultiTransferOperator(task_id='bad', transfers=bad_transfers)

    def test_rejects_non_mapping_item(self) -> None:
        with pytest.raises(TypeError, match='must be a mapping'):
            MultiTransferOperator(
                task_id='bad_item_type',
                transfers=[cast('Any', 'not_a_mapping')],
            )

    def test_rejects_xcom_arg_transfers(self) -> None:
        class _XComSource(BaseOperator):
            def execute(self, context: Any) -> None:
                _ = context

        with DAG('xcom_arg_dag', schedule=None):
            source = _XComSource(task_id='source')
        with pytest.raises(ValueError, match='XComArg is not supported'):
            MultiTransferOperator(
                task_id='xcom_transfers',
                transfers=cast('Any', source.output),
            )

    def test_rejects_invalid_on_item_failure(self) -> None:
        with pytest.raises(ValueError, match='Invalid on_item_failure'):
            MultiTransferOperator(
                task_id='bad_mode',
                transfers=[_sample_gcs_to_pg()],
                on_item_failure=cast('Any', 'ignore'),
            )

    def test_rejects_bad_direction(self) -> None:
        with pytest.raises(ValueError, match='Unknown transfer direction'):
            MultiTransferOperator(
                task_id='bad_dir',
                transfers=[{'direction': 'mysql_to_pg'}],
            )

    def test_rejects_unknown_item_key_naming_key_and_direction(self) -> None:
        with pytest.raises(ValueError, match=r'dest_table.*bigquery_to_postgres'):
            MultiTransferOperator(
                task_id='bad_item_key',
                transfers=[_sample_bq_to_pg(dest_table='public.oops')],
            )

    def test_rejects_unknown_shared_default_key(self) -> None:
        with pytest.raises(ValueError, match='Unknown shared transfer parameter'):
            MultiTransferOperator(
                task_id='bad_shared',
                transfers=[_sample_gcs_to_pg()],
                nonexistent_kwarg=True,
            )

    def test_rejects_shared_key_accepted_by_no_used_transfer(self) -> None:
        with pytest.raises(ValueError, match='dataset_location'):
            MultiTransferOperator(
                task_id='unused_shared',
                transfers=[_sample_gcs_to_pg()],
                dataset_location='EU',
            )

    def test_shared_defaults_filter_per_direction_and_allow_item_override(self) -> None:
        op = MultiTransferOperator(
            task_id='shared_ok',
            postgres_conn_id='shared_pg',
            gcp_conn_id='shared_gcp',
            gcs_bucket='shared-bkt',
            batch_size=10_000,
            dataset_location='EU',
            retries=3,
            transfers=[
                {
                    'direction': 'bigquery_to_postgres',
                    'source_project_dataset_table': 'proj.ds.a',
                    'destination_table': 'public.a',
                },
                {
                    'direction': 'postgres_to_bigquery',
                    'source_project_dataset_table': 'public.b',
                    'destination_project_dataset_table': 'proj.ds.b',
                    'postgres_conn_id': 'override_pg',
                },
                {
                    'direction': 'postgres_to_gcs',
                    'source_table': 'public.c',
                    'bucket_name': 'out-bkt',
                    'object_name': 'c.csv',
                },
            ],
        )
        assert op.retries == 3
        assert len(op._resolved_items) == 3
        _, cfg0, _ = op._resolved_items[0]
        _, cfg1, _ = op._resolved_items[1]
        _, cfg2, _ = op._resolved_items[2]
        assert cfg0['postgres_conn_id'] == 'shared_pg'
        assert 'dataset_location' not in cfg0
        assert cfg1['postgres_conn_id'] == 'override_pg'
        assert cfg1['dataset_location'] == 'EU'
        assert 'gcs_bucket' not in cfg2
        assert cfg2['batch_size'] == 10_000

        op_shared_loc = MultiTransferOperator(
            task_id='shared_location_alias',
            postgres_conn_id='shared_pg',
            gcp_conn_id='shared_gcp',
            gcs_bucket='shared-bkt',
            location='EU',
            transfers=[
                {
                    'direction': 'bigquery_to_postgres',
                    'source_project_dataset_table': 'proj.ds.a',
                    'destination_table': 'public.a',
                },
                {
                    'direction': 'postgres_to_bigquery',
                    'source_project_dataset_table': 'public.b',
                    'destination_project_dataset_table': 'proj.ds.b',
                },
            ],
        )
        assert op_shared_loc._resolved_items[0][1]['location'] == 'EU'
        assert op_shared_loc._resolved_items[1][1]['location'] == 'EU'

    def test_rejects_duplicate_pg_destination_with_normalization(self) -> None:
        with pytest.raises(ValueError, match='Duplicate destination'):
            MultiTransferOperator(
                task_id='dup_pg',
                postgres_conn_id='pg_conn',
                transfers=[
                    _sample_bq_to_pg(destination_table='public.users'),
                    _sample_gcs_to_pg(target_table_name='users'),
                ],
            )

    def test_rejects_duplicate_bq_destination(self) -> None:
        with pytest.raises(ValueError, match='Duplicate destination'):
            MultiTransferOperator(
                task_id='dup_bq',
                transfers=[
                    _sample_pg_to_bq(
                        source_project_dataset_table='public.a',
                        destination_project_dataset_table='proj.ds.out',
                    ),
                    _sample_pg_to_bq(
                        source_project_dataset_table='public.b',
                        destination_project_dataset_table='proj.ds.out',
                    ),
                ],
            )

    def test_rejects_duplicate_gcs_destination_with_aliases(self) -> None:
        with pytest.raises(ValueError, match='Duplicate destination'):
            MultiTransferOperator(
                task_id='dup_gcs',
                transfers=[
                    _sample_pg_to_gcs(
                        source_table='public.a',
                        bucket_name='bkt',
                        object_name='/dir/out.csv',
                    ),
                    {
                        'direction': 'postgres_to_gcs',
                        'source_table': 'public.b',
                        'bucket': 'bkt',
                        'filename': 'dir/out.csv',
                        'postgres_conn_id': 'pg_conn',
                    },
                ],
            )

    def test_rejects_duplicate_explicit_gcs_temp_path(self) -> None:
        with pytest.raises(ValueError, match='Duplicate gcs_temp_path'):
            MultiTransferOperator(
                task_id='dup_tmp',
                transfers=[
                    _sample_bq_to_pg(
                        destination_table='public.a',
                        gcs_temp_path='temp/shared/data.parquet',
                    ),
                    _sample_pg_to_bq(
                        destination_project_dataset_table='proj.ds.b',
                        gcs_temp_path='temp/shared/data.parquet',
                    ),
                ],
            )

    def test_rejects_duplicate_gcs_temp_path_with_leading_slash(self) -> None:
        with pytest.raises(ValueError, match='Duplicate gcs_temp_path'):
            MultiTransferOperator(
                task_id='dup_tmp_slash',
                transfers=[
                    _sample_bq_to_pg(
                        destination_table='public.a',
                        gcs_temp_path='/temp/a.parquet',
                    ),
                    _sample_pg_to_bq(
                        destination_project_dataset_table='proj.ds.b',
                        gcs_temp_path='temp/a.parquet',
                    ),
                ],
            )

    def test_pg_identifier_normalization_collisions_and_quoting(self) -> None:
        with pytest.raises(ValueError, match='Duplicate destination'):
            MultiTransferOperator(
                task_id='pg_case_fold',
                postgres_conn_id='pg_conn',
                transfers=[
                    _sample_bq_to_pg(destination_table='public.Users'),
                    _sample_gcs_to_pg(target_table_name='users'),
                ],
            )
        with pytest.raises(ValueError, match='Duplicate destination'):
            MultiTransferOperator(
                task_id='pg_quoted_same',
                postgres_conn_id='pg_conn',
                transfers=[
                    _sample_bq_to_pg(destination_table='public."users"'),
                    _sample_gcs_to_pg(target_table_name='users'),
                ],
            )
        distinct = MultiTransferOperator(
            task_id='pg_quoted_distinct',
            postgres_conn_id='pg_conn',
            transfers=[
                _sample_bq_to_pg(destination_table='public."Users"'),
                _sample_gcs_to_pg(target_table_name='users'),
            ],
        )
        assert len(distinct._resolved_items) == 2

    def test_rejects_duplicate_bq_destination_with_backticks(self) -> None:
        with pytest.raises(ValueError, match='Duplicate destination'):
            MultiTransferOperator(
                task_id='dup_bq_ticks',
                transfers=[
                    _sample_pg_to_bq(
                        source_project_dataset_table='public.a',
                        destination_project_dataset_table='`proj.ds.tbl`',
                    ),
                    _sample_pg_to_bq(
                        source_project_dataset_table='public.b',
                        destination_project_dataset_table='proj.ds.tbl',
                    ),
                ],
            )

    def test_rejects_cross_kind_gcs_write_collisions_at_parse_time(self) -> None:
        with pytest.raises(ValueError, match='GCS path collision'):
            MultiTransferOperator(
                task_id='gcs_obj_schema_collision',
                postgres_conn_id='pg_conn',
                transfers=[
                    _sample_pg_to_gcs(
                        source_table='public.a',
                        bucket_name='shared-bkt',
                        object_name='shared/file.csv',
                    ),
                    _sample_pg_to_gcs(
                        source_table='public.b',
                        bucket_name='shared-bkt',
                        object_name='other.csv',
                        schema_filename='shared/file.csv',
                    ),
                ],
            )
        with pytest.raises(ValueError, match='GCS path collision'):
            MultiTransferOperator(
                task_id='gcs_object_staging_collision',
                postgres_conn_id='pg_conn',
                transfers=[
                    _sample_pg_to_gcs(
                        source_table='public.a',
                        bucket_name='shared-bkt',
                        object_name='shared/stage.parquet',
                    ),
                    _sample_bq_to_pg(
                        destination_table='public.b',
                        gcs_bucket='shared-bkt',
                        gcs_temp_path='/shared/stage.parquet',
                    ),
                ],
            )

    def test_rejects_cross_kind_gcs_collisions_at_runtime(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        executed: list[str] = []

        def fake_pg_gcs_exec(self_op: PostgresToGCSOperator, ctx: Any) -> str:
            _ = ctx, self_op
            executed.append(self_op.task_id)
            return 'ok'

        def fake_bq_pg_exec(self_op: BigQueryToPostgresOperator, ctx: Any) -> str:
            _ = ctx, self_op
            executed.append(self_op.task_id)
            return 'ok'

        monkeypatch.setattr(PostgresToGCSOperator, 'execute', fake_pg_gcs_exec)
        monkeypatch.setattr(BigQueryToPostgresOperator, 'execute', fake_bq_pg_exec)
        op = MultiTransferOperator(
            task_id='gcs_runtime_collision',
            postgres_conn_id='pg_conn',
            transfers=[
                _sample_pg_to_gcs(
                    source_table='public.a',
                    bucket_name='shared-bkt',
                    object_name='stage/{{ ds }}.parquet',
                ),
                _sample_bq_to_pg(
                    destination_table='public.b',
                    gcs_bucket='shared-bkt',
                    gcs_temp_path='stage/20260115.parquet',
                ),
            ],
        )
        with pytest.raises(ValueError, match='GCS path collision'):
            op.execute({'ds': '20260115'})
        assert executed == []

    def test_rejects_object_name_schema_filename_collision_at_runtime(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        executed: list[str] = []

        def fake_pg_gcs_exec(self_op: PostgresToGCSOperator, ctx: Any) -> str:
            _ = ctx, self_op
            executed.append(self_op.task_id)
            return 'ok'

        monkeypatch.setattr(PostgresToGCSOperator, 'execute', fake_pg_gcs_exec)
        op = MultiTransferOperator(
            task_id='gcs_schema_runtime_collision',
            postgres_conn_id='pg_conn',
            transfers=[
                _sample_pg_to_gcs(
                    source_table='public.a',
                    bucket_name='shared-bkt',
                    object_name='shared/{{ ds }}.csv',
                ),
                _sample_pg_to_gcs(
                    source_table='public.b',
                    bucket_name='shared-bkt',
                    object_name='other.csv',
                    schema_filename='shared/20260115.csv',
                ),
            ],
        )
        with pytest.raises(ValueError, match='GCS path collision'):
            op.execute({'ds': '20260115'})
        assert executed == []

    def test_item_id_validation_and_injection(self) -> None:
        op = MultiTransferOperator(
            task_id='item_ids',
            transfers=[
                _sample_gcs_to_pg(item_id='load-users.v1'),
                _sample_pg_to_gcs(),
            ],
        )
        assert op._explicit_item_ids == {0: 'load-users.v1'}
        for cfg in (item[1] for item in op._resolved_items):
            assert 'item_id' not in cfg
        prepared = op._prepare_runtime_items({'try_number': 1})
        assert prepared[0].item_id == 'load-users.v1'
        assert not hasattr(prepared[0].op, 'item_id')

        with pytest.raises(ValueError, match='Duplicate item_id'):
            MultiTransferOperator(
                task_id='dup_item_ids',
                transfers=[
                    _sample_gcs_to_pg(target_table_name='public.a', item_id='same'),
                    _sample_pg_to_gcs(item_id='same'),
                ],
            )

    @pytest.mark.parametrize(
        'bad_item_id',
        ['', 'has space', 'slash/path', 'x' * 65, 'bad*char', cast('Any', 7)],
    )
    def test_rejects_invalid_item_id_values(self, bad_item_id: Any) -> None:
        with pytest.raises(ValueError, match='Invalid item_id'):
            MultiTransferOperator(
                task_id='bad_item_id',
                transfers=[_sample_gcs_to_pg(item_id=bad_item_id)],
            )

    def test_rejects_item_id_in_shared_defaults(self) -> None:
        with pytest.raises(ValueError, match='item_id'):
            MultiTransferOperator(
                task_id='shared_item_id',
                transfers=[_sample_gcs_to_pg()],
                item_id='from-defaults',
            )

    @pytest.mark.parametrize(
        'bad_workers',
        [0, -1, True, False, '4'],
    )
    def test_rejects_invalid_max_workers(self, bad_workers: Any) -> None:
        with pytest.raises(ValueError, match='max_workers'):
            MultiTransferOperator(
                task_id='bad_workers',
                transfers=[_sample_gcs_to_pg()],
                max_workers=bad_workers,
            )

    def test_rejects_invalid_non_idempotent_retry_policy(self) -> None:
        with pytest.raises(ValueError, match='non_idempotent_retry_policy'):
            MultiTransferOperator(
                task_id='bad_retry_policy',
                transfers=[_sample_gcs_to_pg()],
                non_idempotent_retry_policy=cast('Any', 'replay-all'),
            )

    def test_assigns_distinct_templated_gcs_temp_paths_and_preserves_explicit(
        self,
    ) -> None:
        op = MultiTransferOperator(
            task_id='multi_paths',
            transfers=[
                _sample_bq_to_pg(destination_table='public.a'),
                _sample_pg_to_bq(
                    destination_project_dataset_table='proj.ds.b',
                    export_format='jsonl',
                ),
                _sample_bq_to_pg(
                    destination_table='public.c',
                    gcs_temp_path='custom/explicit/path.parquet',
                ),
            ],
        )
        p0 = op._resolved_items[0][1]['gcs_temp_path']
        p1 = op._resolved_items[1][1]['gcs_temp_path']
        p2 = op._resolved_items[2][1]['gcs_temp_path']
        assert p0.startswith('temp/multi_transfer/')
        assert '/multi_paths/' in p0
        assert '{{ dag_id' in p0
        assert '{{ run_id' in p0
        assert 'map_{{ map_index' in p0
        assert 'try_{{ try_number' in p0
        assert p0.endswith('/item_000/data.parquet')
        assert p1.startswith('temp/multi_transfer/')
        assert '/multi_paths/' in p1
        assert '{{ run_id' in p1
        assert p1.endswith('/item_001/data.jsonl')
        assert p0 != p1
        assert p2 == 'custom/explicit/path.parquet'

    def test_non_idempotent_append_warnings(
        self, caplog: pytest.LogCaptureFixture
    ) -> None:
        caplog.set_level(logging.WARNING, logger='airsql.transfers.multi')
        MultiTransferOperator(
            task_id='warn_append',
            transfers=[
                _sample_gcs_to_pg(target_table_name='public.a', replace=False),
                _sample_bq_to_pg(destination_table='public.b', replace=False),
                _sample_pg_to_bq(
                    destination_project_dataset_table='proj.ds.c',
                    write_disposition='WRITE_APPEND',
                ),
            ],
        )
        warnings = [
            rec.message for rec in caplog.records if rec.levelno == logging.WARNING
        ]
        assert len(warnings) == 3
        assert 'Item 0' in warnings[0]
        assert 'Item 1' in warnings[1]
        assert 'Item 2' in warnings[2]

    def test_idempotent_strategies_do_not_warn(
        self, caplog: pytest.LogCaptureFixture
    ) -> None:
        caplog.set_level(logging.WARNING, logger='airsql.transfers.multi')
        MultiTransferOperator(
            task_id='no_warn',
            transfers=[
                _sample_gcs_to_pg(
                    target_table_name='public.a',
                    replace=False,
                    conflict_columns=['id'],
                ),
                _sample_bq_to_pg(
                    destination_table='public.b',
                    replace=False,
                    delete_where="dt = '2026-01-01'",
                ),
                _sample_pg_to_bq(
                    destination_project_dataset_table='proj.ds.c',
                    write_disposition='WRITE_TRUNCATE',
                ),
            ],
        )
        assert not [rec for rec in caplog.records if rec.levelno == logging.WARNING]

    def test_inside_dag_context_does_not_register_phantom_child_tasks(self) -> None:
        with DAG('multi_dag', schedule=None) as dag:
            op = MultiTransferOperator(
                task_id='batch_transfer',
                transfers=[_sample_gcs_to_pg(), _sample_pg_to_gcs()],
            )
        assert list(dag.task_dict) == ['batch_transfer']
        assert op.dry_run is not None
        assert callable(op.dry_run)

    def test_aggregates_deduplicated_assets_and_openlineage_facets(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        op = MultiTransferOperator(
            task_id='assets_op',
            transfers=[
                _sample_bq_to_pg(
                    source_project_dataset_table='proj.ds.shared_src',
                    destination_table='public.t1',
                ),
                _sample_bq_to_pg(
                    source_project_dataset_table='proj.ds.shared_src',
                    destination_table='public.t2',
                ),
                _sample_gcs_to_pg(
                    target_table_name='public.t3',
                    bucket_name='raw-bkt',
                    object_name='users.parquet',
                ),
            ],
        )
        assert op.inlets == [
            Asset(uri='airsql://database/google_cloud_default/proj.ds.shared_src'),
            Asset(uri='gs://raw-bkt/users.parquet'),
        ]
        assert op.outlets == [
            Asset(uri='airsql://database/pg_conn/public.t1'),
            Asset(uri='airsql://database/pg_conn/public.t2'),
            Asset(uri='airsql://database/pg_conn/public.t3'),
        ]
        assert op.get_openlineage_facets_on_start() is None
        assert op.get_openlineage_facets_on_complete() is None

        class FakeDataset:
            def __init__(
                self, namespace: str, name: str, facets: dict[str, Any] | None = None
            ) -> None:
                self.namespace = namespace
                self.name = name
                self.facets = facets or {}

        class FakeOperatorLineage:
            def __init__(self, inputs: list[Any], outputs: list[Any]) -> None:
                self.inputs = inputs
                self.outputs = outputs

        monkeypatch.setitem(sys.modules, 'openlineage', SimpleNamespace())
        monkeypatch.setitem(sys.modules, 'openlineage.client', SimpleNamespace())
        monkeypatch.setitem(
            sys.modules,
            'openlineage.client.event_v2',
            SimpleNamespace(Dataset=FakeDataset),
        )
        monkeypatch.setitem(
            sys.modules, 'airflow.providers.openlineage', SimpleNamespace()
        )
        monkeypatch.setitem(
            sys.modules, 'airflow.providers.openlineage.extractors', SimpleNamespace()
        )
        monkeypatch.setitem(
            sys.modules,
            'airflow.providers.openlineage.extractors.base',
            SimpleNamespace(OperatorLineage=FakeOperatorLineage),
        )
        lineage = cast('FakeOperatorLineage', op.get_openlineage_facets_on_start())
        assert isinstance(lineage, FakeOperatorLineage)
        assert [(d.namespace, d.name) for d in lineage.inputs] == [
            ('airsql://database/google_cloud_default', 'proj.ds.shared_src'),
            ('gs://raw-bkt', 'users.parquet'),
        ]
        assert len(lineage.outputs) == 3
        assert op.get_openlineage_facets_on_complete() is not None

        disabled = MultiTransferOperator(
            task_id='assets_disabled',
            emit_asset=False,
            transfers=[_sample_gcs_to_pg()],
        )
        assert disabled.inlets == []
        assert disabled.outlets == []


class TestMultiTransferExecution:
    """Verify execution, template rendering, dry_run, failure modes, and XCom results."""

    def test_dry_run_propagates_to_all_items_and_returns_results(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        seen_dry_runs: list[tuple[str, bool]] = []

        def fake_bq_pg_exec(self_op: BigQueryToPostgresOperator, ctx: Any) -> str:
            _ = ctx
            op_any = cast('Any', self_op)
            seen_dry_runs.append(('bigquery_to_postgres', bool(op_any._dry_run)))
            return str(op_any.destination_table)

        def fake_gcs_pg_exec(self_op: GCSToPostgresOperator, ctx: Any) -> str:
            _ = ctx
            seen_dry_runs.append(('gcs_to_postgres', bool(self_op._dry_run)))
            return str(self_op.target_table_name)

        monkeypatch.setattr(BigQueryToPostgresOperator, 'execute', fake_bq_pg_exec)
        monkeypatch.setattr(GCSToPostgresOperator, 'execute', fake_gcs_pg_exec)

        op = MultiTransferOperator(
            task_id='dry_multi',
            dry_run=True,
            transfers=[
                _sample_bq_to_pg(destination_table='public.a'),
                _sample_gcs_to_pg(target_table_name='public.b', dry_run=False),
            ],
        )
        results = op.execute({})
        assert seen_dry_runs == [
            ('bigquery_to_postgres', True),
            ('gcs_to_postgres', True),
        ]
        assert len(results) == 2
        assert all(r['dry_run'] is True for r in results)
        assert all(r['status'] == 'success' for r in results)
        assert op.last_results == results

    def test_renders_template_fields_per_item_and_captures_summaries(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        captured_calls: list[dict[str, Any]] = []

        def fake_load_gcs_to_postgres(
            pg: str,
            gcs: str,
            tbl: str,
            bkt: str,
            obj: str,
            *args: Any,
            **kwargs: Any,
        ) -> OperationSummary:
            _ = args, kwargs
            captured_calls.append({
                'kind': 'gcs_to_postgres',
                'pg': pg,
                'gcs': gcs,
                'tbl': tbl,
                'bkt': bkt,
                'obj': obj,
            })
            return OperationSummary(
                operation_type='gcs_to_postgres',
                rows_extracted=12,
                rows_loaded=12,
                duration_seconds=0.456,
                format_used='parquet',
            )

        def fake_export_postgres_to_gcs(
            pg: str,
            gcs: str,
            src: Any,
            bkt: str,
            obj: str,
            *args: Any,
            **kwargs: Any,
        ) -> ExportResult:
            _ = pg, gcs, args, kwargs
            captured_calls.append({
                'kind': 'postgres_to_gcs',
                'src_sql': getattr(src, 'sql', None),
                'bkt': bkt,
                'obj': obj,
            })
            summary = OperationSummary(
                operation_type='postgres_to_gcs',
                rows_extracted=7,
                duration_seconds=0.123,
                format_used='csv',
            )
            return ExportResult(f'gs://{bkt}/{obj}', obj, 'csv', None, summary)

        def fake_bq_pg_exec(self_op: BigQueryToPostgresOperator, ctx: Any) -> str:
            _ = ctx
            op_any = cast('Any', self_op)
            captured_calls.append({
                'kind': 'bigquery_to_postgres',
                'gcs_temp_path': op_any.gcs_temp_path,
                'destination_table': op_any.destination_table,
            })
            return str(op_any.destination_table)

        monkeypatch.setattr(
            'airsql.transfers.gcs_postgres.load_gcs_to_postgres',
            fake_load_gcs_to_postgres,
        )
        monkeypatch.setattr(
            'airsql.transfers.postgres_gcs.export_postgres_to_gcs',
            fake_export_postgres_to_gcs,
        )
        monkeypatch.setattr(BigQueryToPostgresOperator, 'execute', fake_bq_pg_exec)

        op = MultiTransferOperator(
            task_id='hetero_run',
            postgres_conn_id='pg_conn',
            transfers=[
                _sample_gcs_to_pg(
                    target_table_name='public.users_{{ ds_nodash }}',
                    object_name='users/{{ ds }}/data.parquet',
                ),
                {
                    'direction': 'postgres_to_gcs',
                    'sql': "SELECT * FROM public.orders WHERE dt = '{{ ds }}'",
                    'bucket_name': 'export-bkt',
                    'object_name': 'orders/{{ ds_nodash }}.csv',
                },
                _sample_bq_to_pg(
                    destination_table='public.events_{{ ds_nodash }}',
                    gcs_bucket='stage-bkt',
                ),
            ],
        )
        results = op.execute({
            'ds': '2026-01-15',
            'ds_nodash': '20260115',
            'run_id': 'manual__2026-01-15T01:02:03+00:00',
        })

        assert captured_calls[0] == {
            'kind': 'gcs_to_postgres',
            'pg': 'pg_conn',
            'gcs': 'google_cloud_default',
            'tbl': 'public.users_20260115',
            'bkt': 'raw-bkt',
            'obj': 'users/2026-01-15/data.parquet',
        }
        assert captured_calls[1] == {
            'kind': 'postgres_to_gcs',
            'src_sql': "SELECT * FROM public.orders WHERE dt = '2026-01-15'",
            'bkt': 'export-bkt',
            'obj': 'orders/20260115.csv',
        }
        assert captured_calls[2]['kind'] == 'bigquery_to_postgres'
        assert captured_calls[2]['destination_table'] == 'public.events_20260115'
        assert re.fullmatch(
            r'temp/multi_transfer/adhoc_airflow/hetero_run/'
            r'manual__2026-01-15T01_02_03_00_00/map_-1/try_1/run_[0-9a-f]{8}/'
            r'item_002/data\.parquet',
            captured_calls[2]['gcs_temp_path'],
        )

        assert len(results) == 3
        assert results[0]['index'] == 0
        assert results[0]['direction'] == 'gcs_to_postgres'
        assert results[0]['task_id'] == 'hetero_run_item_0'
        assert results[0]['destination'] == 'public.users_20260115'
        assert results[0]['status'] == 'success'
        assert results[0]['error'] is None
        assert results[0]['result'] == 'public.users_20260115'
        assert results[0]['summary']['rows_loaded'] == 12
        assert results[1]['destination'] == 'gs://export-bkt/orders/20260115.csv'
        assert results[1]['summary']['rows_extracted'] == 7
        assert results[2]['summary'] is None
        assert results[2]['result'] == 'public.events_20260115'

    def test_fail_fast_stops_on_first_failure(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        executed_tasks: list[str] = []

        def fake_gcs_pg_exec(self_op: GCSToPostgresOperator, ctx: Any) -> str:
            _ = ctx
            executed_tasks.append(self_op.task_id)
            raise ValueError('boom on item 0')

        def fake_pg_gcs_exec(self_op: PostgresToGCSOperator, ctx: Any) -> str:
            _ = ctx
            executed_tasks.append(self_op.task_id)
            return 'gs://export-bkt/invoices.csv'

        monkeypatch.setattr(GCSToPostgresOperator, 'execute', fake_gcs_pg_exec)
        monkeypatch.setattr(PostgresToGCSOperator, 'execute', fake_pg_gcs_exec)

        op = MultiTransferOperator(
            task_id='ff_multi',
            on_item_failure='fail_fast',
            transfers=[_sample_gcs_to_pg(), _sample_pg_to_gcs()],
        )
        with pytest.raises(ValueError, match='boom on item 0'):
            op.execute({})
        assert executed_tasks == ['ff_multi_item_0']

    def test_rows_loaded_field_and_batch_summary_log(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        def fake_gcs_pg_exec(self_op: GCSToPostgresOperator, ctx: Any) -> str:
            _ = ctx
            self_op.last_summary = OperationSummary(
                operation_type='gcs_to_postgres',
                rows_extracted=5,
                rows_loaded=5,
                duration_seconds=0.1,
                format_used='parquet',
            )
            return str(self_op.target_table_name)

        def fake_pg_gcs_exec(self_op: PostgresToGCSOperator, ctx: Any) -> str:
            _ = ctx
            self_op.last_summary = None
            return f'gs://{self_op.bucket_name}/{self_op.object_name}'

        class _RecordingLog:
            def __init__(self) -> None:
                self.messages: list[str] = []

            def info(self, msg: str, *args: Any, **kwargs: Any) -> None:
                _ = kwargs
                self.messages.append(msg % args if args else msg)

            def warning(self, msg: str, *args: Any, **kwargs: Any) -> None:
                _ = kwargs
                self.messages.append(msg % args if args else msg)

            def error(self, msg: str, *args: Any, **kwargs: Any) -> None:
                _ = kwargs
                self.messages.append(msg % args if args else msg)

        monkeypatch.setattr(GCSToPostgresOperator, 'execute', fake_gcs_pg_exec)
        monkeypatch.setattr(PostgresToGCSOperator, 'execute', fake_pg_gcs_exec)

        op = MultiTransferOperator(
            task_id='rows_logged',
            transfers=[_sample_gcs_to_pg(), _sample_pg_to_gcs()],
        )
        rec_log = _RecordingLog()
        monkeypatch.setattr(
            MultiTransferOperator,
            'log',
            property(lambda _self: rec_log),
        )
        results = op.execute({})
        assert results[0]['rows_loaded'] == 5
        assert results[1]['rows_loaded'] is None
        summary_lines = [
            msg for msg in rec_log.messages if 'MultiTransferOperator summary:' in msg
        ]
        assert len(summary_lines) == 1
        assert re.search(
            r'succeeded=2 skipped=0 failed=0 resumed=0 elapsed=\d+\.\d{2}s',
            summary_lines[0],
        )

    def test_continue_runs_all_items_and_raises_aggregated_runtime_error(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        executed_tasks: list[str] = []

        def fake_gcs_pg_exec(self_op: GCSToPostgresOperator, ctx: Any) -> str:
            _ = ctx
            executed_tasks.append(self_op.task_id)
            raise ValueError('bad parquet')

        def fake_pg_gcs_exec(self_op: PostgresToGCSOperator, ctx: Any) -> str:
            _ = ctx
            executed_tasks.append(self_op.task_id)
            return f'gs://{self_op.bucket_name}/{self_op.object_name}'

        def fake_pg_bq_exec(self_op: PostgresToBigQueryOperator, ctx: Any) -> str:
            _ = ctx
            executed_tasks.append(self_op.task_id)
            raise OSError('bq timeout')

        monkeypatch.setattr(GCSToPostgresOperator, 'execute', fake_gcs_pg_exec)
        monkeypatch.setattr(PostgresToGCSOperator, 'execute', fake_pg_gcs_exec)
        monkeypatch.setattr(PostgresToBigQueryOperator, 'execute', fake_pg_bq_exec)

        op = MultiTransferOperator(
            task_id='cont_multi',
            on_item_failure='continue',
            transfers=[
                _sample_gcs_to_pg(target_table_name='public.users'),
                _sample_pg_to_gcs(bucket_name='bkt', object_name='ok.csv'),
                _sample_pg_to_bq(destination_project_dataset_table='proj.ds.orders'),
            ],
        )
        with pytest.raises(RuntimeError) as exc_info:
            op.execute({})

        msg = str(exc_info.value)
        assert '2/3 transfer(s) failed' in msg
        assert 'item 0 (public.users): bad parquet' in msg
        assert 'item 2 (proj.ds.orders): bq timeout' in msg
        assert executed_tasks == [
            'cont_multi_item_0',
            'cont_multi_item_1',
            'cont_multi_item_2',
        ]
        assert [r['status'] for r in op.last_results] == [
            'failed',
            'success',
            'failed',
        ]
        assert op.last_results[1]['result'] == 'gs://bkt/ok.csv'
        assert op.last_results[0]['error'] == 'bad parquet'
        assert op.last_results[2]['error'] == 'bq timeout'

    def test_attempt_scoped_temp_paths_isolate_runs_maps_retries_and_items(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        seen_paths: list[tuple[str, str]] = []

        def fake_bq_pg_exec(self_op: BigQueryToPostgresOperator, ctx: Any) -> str:
            _ = ctx
            seen_paths.append(('bq_to_pg', str(self_op.gcs_temp_path)))
            return str(self_op.destination_table)

        def fake_pg_bq_exec(self_op: PostgresToBigQueryOperator, ctx: Any) -> str:
            _ = ctx
            seen_paths.append(('pg_to_bq', str(self_op.gcs_temp_path)))
            return str(self_op.destination_table)

        monkeypatch.setattr(BigQueryToPostgresOperator, 'execute', fake_bq_pg_exec)
        monkeypatch.setattr(PostgresToBigQueryOperator, 'execute', fake_pg_bq_exec)

        op = MultiTransferOperator(
            task_id='scoped_task--1',
            transfers=[
                _sample_bq_to_pg(destination_table='public.a'),
                _sample_pg_to_bq(
                    destination_project_dataset_table='proj.ds.b',
                    export_format='jsonl',
                ),
            ],
        )

        contexts: list[dict[str, Any]] = [
            {
                'dag_id': 'dag/a',
                'run_id': 'run:1+00--x',
                'map_index': 0,
                'try_number': 1,
            },
            {
                'dag_id': 'dag/a',
                'run_id': 'run:1+00--x',
                'map_index': 1,
                'try_number': 1,
            },
            {
                'dag_id': 'dag/a',
                'run_id': 'run:1+00--x',
                'map_index': 0,
                'try_number': 2,
            },
            {
                'ti': SimpleNamespace(
                    dag_id='dag_ti',
                    task_id='ti/task--2',
                    run_id='run:2',
                    map_index=3,
                    try_number=4,
                )
            },
        ]
        for ctx in contexts:
            op.execute(cast('Any', ctx))

        assert len(seen_paths) == 8
        all_paths = [p for _, p in seen_paths]
        assert len(set(all_paths)) == 8
        assert re.fullmatch(
            r'temp/multi_transfer/dag_a/scoped_task_1/run_1_00_x/map_0/try_1/run_[0-9a-f]{8}/item_000/data\.parquet',
            all_paths[0],
        )
        assert re.fullmatch(
            r'temp/multi_transfer/dag_a/scoped_task_1/run_1_00_x/map_0/try_1/run_[0-9a-f]{8}/item_001/data\.jsonl',
            all_paths[1],
        )
        assert '/map_1/try_1/' in all_paths[2]
        assert all_paths[2].endswith('/item_000/data.parquet')
        assert '/map_0/try_2/' in all_paths[4]
        assert all_paths[4].endswith('/item_000/data.parquet')
        assert re.fullmatch(
            r'temp/multi_transfer/dag_ti/ti_task_2/run_2/map_3/try_4/run_[0-9a-f]{8}/item_000/data\.parquet',
            all_paths[6],
        )
        for path in all_paths:
            assert '--' not in path
            assert ':' not in path
            assert '+' not in path

    def test_generated_staging_temp_paths_carry_single_execution_nonce(
        self,
    ) -> None:
        op = MultiTransferOperator(
            task_id='single_nonce',
            transfers=[
                _sample_bq_to_pg(destination_table='public.a'),
                _sample_bq_to_pg(destination_table='public.b', export_format='jsonl'),
            ],
        )
        ctx: dict[str, Any] = {
            'dag_id': 'dag_a',
            'run_id': 'run_1',
            'map_index': 0,
            'try_number': 1,
        }
        prepared = op._prepare_runtime_items(cast('Any', ctx))
        assert [item[0] for item in prepared] == [0, 1]

        parquet_op = cast('BigQueryToPostgresOperator', prepared[0][2])
        jsonl_op = cast('BigQueryToPostgresOperator', prepared[1][2])
        parquet_path = parquet_op._resolve_temp_path(cast('Any', ctx), 'parquet')
        jsonl_path = jsonl_op._resolve_temp_path(cast('Any', ctx), 'jsonl')
        auto_jsonl_path = parquet_op._resolve_temp_path(cast('Any', ctx), 'jsonl')

        assert parquet_path == parquet_op.gcs_temp_path
        assert jsonl_path == jsonl_op.gcs_temp_path
        assert parquet_path.endswith('/item_000/data.parquet')
        assert jsonl_path.endswith('/item_001/data.jsonl')
        assert auto_jsonl_path.endswith('/item_000/data.jsonl')
        for path in (parquet_path, jsonl_path, auto_jsonl_path):
            segments = path.split('/')
            assert (
                len([s for s in segments if re.fullmatch(r'run_[0-9a-f]{8}', s)]) == 1
            )

    def test_templated_duplicate_destination_fails_before_item_0_executes(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        executed_tasks: list[str] = []

        def fake_bq_pg_exec(self_op: BigQueryToPostgresOperator, ctx: Any) -> str:
            _ = ctx
            executed_tasks.append(self_op.task_id)
            return str(self_op.destination_table)

        def fake_gcs_pg_exec(self_op: GCSToPostgresOperator, ctx: Any) -> str:
            _ = ctx
            executed_tasks.append(self_op.task_id)
            return str(self_op.target_table_name)

        monkeypatch.setattr(BigQueryToPostgresOperator, 'execute', fake_bq_pg_exec)
        monkeypatch.setattr(GCSToPostgresOperator, 'execute', fake_gcs_pg_exec)

        op = MultiTransferOperator(
            task_id='dup_rendered_dest',
            transfers=[
                _sample_bq_to_pg(destination_table='public.events_{{ ds_nodash }}'),
                _sample_gcs_to_pg(target_table_name='events_20260115'),
            ],
        )
        with pytest.raises(ValueError, match='Duplicate destination'):
            op.execute({'ds_nodash': '20260115'})
        assert executed_tasks == []
        assert op.last_results == []

    def test_templated_duplicate_temp_path_fails_before_item_0_executes(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        executed_tasks: list[str] = []

        def fake_bq_pg_exec(self_op: BigQueryToPostgresOperator, ctx: Any) -> str:
            _ = ctx
            executed_tasks.append(self_op.task_id)
            return str(self_op.destination_table)

        def fake_pg_bq_exec(self_op: PostgresToBigQueryOperator, ctx: Any) -> str:
            _ = ctx
            executed_tasks.append(self_op.task_id)
            return str(self_op.destination_table)

        monkeypatch.setattr(BigQueryToPostgresOperator, 'execute', fake_bq_pg_exec)
        monkeypatch.setattr(PostgresToBigQueryOperator, 'execute', fake_pg_bq_exec)

        op = MultiTransferOperator(
            task_id='dup_rendered_tmp',
            transfers=[
                _sample_bq_to_pg(
                    destination_table='public.a',
                    gcs_temp_path='temp/{{ ds_nodash }}/shared.parquet',
                ),
                _sample_pg_to_bq(
                    destination_project_dataset_table='proj.ds.b',
                    gcs_temp_path='temp/20260115/shared.parquet',
                ),
            ],
        )
        with pytest.raises(ValueError, match='Duplicate gcs_temp_path'):
            op.execute({'ds_nodash': '20260115'})
        assert executed_tasks == []

    @pytest.mark.parametrize('mode', ['fail_fast', 'continue'])
    def test_reraises_task_deferred_immediately_in_both_modes(
        self, monkeypatch: pytest.MonkeyPatch, mode: Any
    ) -> None:
        executed_tasks: list[str] = []
        pushed: list[tuple[str, Any]] = []

        class FakeTI:
            def xcom_push(self, key: str, value: Any) -> None:
                pushed.append((key, value))

        def fake_gcs_pg_exec(self_op: GCSToPostgresOperator, ctx: Any) -> str:
            _ = ctx
            executed_tasks.append(self_op.task_id)
            return str(self_op.target_table_name)

        def fake_bq_pg_exec(self_op: BigQueryToPostgresOperator, ctx: Any) -> str:
            _ = ctx
            executed_tasks.append(self_op.task_id)
            raise TaskDeferred(trigger=cast('Any', object()), method_name='resume')

        def fake_pg_gcs_exec(self_op: PostgresToGCSOperator, ctx: Any) -> str:
            _ = ctx
            executed_tasks.append(self_op.task_id)
            return 'gs://export-bkt/invoices.csv'

        monkeypatch.setattr(GCSToPostgresOperator, 'execute', fake_gcs_pg_exec)
        monkeypatch.setattr(BigQueryToPostgresOperator, 'execute', fake_bq_pg_exec)
        monkeypatch.setattr(PostgresToGCSOperator, 'execute', fake_pg_gcs_exec)

        op = MultiTransferOperator(
            task_id='defer_multi',
            on_item_failure=mode,
            transfers=[
                _sample_gcs_to_pg(target_table_name='public.a'),
                _sample_bq_to_pg(destination_table='public.b'),
                _sample_pg_to_gcs(),
            ],
        )
        with pytest.raises(TaskDeferred):
            op.execute(cast('Any', {'ti': FakeTI()}))

        assert executed_tasks == ['defer_multi_item_0', 'defer_multi_item_1']
        assert pushed == []
        assert [r['status'] for r in op.last_results] == ['success']

    @pytest.mark.parametrize('mode', ['fail_fast', 'continue'])
    def test_skip_exception_records_skipped_without_failing(
        self, monkeypatch: pytest.MonkeyPatch, mode: Any
    ) -> None:
        def fake_gcs_pg_exec(self_op: GCSToPostgresOperator, ctx: Any) -> str:
            _ = ctx
            raise AirflowSkipException('no rows to load')

        def fake_pg_gcs_exec(self_op: PostgresToGCSOperator, ctx: Any) -> str:
            _ = ctx
            return f'gs://{self_op.bucket_name}/{self_op.object_name}'

        monkeypatch.setattr(GCSToPostgresOperator, 'execute', fake_gcs_pg_exec)
        monkeypatch.setattr(PostgresToGCSOperator, 'execute', fake_pg_gcs_exec)

        op = MultiTransferOperator(
            task_id='skip_multi',
            on_item_failure=mode,
            transfers=[_sample_gcs_to_pg(), _sample_pg_to_gcs()],
        )
        results = op.execute({})
        assert [r['status'] for r in results] == ['skipped', 'success']
        assert results[0]['error'] is None
        assert results[0]['reason'] == 'no rows to load'
        assert results[0]['summary'] == {'reason': 'no rows to load'}
        assert results[1]['result'] == 'gs://export-bkt/invoices.csv'
        assert op.last_results == results

    @pytest.mark.parametrize('ti_key', ['ti', 'task_instance'])
    def test_continue_mode_pushes_xcom_before_raising_with_mixed_outcomes(
        self, monkeypatch: pytest.MonkeyPatch, ti_key: str
    ) -> None:
        events: list[tuple[str, Any]] = []

        class FakeTI:
            def xcom_push(self, key: str, value: Any) -> None:
                events.append(('xcom_push', (key, value)))

        def fake_gcs_pg_exec(self_op: GCSToPostgresOperator, ctx: Any) -> str:
            _ = ctx
            raise AirflowSkipException('nothing new')

        def fake_pg_gcs_exec(self_op: PostgresToGCSOperator, ctx: Any) -> str:
            _ = ctx
            return f'gs://{self_op.bucket_name}/{self_op.object_name}'

        def fake_pg_bq_exec(self_op: PostgresToBigQueryOperator, ctx: Any) -> str:
            _ = ctx
            raise OSError('bq quota exceeded')

        monkeypatch.setattr(GCSToPostgresOperator, 'execute', fake_gcs_pg_exec)
        monkeypatch.setattr(PostgresToGCSOperator, 'execute', fake_pg_gcs_exec)
        monkeypatch.setattr(PostgresToBigQueryOperator, 'execute', fake_pg_bq_exec)

        op = MultiTransferOperator(
            task_id='xcom_continue',
            on_item_failure='continue',
            transfers=[
                _sample_gcs_to_pg(target_table_name='public.users'),
                _sample_pg_to_gcs(bucket_name='bkt', object_name='ok.csv'),
                _sample_pg_to_bq(destination_project_dataset_table='proj.ds.orders'),
            ],
        )
        with pytest.raises(RuntimeError, match='1/3 transfer\\(s\\) failed'):
            op.execute({ti_key: FakeTI()})

        assert len(events) == 1
        call_name, (xcom_key, pushed_results) = events[0]
        assert call_name == 'xcom_push'
        assert xcom_key == 'multi_transfer_results'
        assert pushed_results == op.last_results
        assert [r['status'] for r in pushed_results] == [
            'skipped',
            'success',
            'failed',
        ]
        assert pushed_results[0]['reason'] == 'nothing new'
        assert pushed_results[1]['result'] == 'gs://bkt/ok.csv'
        assert pushed_results[2]['error'] == 'bq quota exceeded'
