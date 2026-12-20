"""Operator to transfer data from PostgreSQL to BigQuery via GCS staging."""

from __future__ import annotations

from collections.abc import Mapping
from pathlib import PurePosixPath
from typing import TYPE_CHECKING, Any

from airflow.sdk import BaseOperator

from airsql import enums
from airsql._extras import require_module
from airsql._lineage import build_openlineage_facets
from airsql.transfers import _common as cmn
from airsql.transfers.postgres_gcs import PostgresToGCSOperator

if TYPE_CHECKING:
    from collections.abc import Collection, Sequence

    import jinja2
    from airflow.sdk import Context

_BQ_FMT = {'csv': 'CSV', 'jsonl': 'NEWLINE_DELIMITED_JSON', 'parquet': 'PARQUET'}
_TF = [
    'sql',
    'where',
    'source_project_dataset_table',
    'destination_table',
    'gcs_temp_path',
    'schema_filename',
    'source_table_check_sql',
    'write_disposition',
]
_HINT_KEYS = (
    'dag_id',
    'task_id',
    'run_id',
    'ts_nodash',
    'map_index',
    'try_number',
    'ti',
    'task_instance',
    'dag',
    'dag_run',
)


def _gcs_to_bigquery_module() -> Any:  # noqa: ANN401
    return globals().get('gcs_to_bigquery') or require_module(
        'airflow.providers.google.cloud.transfers.gcs_to_bigquery',
        extra='bigquery',
        package='apache-airflow-providers-google',
        feature='PostgresToBigQueryOperator',
    )


def __getattr__(name: str) -> Any:  # noqa: ANN401
    if name == 'gcs_to_bigquery':
        return _gcs_to_bigquery_module()
    raise AttributeError(f'module {__name__!r} has no attribute {name!r}')


def _validate_init_params(
    *,
    source_project_dataset_table: str | None,
    sql_query: str | None,
    where: str | None,
    shard_size_mb: float | None,
    batch_size: int,
    export_format: str,
    partition_type: str,
    cluster_fields: Sequence[str],
) -> None:
    cmn.validate_source(
        source_project_dataset_table,
        sql_query,
        where,
        (shard_size_mb, batch_size, export_format),
    )
    if partition_type not in enums.PartitionType.values():
        raise ValueError(f'Invalid partition_type {partition_type!r}')
    if '' in cluster_fields:
        raise ValueError('cluster_fields cannot contain empty values')


def _resolve_dataset_location(
    dataset_location: str | None, location: str | None
) -> str | None:
    if (
        dataset_location is not None
        and location is not None
        and dataset_location != location
    ):
        raise ValueError(
            'dataset_location and location must match when both are provided'
        )
    return dataset_location if dataset_location is not None else location


class PostgresToBigQueryOperator(BaseOperator):
    """Transfer data from PostgreSQL to BigQuery via GCS staging."""

    template_fields: Collection[str] = _TF
    ui_color = '#4285f4'

    def __init__(
        self,
        *,
        postgres_conn_id: str,
        sql: str | None = None,
        where: str | None = None,
        source_project_dataset_table: str | None = None,
        destination_project_dataset_table: str,
        gcp_conn_id: str = 'google_cloud_default',
        gcs_bucket: str,
        gcs_temp_path: str | None = None,
        export_format: str = enums.PostgresExportFormat.CSV,
        schema_filename: str | None = None,
        schema_overrides: Mapping[str, str] | None = None,
        batch_size: int = 50_000,
        pandas_chunksize: int | None = None,
        shard_size_mb: float | None = None,
        use_copy: bool = True,
        use_temp_file: bool = False,
        check_source_exists: bool = True,
        source_table_check_sql: str | None = None,
        write_disposition: str = enums.WriteDisposition.WRITE_TRUNCATE,
        create_disposition: str = enums.CreateDisposition.CREATE_IF_NEEDED,
        emit_asset: bool = True,
        cleanup_temp_files: bool = True,
        partition_by: str | None = None,
        partition_type: str = enums.PartitionType.DAY,
        cluster_fields: Sequence[str] | None = None,
        dataset_location: str | None = None,
        location: str | None = None,
        create_if_empty: bool = False,
        dry_run: bool = False,
        normalize_types: bool = False,
        **kwargs: Any,  # noqa: ANN401
    ) -> None:
        super().__init__(**kwargs)
        fmt = export_format.lower()
        pt = partition_type.upper()
        bsz = batch_size if pandas_chunksize is None else pandas_chunksize
        cf = list(cluster_fields or ())
        _validate_init_params(
            source_project_dataset_table=source_project_dataset_table,
            sql_query=sql,
            where=where,
            shard_size_mb=shard_size_mb,
            batch_size=bsz,
            export_format=fmt,
            partition_type=pt,
            cluster_fields=cf,
        )
        self.postgres_conn_id = postgres_conn_id
        self.sql = sql
        self.where = where
        self.source_project_dataset_table = source_project_dataset_table
        self.destination_project_dataset_table = destination_project_dataset_table
        self.destination_table = destination_project_dataset_table
        self.gcp_conn_id = gcp_conn_id
        self.gcs_bucket = gcs_bucket
        self.gcs_temp_path = gcs_temp_path
        self._explicit_gcs_temp_path = gcs_temp_path is not None
        self.export_format = fmt
        self.schema_filename = schema_filename
        self.schema_overrides: dict[str, str] = dict(schema_overrides or {})
        self.batch_size = bsz
        self.pandas_chunksize = pandas_chunksize
        self.shard_size_mb = shard_size_mb
        self.use_copy = use_copy
        self.use_temp_file = use_temp_file
        self.check_source_exists = check_source_exists
        self.source_table_check_sql = source_table_check_sql
        self.write_disposition = write_disposition
        self.create_disposition = create_disposition
        self.emit_asset = emit_asset
        self.cleanup_temp_files = cleanup_temp_files
        self.partition_by = partition_by
        self.partition_type = pt
        self.cluster_fields = cf
        resolved_loc = _resolve_dataset_location(dataset_location, location)
        self.dataset_location: str | None = resolved_loc
        self.location: str | None = resolved_loc
        self.create_if_empty = create_if_empty
        self._dry_run = dry_run
        self.normalize_types = normalize_types
        self._render_hints: dict[str, Any] = {}
        self._init_assets(emit_asset)

    def _init_assets(self, emit_asset: bool) -> None:
        if not emit_asset:
            return
        if not self.inlets:
            src = self.source_project_dataset_table
            self.inlets = (
                [cmn.table_asset('postgres', self.postgres_conn_id, src)] if src else []
            )
        if not self.outlets:
            self.outlets = [
                cmn.table_asset('bigquery', self.gcp_conn_id, self.destination_table)
            ]

    def render_template_fields(
        self,
        context: Context,
        jinja_env: jinja2.Environment | None = None,
    ) -> None:
        """Capture template context hints before rendering template fields."""
        if isinstance(context, Mapping):
            self._render_hints = {k: v for k, v in context.items() if k in _HINT_KEYS}
        super().render_template_fields(context, jinja_env)

    def get_openlineage_facets_on_start(self) -> object:
        """Return OpenLineage facets from operator inlets and outlets."""
        return build_openlineage_facets(self.inlets or [], self.outlets or [])

    def get_openlineage_facets_on_complete(
        self, task_instance: object = None
    ) -> object:
        """Return OpenLineage facets on task completion."""
        _ = task_instance
        return build_openlineage_facets(self.inlets or [], self.outlets or [])

    def _resolve_temp_path(self, context: Mapping[str, Any]) -> str:
        if self._explicit_gcs_temp_path and self.gcs_temp_path is not None:
            return self.gcs_temp_path
        merged: dict[str, Any] = {**self._render_hints, **context}
        return cmn.build_attempt_temp_path(
            'temp/postgres_to_bq',
            getattr(self, 'dag_id', None),
            self.task_id,
            merged,
            self.export_format,
        )

    def _extract_kwargs(self, object_name: str, schema_filename: str) -> dict[str, Any]:
        return {
            'task_id': f'{self.task_id}_extract',
            'postgres_conn_id': self.postgres_conn_id,
            'source_table': self.source_project_dataset_table,
            'sql': self.sql,
            'where': self.where,
            'gcp_conn_id': self.gcp_conn_id,
            'bucket_name': self.gcs_bucket,
            'object_name': object_name,
            'export_format': self.export_format,
            'schema_filename': schema_filename,
            'schema_overrides': self.schema_overrides,
            'normalize_types': self.normalize_types,
            'batch_size': self.batch_size,
            'shard_size_mb': self.shard_size_mb,
            'use_copy': self.use_copy,
            'use_temp_file': self.use_temp_file,
            'create_only': True,
        }

    def _load_kwargs(
        self,
        obj: str,
        fmt: str,
        sch: str | None,
        *,
        location: str | None = None,
    ) -> dict[str, Any]:
        ad = False if sch else (fmt == 'jsonl')
        eff_loc = location if location is not None else self.dataset_location
        kw: dict[str, Any] = {
            'task_id': f'{self.task_id}_load',
            'bucket': self.gcs_bucket,
            'source_objects': [obj],
            'gcp_conn_id': self.gcp_conn_id,
            'autodetect': ad,
            'destination_project_dataset_table': self.destination_table,
            'source_format': _BQ_FMT[fmt],
            'write_disposition': self.write_disposition,
            'create_disposition': self.create_disposition,
            'deferrable': False,
        }
        if eff_loc is not None:
            kw['location'] = eff_loc
        if fmt == 'csv':
            kw |= {
                'skip_leading_rows': 1,
                'quote_character': '"',
                'allow_quoted_newlines': True,
            }
        if sch:
            kw |= {'schema_object': sch, 'schema_object_bucket': self.gcs_bucket}
        if self.partition_by:
            kw['time_partitioning'] = {
                'type': self.partition_type,
                'field': self.partition_by,
            }
        if self.cluster_fields:
            kw['cluster_fields'] = self.cluster_fields
        return kw

    def _empty_table_config(self) -> dict[str, Any]:
        return {
            'postgres_conn_id': self.postgres_conn_id,
            'schema_overrides': self.schema_overrides,
            'export_format': self.export_format,
            'normalize_types': self.normalize_types,
            'partition_by': self.partition_by,
            'partition_type': self.partition_type,
            'cluster_fields': self.cluster_fields,
        }

    def _load_bq(
        self,
        ctx: Context,
        obj: str,
        fmt: str,
        sch: str | None,
        *,
        location: str | None = None,
    ) -> None:
        _gcs_to_bigquery_module().GCSToBigQueryOperator(
            **self._load_kwargs(obj, fmt, sch, location=location)
        ).execute(ctx)

    def _shard_pattern(self, gp: str) -> str:
        px = PurePosixPath(gp)
        return f'{px.with_suffix("")}-*{px.suffix or f".{self.export_format}"}'

    def _snapshot_staging(
        self, gcs_hook: cmn.GCSHook, bkt: str, gp: str, sch: str
    ) -> dict[str, object]:
        data_pre = cmn.snapshot_gcs_objects(gcs_hook, bkt, gp)
        if self.shard_size_mb is not None:
            data_pre |= cmn.snapshot_gcs_objects(gcs_hook, bkt, self._shard_pattern(gp))
        sch_pre = cmn.snapshot_gcs_objects(gcs_hook, bkt, sch)
        if self.schema_filename and sch_pre:
            raise ValueError(f'GCS schema path gs://{bkt}/{sch} already exists')
        pre_existing = {**data_pre, **sch_pre}
        if pre_existing:
            raise ValueError(
                f'GCS staging path gs://{bkt}/{gp} already contains existing objects: '
                f'{sorted(pre_existing)[:5]}'
            )
        return pre_existing

    @staticmethod
    def _owned_receipts(ext: object) -> dict[str, object]:
        recorded = getattr(ext, 'last_uploaded_objects', None)
        if not isinstance(recorded, Mapping):
            return {}
        return {name: gen for name, gen in recorded.items() if gen is not None}

    def execute(self, context: Context) -> str:
        """Execute PostgreSQL-to-BigQuery transfer via GCS staging."""
        dst, bkt, cid = self.destination_table, self.gcs_bucket, self.gcp_conn_id
        if self._dry_run:
            self.log.info('[DRY RUN] PG -> BQ %s', dst)
            return dst
        src = cmn.build_pg_source_sql(
            self.sql, self.source_project_dataset_table, self.where
        )
        if self.check_source_exists:
            cmn.run_source_sensor(
                'postgres',
                context,
                self.task_id,
                self.postgres_conn_id,
                src,
                self.source_table_check_sql,
            )
        gp = self._resolve_temp_path(context)
        obj, sch = gp, self.schema_filename or f'{gp}.schema.json'
        gcs_hook = cmn.get_gcs_hook_cls()(gcp_conn_id=cid)
        self._snapshot_staging(gcs_hook, bkt, gp, sch)
        ext = PostgresToGCSOperator(**self._extract_kwargs(gp, sch))
        try:
            obj = ext.execute(context).removeprefix(f'gs://{bkt}/')
            sch = ext.schema_filename or sch
            emp = getattr(ext.last_summary, 'rows_extracted', None) == 0
            e_arg = (
                (src, self._empty_table_config())
                if (emp and self.create_if_empty)
                else None
            )
            eff_loc = (
                cmn.resolve_bq_location(cid, self.dataset_location) or 'us-central1'
            )
            cmn.ensure_bq_dataset(cid, dst, eff_loc, e_arg)
            if not emp:
                self._load_bq(
                    context, obj, ext.actual_export_format, sch, location=eff_loc
                )
            elif not self.create_if_empty:
                self.log.info('0 rows extracted; skipping load.')
        finally:
            if self.cleanup_temp_files:
                cmn.cleanup_gcs_owned(
                    gcs_hook,
                    bkt,
                    self._owned_receipts(ext),
                    log=self.log,
                )
        return dst
