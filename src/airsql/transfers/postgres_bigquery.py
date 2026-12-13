"""Operator to transfer data from PostgreSQL to BigQuery via GCS staging."""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

from airflow.providers.google.cloud.transfers import gcs_to_bigquery
from airflow.sdk import BaseOperator

from airsql import enums
from airsql.transfers import _common as cmn
from airsql.transfers.postgres_gcs import PostgresToGCSOperator

if TYPE_CHECKING:
    from collections.abc import Collection, Mapping, Sequence

    from airflow.sdk import Context

_BQ_FMT = {'csv': 'CSV', 'jsonl': 'NEWLINE_DELIMITED_JSON', 'parquet': 'PARQUET'}
_S_EK = 'postgres_conn_id,sql,where,gcp_conn_id,schema_overrides,batch_size,shard_size_mb,use_copy,use_temp_file'
_EK = _S_EK.split(',')
_TF = ['sql', 'where', 'destination_table', 'gcs_temp_path', 'write_disposition']


class PostgresToBigQueryOperator(BaseOperator):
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
        dataset_location: str = 'us-central1',
        create_if_empty: bool = False,
        dry_run: bool = False,
        **kwargs: Any,  # noqa: ANN401
    ) -> None:
        super().__init__(**kwargs)
        export_format, partition_type = export_format.lower(), partition_type.upper()
        batch_size = batch_size if pandas_chunksize is None else pandas_chunksize
        cluster_fields = list(cluster_fields or ())
        schema_overrides = dict(schema_overrides or {})
        destination_table = destination_project_dataset_table
        p0 = f'temp/postgres_to_bq/{self.task_id}/{{{{ ts_nodash }}}}/data.{export_format}'
        gcs_temp_path = gcs_temp_path or p0
        cmn.validate_source(
            source_project_dataset_table,
            sql,
            where,
            (shard_size_mb, batch_size, export_format),
        )
        if partition_type not in enums.PartitionType.values():
            raise ValueError(f'Invalid partition_type {partition_type!r}')
        if '' in cluster_fields:
            raise ValueError('cluster_fields cannot contain empty values')
        c: dict[str, Any] = dict(locals())
        c.pop('self', None)
        vars(self).update(c)
        self._keys: tuple[str, ...] = tuple(c)
        if emit_asset:
            self.outlets = [cmn.table_asset('bigquery', destination_table)]

    def _cfg(self) -> dict[str, Any]:
        return {k: getattr(self, k) for k in self._keys}

    def _load_bq(self, ctx: Context, obj: str, fmt: str, sch: str | None) -> None:
        c = self._cfg()
        bkt, dst, cid = c['gcs_bucket'], c['destination_table'], c['gcp_conn_id']
        ad = False if sch else (fmt == 'jsonl')
        kw: dict[str, Any] = {'task_id': f'{self.task_id}_load', 'bucket': bkt}
        kw |= {'source_objects': [obj], 'gcp_conn_id': cid, 'autodetect': ad}
        kw |= {'destination_project_dataset_table': dst, 'source_format': _BQ_FMT[fmt]}
        wd, cd = c['write_disposition'], c['create_disposition']
        kw |= {'write_disposition': wd, 'create_disposition': cd}
        if fmt == 'csv':
            kw |= {'skip_leading_rows': 1, 'quote_character': '"'}
            kw['allow_quoted_newlines'] = True
        if sch:
            kw['schema_object'], kw['schema_object_bucket'] = sch, bkt
        if pb := c['partition_by']:
            kw['time_partitioning'] = {'type': c['partition_type'], 'field': pb}
        if cf := c['cluster_fields']:
            kw['cluster_fields'] = cf
        gcs_to_bigquery.GCSToBigQueryOperator(**kw).execute(ctx)

    def execute(self, context: Context) -> str:
        c, tid = self._cfg(), self.task_id
        bkt, cid, dst = c['gcs_bucket'], c['gcp_conn_id'], c['destination_table']
        if c['dry_run']:
            self.log.info('[DRY RUN] PG -> BQ %s', dst)
            return dst
        st, sq, wh = c['source_project_dataset_table'], c['sql'], c['where']
        src = cmn.build_pg_source_sql(sq, st, wh)
        if c['check_source_exists']:
            pg, ck = c['postgres_conn_id'], c['source_table_check_sql']
            cmn.run_source_sensor('postgres', context, tid, pg, src, ck)
        gp = c['gcs_temp_path']
        obj, sch = gp, c['schema_filename'] or f'{gp}.schema.json'
        try:
            fmt = c['export_format']
            ek: dict[str, Any] = {k: c[k] for k in _EK}
            ek |= {'task_id': f'{tid}_extract', 'source_table': st, 'bucket_name': bkt}
            ek |= {'object_name': gp, 'export_format': fmt, 'schema_filename': sch}
            ext = PostgresToGCSOperator(**ek)
            obj = ext.execute(context).removeprefix(f'gs://{bkt}/')
            sch = ext.schema_filename or sch
            loc = c['dataset_location']
            emp = getattr(ext.last_summary, 'rows_extracted', None) == 0
            e_arg = (src, c) if (emp and c['create_if_empty']) else None
            cmn.ensure_bq_dataset(cid, dst, loc, e_arg)
            if not emp:
                self._load_bq(context, obj, ext.actual_export_format, sch)
            elif not c['create_if_empty']:
                self.log.info('0 rows extracted; skipping load.')
        finally:
            if c['cleanup_temp_files']:
                cmn.cleanup_gcs_prefix(cid, bkt, [obj, sch], log=self.log)
        return dst
