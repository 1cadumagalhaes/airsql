"""Operator to export data from PostgreSQL to Google Cloud Storage."""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

from airflow.sdk import BaseOperator

from airsql import modes
from airsql.enums import PostgresExportFormat
from airsql.transfers import _common as cmn
from airsql.transfers._pg_copy import export_postgres_to_gcs

if TYPE_CHECKING:
    from collections.abc import Collection, Mapping, Sequence

    from airflow.sdk import Context

_TF = ['sql', 'source_table', 'where', 'bucket_name', 'object_name', 'schema_filename']


class PostgresToGCSOperator(BaseOperator):
    """Export PostgreSQL table or query results to GCS via COPY TO STDOUT."""

    template_fields: Collection[str] = _TF
    template_ext: Sequence[str] = ('.sql',)
    ui_color = '#0077b6'

    def __init__(
        self,
        *,
        postgres_conn_id: str,
        bucket_name: str | None = None,
        object_name: str | None = None,
        sql: str | None = None,
        source_table: str | None = None,
        where: str | None = None,
        gcp_conn_id: str = 'google_cloud_default',
        export_format: str = PostgresExportFormat.CSV,
        schema_filename: str | None = None,
        schema_overrides: Mapping[str, str] | None = None,
        use_copy: bool = True,
        use_temp_file: bool = False,
        auto_switch_format: bool = False,
        batch_size: int = 50_000,
        pandas_chunksize: int | None = None,
        shard_size_mb: float | None = None,
        dry_run: bool = False,
        include_header: bool = True,
        delimiter: str = ',',
        quote: str = '"',
        escape: str = '"',
        null: str = '',
        bucket: str | None = None,
        filename: str | None = None,
        **kwargs: Any,  # noqa: ANN401
    ) -> None:
        super().__init__(**kwargs)
        bkt = bucket_name if bucket_name is not None else bucket
        obj = object_name if object_name is not None else filename
        self.postgres_conn_id, self.gcp_conn_id = postgres_conn_id, gcp_conn_id
        self.bucket_name = self.bucket = bkt or ''
        self.object_name = self.filename = obj or ''
        self.sql, self.source_table, self.where = sql, source_table, where
        self.export_format = self.actual_export_format = export_format.lower()
        self.schema_filename = schema_filename
        self.schema_overrides = dict(schema_overrides or {})
        self.use_copy, self.use_temp_file = use_copy, use_temp_file
        self.auto_switch_format = auto_switch_format
        self.batch_size = batch_size if pandas_chunksize is None else pandas_chunksize
        self.shard_size_mb, self._dry_run = shard_size_mb, dry_run
        self.include_header, self.delimiter = include_header, delimiter
        self.quote, self.escape, self.null = quote, escape, null
        self.last_summary: modes.OperationSummary | None = None
        self._validate()

    def _validate(self) -> None:
        if not self.bucket_name or not self.object_name:
            raise ValueError('bucket_name and object_name are required')
        cmn.validate_source(
            self.source_table,
            self.sql,
            None,
            (self.shard_size_mb, self.batch_size, self.export_format),
        )

    def _build_engine(self) -> modes.ExportEngine:
        fmt = PostgresExportFormat(self.export_format)
        if not self.use_copy:
            return modes.ArrowExport(fmt, self.batch_size, self.shard_size_mb)
        a = self.use_temp_file, self.include_header, self.delimiter, self.quote
        return modes.CopyStream(fmt, *a, self.escape, self.null)

    def _get_final_query(self) -> str:
        return cmn.build_pg_source_sql(self.sql, self.source_table, self.where)

    def execute(self, context: Context) -> str:
        """Execute PostgreSQL-to-GCS export or return immediately in dry-run mode."""
        _ = context
        bkt, obj, st = self.bucket_name, self.object_name, self.source_table
        if self._dry_run:
            u = f'gs://{bkt}/{obj}'
            self.log.info('[DRY RUN] Export PG -> %s', u)
            return u
        src = (
            modes.TableSource(st, self.where)
            if st
            else modes.QuerySource(self._get_final_query())
        )
        pg, gcs, eng = self.postgres_conn_id, self.gcp_conn_id, self._build_engine()
        sh, sf, so = self.shard_size_mb, self.schema_filename, self.schema_overrides
        res = export_postgres_to_gcs(
            pg, gcs, src, bkt, obj, eng, sh, sf, so, log=self.log
        )
        self.object_name = self.filename = res.object_name
        self.actual_export_format, self.last_summary = res.export_format, res.summary
        return res.gcs_uri
