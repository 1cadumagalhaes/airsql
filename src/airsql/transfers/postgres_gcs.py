"""Operator to export data from PostgreSQL to Google Cloud Storage."""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

from airflow.sdk import BaseOperator

from airsql import modes
from airsql._lineage import build_openlineage_facets
from airsql.enums import PostgresExportFormat
from airsql.transfers import _common as cmn

if TYPE_CHECKING:
    from collections.abc import Collection, Mapping, Sequence

    from airflow.sdk import Context

    from airsql.transfers._pg_copy import ExportResult

_TF = ['sql', 'source_table', 'where', 'bucket_name', 'object_name', 'schema_filename']


def export_postgres_to_gcs(
    *args: Any,  # noqa: ANN401
    **kwargs: Any,  # noqa: ANN401
) -> ExportResult:
    """Forward to the lazy PostgreSQL -> GCS engine implementation."""
    from airsql.transfers._pg_copy import (  # noqa: PLC0415
        export_postgres_to_gcs as impl,
    )

    return impl(*args, **kwargs)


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
        emit_asset: bool = True,
        normalize_types: bool = False,
        create_only: bool = False,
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
        self.batch_size = batch_size if pandas_chunksize is None else pandas_chunksize
        self.shard_size_mb, self._dry_run = shard_size_mb, dry_run
        self.include_header, self.delimiter = include_header, delimiter
        self.quote, self.escape, self.null = quote, escape, null
        self.emit_asset, self.normalize_types = emit_asset, normalize_types
        self.create_only = create_only
        self.last_summary: modes.OperationSummary | None = None
        self.last_uploaded_objects: dict[str, object] = {}
        self._validate()
        if emit_asset:
            if not self.inlets:
                self.inlets = (
                    [cmn.table_asset('postgres', postgres_conn_id, source_table)]
                    if source_table
                    else []
                )
            if not self.outlets:
                self.outlets = [cmn.gcs_asset(self.bucket_name, self.object_name)]

    def get_openlineage_facets_on_start(self) -> object:
        """Return OpenLineage facets from operator inlets and outlets."""
        return build_openlineage_facets(self.inlets or [], self.outlets or [])

    def get_openlineage_facets_on_complete(
        self, task_instance: object = None
    ) -> object:
        """Return OpenLineage facets on task completion."""
        _ = task_instance
        return build_openlineage_facets(self.inlets or [], self.outlets or [])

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
        a = self.use_temp_file, self.include_header, self.delimiter, self.quote
        return modes.CopyStream(fmt, *a, self.escape, self.null)

    def _get_final_query(self) -> str:
        return cmn.build_pg_source_sql(self.sql, self.source_table, self.where)

    def execute(self, context: Context) -> str:
        """Execute PostgreSQL-to-GCS export or return immediately in dry-run mode."""
        _ = context
        bkt, obj, st = self.bucket_name, self.object_name, self.source_table
        if self._dry_run:
            self.last_uploaded_objects = {}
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
        self.last_uploaded_objects = {}
        res = export_postgres_to_gcs(
            pg,
            gcs,
            src,
            bkt,
            obj,
            eng,
            sh,
            sf,
            so,
            log=self.log,
            normalize_types=self.normalize_types,
            create_only=self.create_only,
            uploaded_receipt=self.last_uploaded_objects,
        )
        self.object_name = self.filename = res.object_name
        self.actual_export_format, self.last_summary = res.export_format, res.summary
        self.last_uploaded_objects = dict(res.uploaded_objects)
        return res.gcs_uri
