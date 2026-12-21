"""Operator to export data from PostgreSQL to Google Cloud Storage."""

from __future__ import annotations

from pathlib import Path
from typing import TYPE_CHECKING, Any

from airflow.sdk import Asset, BaseOperator, ObjectStoragePath

from airsql import modes
from airsql._assets import (
    WriteMetrics,
    init_auto_outlets,
    publish_write_metrics,
    render_with_partition_key_guard,
    resolve_target_assets,
    suppress_auto_outlets,
    validate_asset_partition_key_spec,
)
from airsql._lineage import build_openlineage_facets, is_transient_staging_uri
from airsql.enums import PostgresExportFormat
from airsql.storage import (
    build_write_adapter,
    has_custom_attached_fs,
    is_gcs_path,
    parse_storage_path,
    resolve_filesystem,
    to_asset_uri,
)
from airsql.transfers import _common as cmn

if TYPE_CHECKING:
    from collections.abc import Collection, Iterable, Mapping, Sequence

    import jinja2
    from airflow.sdk import Context

    from airsql._assets import AssetPartitionKeyInput
    from airsql.storage import StoragePathLike
    from airsql.transfers._pg_copy import ExportResult

_TF = [
    'sql',
    'source_table',
    'where',
    'bucket_name',
    'object_name',
    'schema_filename',
    'destination_path',
    'schema_path',
    'asset_partition_key',
]


def _raw_uri_text(value: StoragePathLike) -> str:
    if isinstance(value, str):
        return value
    if isinstance(value, Path):
        return str(value)
    return value.as_uri()


def _keep_raw_path(value: StoragePathLike) -> ObjectStoragePath | str:
    return str(value) if isinstance(value, Path) else value


def _is_transient_asset(asset: object) -> bool:
    uri = getattr(asset, 'uri', None)
    return isinstance(uri, str) and is_transient_staging_uri(uri)


def _strip_transient_assets(assets: Iterable[Any] | None) -> list[Any]:
    return [asset for asset in (assets or ()) if not _is_transient_asset(asset)]


def _filter_asset(asset: Asset) -> list[Asset]:
    return [] if is_transient_staging_uri(asset.uri) else [asset]


def _default_outlets(op: PostgresToGCSOperator) -> list[Asset]:
    if op.destination_path is not None:
        if (
            isinstance(op.destination_path, ObjectStoragePath)
            or '://' in op.destination_path
        ):
            parsed_dest, _ = parse_storage_path(op.destination_path)
            return _filter_asset(Asset(uri=to_asset_uri(parsed_dest)))
        return []
    return _filter_asset(cmn.gcs_asset(op.bucket_name, op.object_name))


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
        destination_path: StoragePathLike | None = None,
        schema_path: StoragePathLike | None = None,
        storage_conn_id: str | None = None,
        asset_partition_key: AssetPartitionKeyInput = None,
        **kwargs: Any,  # noqa: ANN401
    ) -> None:
        user_supplied_outlets = 'outlets' in kwargs
        super().__init__(**kwargs)
        validate_asset_partition_key_spec(asset_partition_key)
        if destination_path is not None and any(
            v is not None for v in (bucket_name, bucket, object_name, filename)
        ):
            raise ValueError(
                'destination_path cannot be combined with bucket_name or object_name'
            )
        if schema_path is not None and schema_filename is not None:
            raise ValueError('schema_path cannot be combined with schema_filename')
        bkt = bucket_name if bucket_name is not None else bucket
        obj = object_name if object_name is not None else filename
        self.postgres_conn_id, self.gcp_conn_id = postgres_conn_id, gcp_conn_id
        self.bucket_name = self.bucket = bkt or ''
        self.object_name = self.filename = obj or ''
        self.destination_path: ObjectStoragePath | str | None = (
            _keep_raw_path(destination_path) if destination_path is not None else None
        )
        self.schema_path: ObjectStoragePath | str | None = (
            _keep_raw_path(schema_path) if schema_path is not None else None
        )
        self.storage_conn_id = storage_conn_id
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
        self.asset_partition_key: AssetPartitionKeyInput = asset_partition_key
        self.last_summary: modes.OperationSummary | None = None
        self.last_uploaded_objects: dict[str, object] = {}
        self._validate()
        if emit_asset:
            if not self.inlets:
                self.inlets = (
                    _filter_asset(
                        cmn.table_asset('postgres', postgres_conn_id, source_table)
                    )
                    if source_table
                    else []
                )
            if not self.outlets:
                self.outlets = _default_outlets(self)
        self.inlets = _strip_transient_assets(self.inlets)
        self.outlets = _strip_transient_assets(self.outlets)
        init_auto_outlets(
            self,
            [o for o in (self.outlets or ()) if isinstance(o, Asset)],
            user_supplied=user_supplied_outlets or not emit_asset,
        )

    def render_template_fields(
        self,
        context: Context,
        jinja_env: jinja2.Environment | None = None,
    ) -> None:
        """Render template fields while preserving callable asset partition keys."""
        render_with_partition_key_guard(
            self, super().render_template_fields, context, jinja_env
        )

    def _openlineage_schemas(self) -> dict[str, dict[str, str]]:
        if not self.schema_overrides:
            return {}
        col_map = dict(self.schema_overrides)
        schemas: dict[str, dict[str, str]] = {}
        for asset in self.outlets or []:
            if not is_transient_staging_uri(asset.uri):
                schemas[asset.uri] = dict(col_map)
        for asset in self.inlets or []:
            if not is_transient_staging_uri(asset.uri) and asset.uri not in schemas:
                schemas[asset.uri] = dict(col_map)
        return schemas

    def get_openlineage_facets_on_start(self) -> object:
        """Return OpenLineage facets from operator inlets and outlets."""
        schemas = self._openlineage_schemas()
        if schemas:
            return build_openlineage_facets(
                self.inlets or [], self.outlets or [], schemas=schemas
            )
        return build_openlineage_facets(self.inlets or [], self.outlets or [])

    def get_openlineage_facets_on_complete(
        self, task_instance: object = None
    ) -> object:
        """Return OpenLineage facets on task completion."""
        _ = task_instance
        schemas = self._openlineage_schemas()
        if schemas:
            return build_openlineage_facets(
                self.inlets or [], self.outlets or [], schemas=schemas
            )
        return build_openlineage_facets(self.inlets or [], self.outlets or [])

    def _validate(self) -> None:
        if self.destination_path is not None:
            parsed_dest, _ = parse_storage_path(self.destination_path)
            if not parsed_dest.name or _raw_uri_text(self.destination_path).endswith(
                '/'
            ):
                raise ValueError(
                    'destination_path must point to a file, not a directory'
                )
        elif not self.bucket_name or not self.object_name:
            raise ValueError('bucket_name and object_name are required')
        if self.schema_path is not None:
            parse_storage_path(self.schema_path)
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

    def _can_use_native_gcs(
        self,
        dest_parsed: ObjectStoragePath,
        dest_conn: str | None,
        sch_parsed: ObjectStoragePath | None,
        sch_conn: str | None,
    ) -> str | None:
        eff_gcp_conn = dest_conn or self.storage_conn_id or self.gcp_conn_id
        dest_ok = (
            is_gcs_path(dest_parsed)
            and bool(dest_parsed.bucket)
            and bool(dest_parsed.key)
            and not has_custom_attached_fs(dest_parsed, conn_id=eff_gcp_conn)
        )
        if not dest_ok:
            return None
        if sch_parsed is not None:
            sch_ok = (
                is_gcs_path(sch_parsed)
                and sch_parsed.bucket == dest_parsed.bucket
                and bool(sch_parsed.key)
                and (sch_conn or eff_gcp_conn) == eff_gcp_conn
                and not has_custom_attached_fs(sch_parsed, conn_id=eff_gcp_conn)
            )
            if not sch_ok:
                return None
        return eff_gcp_conn

    def _publish_export_metrics(
        self, context: Mapping[str, Any] | None, dest_uri: str
    ) -> None:
        target_assets = resolve_target_assets(self, [Asset(uri=dest_uri)])
        publish_write_metrics(
            self,
            context,
            summary=self.last_summary,
            target_assets=target_assets,
            metrics=WriteMetrics(prefer_extracted_rows=True),
            partition_key=self.asset_partition_key,
        )

    def _execute_destination_path(
        self,
        destination_path: ObjectStoragePath | str,
        context: Context | None = None,
    ) -> str:
        dest_parsed, dest_conn = parse_storage_path(destination_path)
        sch_parsed, sch_conn = (
            parse_storage_path(self.schema_path)
            if self.schema_path is not None
            else (None, None)
        )
        if self._dry_run:
            suppress_auto_outlets(self)
            self.last_uploaded_objects = {}
            u = to_asset_uri(dest_parsed)
            self.log.info('[DRY RUN] Export PG -> %s', u)
            return u
        src = (
            modes.TableSource(self.source_table, self.where)
            if self.source_table
            else modes.QuerySource(self._get_final_query())
        )
        pg, eng = self.postgres_conn_id, self._build_engine()
        sh, so = self.shard_size_mb, self.schema_overrides
        eff_gcp_conn = self._can_use_native_gcs(
            dest_parsed, dest_conn, sch_parsed, sch_conn
        )
        self.last_uploaded_objects = {}
        if eff_gcp_conn is not None:
            res = export_postgres_to_gcs(
                pg,
                eff_gcp_conn,
                src,
                dest_parsed.bucket,
                dest_parsed.key,
                eng,
                sh,
                sch_parsed.key if sch_parsed is not None else self.schema_filename,
                so,
                log=self.log,
                normalize_types=self.normalize_types,
                create_only=self.create_only,
                uploaded_receipt=self.last_uploaded_objects,
            )
            self.object_name = self.filename = res.object_name
            self.actual_export_format = res.export_format
            self.last_summary = res.summary
            self.last_uploaded_objects = dict(res.uploaded_objects)
            self._publish_export_metrics(context, res.gcs_uri)
            return res.gcs_uri

        dest_resolved, _ = resolve_filesystem(
            destination_path, conn_id=self.storage_conn_id
        )
        if self.schema_path is not None:
            sch_resolved: ObjectStoragePath | None = resolve_filesystem(
                self.schema_path, conn_id=self.storage_conn_id
            )[0]
        elif self.schema_filename:
            sch_resolved = dest_resolved.parent / self.schema_filename
        else:
            sch_resolved = None
        adapter, dest_key, schema_key = build_write_adapter(
            dest_resolved,
            schema_path=sch_resolved,
            conn_id=self.storage_conn_id,
            log=self.log,
        )
        raw_receipts: dict[str, object] = {}
        try:
            res = export_postgres_to_gcs(
                pg,
                adapter,
                src,
                adapter.bucket_key,
                dest_key,
                eng,
                sh,
                schema_key,
                so,
                log=self.log,
                normalize_types=self.normalize_types,
                create_only=self.create_only,
                uploaded_receipt=raw_receipts,
            )
        finally:
            self.last_uploaded_objects = adapter.map_receipts_to_uris(raw_receipts)
        self.object_name = self.filename = res.object_name
        self.actual_export_format = res.export_format
        self.last_summary = res.summary
        self.last_uploaded_objects = adapter.map_receipts_to_uris(res.uploaded_objects)
        dest_uri = adapter.uri_for_key(res.object_name)
        self._publish_export_metrics(context, dest_uri)
        return dest_uri

    def execute(self, context: Context) -> str:
        """Execute PostgreSQL-to-GCS export or return immediately in dry-run mode."""
        if self.destination_path is not None:
            return self._execute_destination_path(self.destination_path, context)
        bkt, obj, st = self.bucket_name, self.object_name, self.source_table
        if self._dry_run:
            suppress_auto_outlets(self)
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
        self._publish_export_metrics(context, res.gcs_uri)
        return res.gcs_uri
