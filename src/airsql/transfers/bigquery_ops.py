"""Direct BigQuery table copy and record/URI load operators."""

from __future__ import annotations

import logging
import time
from collections.abc import Iterable, Mapping
from typing import TYPE_CHECKING, Any

from airflow.sdk import Asset, BaseOperator, XComArg

from airsql import enums
from airsql._extras import require_attr, require_module
from airsql._lineage import build_openlineage_facets
from airsql.modes import OperationSummary
from airsql.table import Table, build_asset_uri

if TYPE_CHECKING:
    from collections.abc import Callable, Collection, Sequence
    from types import ModuleType

    from airflow.providers.google.cloud.hooks.bigquery import BigQueryHook
    from airflow.sdk import Context
    from google.cloud import bigquery
else:
    BigQueryHook: Any = None

_BQ_TWO_PART = 2
_BQ_THREE_PART = 3
_logger = logging.getLogger(__name__)


def _get_bigquery_hook_cls() -> Callable[..., Any]:
    """Return the BigQuery hook class, honoring module-level overrides."""
    if BigQueryHook is not None:
        return BigQueryHook
    return require_attr(
        'airflow.providers.google.cloud.hooks.bigquery',
        'BigQueryHook',
        extra='bigquery',
        package='apache-airflow-providers-google',
        feature='BigQuery operators',
    )


def _bq() -> ModuleType:
    return require_module(
        'google.cloud.bigquery',
        extra='bigquery',
        package='google-cloud-bigquery',
        feature='BigQuery operators',
    )


def _extract_table_id(table: Table | str) -> str:
    if isinstance(table, Table):
        return table.bigquery_table_id()
    if not table.strip():
        raise ValueError('BigQuery table reference cannot be empty')
    return table


def _qualify_table_id(table_id: str, default_project: str | None) -> str:
    parts = table_id.split('.')
    if len(parts) == _BQ_THREE_PART and all(parts):
        return table_id
    if len(parts) == _BQ_TWO_PART and all(parts):
        if not default_project:
            raise ValueError(
                f"Cannot qualify BigQuery table '{table_id}' without a project"
            )
        return f'{default_project}.{table_id}'
    raise ValueError(
        f"Invalid BigQuery table '{table_id}': "
        "expected 'dataset.table' or 'project.dataset.table'"
    )


def _table_asset(table: Table | str, gcp_conn_id: str) -> Asset:
    if isinstance(table, Table):
        return table.as_asset()
    return Asset(uri=build_asset_uri('bigquery', gcp_conn_id, table))


def _dedup_assets(assets: Sequence[Asset]) -> list[Asset]:
    seen: set[str] = set()
    unique: list[Asset] = []
    for asset in assets:
        if asset.uri not in seen:
            seen.add(asset.uri)
            unique.append(asset)
    return unique


def _validate_dispositions(
    write_disposition: str, create_disposition: str
) -> tuple[str, str]:
    wd = write_disposition.upper()
    cd = create_disposition.upper()
    if wd not in enums.WriteDisposition.values():
        raise ValueError(f'Invalid write_disposition {write_disposition!r}')
    if cd not in enums.CreateDisposition.values():
        raise ValueError(f'Invalid create_disposition {create_disposition!r}')
    return wd, cd


def _to_schema_field(spec: Mapping[str, Any]) -> bigquery.SchemaField:
    bq = _bq()
    if 'type' in spec:
        return bq.SchemaField.from_api_repr(dict(spec))
    return bq.SchemaField(
        name=str(spec['name']),
        field_type=str(spec['field_type']),
        mode=str(spec.get('mode', 'NULLABLE')),
    )


def _build_load_job_config(
    *,
    source_format: str,
    write_disposition: str,
    create_disposition: str,
    schema_fields: Sequence[Mapping[str, Any]] | None,
    partition_by: str | None,
    partition_type: str,
    cluster_fields: Sequence[str] | None,
) -> bigquery.LoadJobConfig:
    bq = _bq()
    config_kwargs: dict[str, Any] = {
        'source_format': source_format,
        'write_disposition': write_disposition,
        'create_disposition': create_disposition,
    }
    if schema_fields is not None:
        config_kwargs['schema'] = [_to_schema_field(f) for f in schema_fields]
    if partition_by:
        config_kwargs['time_partitioning'] = bq.TimePartitioning(
            type_=partition_type, field=partition_by
        )
    if cluster_fields:
        config_kwargs['clustering_fields'] = list(cluster_fields)
    return bq.LoadJobConfig(**config_kwargs)


def _materialize_records(records: object) -> list[dict[str, Any]] | None:
    if records is None:
        return None
    if isinstance(records, (str, bytes, Mapping, XComArg)) or not isinstance(
        records, Iterable
    ):
        raise TypeError('records must be a sequence of mappings')
    materialized: list[dict[str, Any]] = []
    for row in records:
        if not isinstance(row, Mapping):
            raise TypeError('Each record must be a mapping')
        materialized.append(dict(row))
    return materialized


class _BigQueryAssetOperator(BaseOperator):
    """Shared OpenLineage facet hooks for BigQuery operators."""

    def get_openlineage_facets_on_start(self) -> object:
        """Return OpenLineage facets from operator inlets and outlets."""
        return build_openlineage_facets(self.inlets or [], self.outlets or [])

    def get_openlineage_facets_on_complete(
        self, task_instance: object = None
    ) -> object:
        """Return OpenLineage facets on task completion."""
        _ = task_instance
        return build_openlineage_facets(self.inlets or [], self.outlets or [])


def _resolve_copy_conn_id(
    gcp_conn_id: str | None,
    destination_table: Table | str,
    raw_sources: Sequence[Table | str],
) -> str:
    if gcp_conn_id is not None:
        return gcp_conn_id
    if isinstance(destination_table, Table):
        return destination_table.conn_id
    return next(
        (s.conn_id for s in raw_sources if isinstance(s, Table)),
        'google_cloud_default',
    )


def _resolve_copy_location(
    location: str | None,
    destination_table: Table | str,
    raw_sources: Sequence[Table | str],
) -> str | None:
    if location is not None:
        return location
    if isinstance(destination_table, Table) and destination_table.location is not None:
        return destination_table.location
    src_locs = {
        s.location
        for s in raw_sources
        if isinstance(s, Table) and s.location is not None
    }
    if len(src_locs) > 1:
        _logger.warning(
            'Conflicting source_tables locations %s; falling back to connection/default location',
            sorted(src_locs),
        )
        return None
    return next(iter(src_locs)) if len(src_locs) == 1 else None


class BigQueryCopyTableOperator(_BigQueryAssetOperator):
    """Copy one or more BigQuery source tables into a destination table."""

    template_fields: Collection[str] = ('source_table_ids', 'destination_table_id')
    ui_color = '#4285f4'

    def __init__(
        self,
        *,
        source_tables: Table | str | Sequence[Table | str],
        destination_table: Table | str,
        gcp_conn_id: str | None = None,
        write_disposition: str = 'WRITE_TRUNCATE',
        create_disposition: str = 'CREATE_IF_NEEDED',
        location: str | None = None,
        emit_asset: bool = True,
        dry_run: bool = False,
        **kwargs: Any,  # noqa: ANN401
    ) -> None:
        raw_sources = (
            [source_tables]
            if isinstance(source_tables, Table | str)
            else list(source_tables)
        )
        if not raw_sources:
            raise ValueError('source_tables cannot be empty')
        conn_id = _resolve_copy_conn_id(gcp_conn_id, destination_table, raw_sources)
        eff_loc = _resolve_copy_location(location, destination_table, raw_sources)
        wd, cd = _validate_dispositions(write_disposition, create_disposition)
        source_table_ids = [_extract_table_id(src) for src in raw_sources]
        destination_table_id = _extract_table_id(destination_table)
        if emit_asset:
            kwargs.setdefault(
                'inlets',
                _dedup_assets([_table_asset(src, conn_id) for src in raw_sources]),
            )
            kwargs.setdefault('outlets', [_table_asset(destination_table, conn_id)])
        super().__init__(**kwargs)
        self.source_table_ids = source_table_ids
        self.destination_table_id = destination_table_id
        self.gcp_conn_id = conn_id
        self.write_disposition = wd
        self.create_disposition = cd
        self.location = eff_loc
        self.emit_asset = emit_asset
        self.is_dry_run = dry_run

    def execute(self, context: Context) -> str:
        """Execute the BigQuery table copy job."""
        _ = context
        if self.is_dry_run:
            summary = OperationSummary(
                operation_type='bigquery_copy',
                format_used='bigquery',
                dry_run=True,
            )
            self.log.info(summary.to_log_summary())
            return self.destination_table_id

        t0 = time.monotonic()
        hook = _get_bigquery_hook_cls()(
            gcp_conn_id=self.gcp_conn_id,
            use_legacy_sql=False,
            **({'location': self.location} if self.location is not None else {}),
        )
        loc = self.location if self.location is not None else hook.location
        client = hook.get_client(location=loc)
        default_project = getattr(client, 'project', None) or hook.project_id
        sources = [_qualify_table_id(t, default_project) for t in self.source_table_ids]
        dst = _qualify_table_id(self.destination_table_id, default_project)
        cfg = _bq().CopyJobConfig(
            write_disposition=self.write_disposition,
            create_disposition=self.create_disposition,
        )
        client.copy_table(sources, dst, job_config=cfg, location=loc).result(
            timeout=600
        )
        summary = OperationSummary(
            operation_type='bigquery_copy',
            duration_seconds=time.monotonic() - t0,
            format_used='bigquery',
        )
        self.log.info(summary.to_log_summary())
        return dst


class BigQueryLoadRecordsOperator(_BigQueryAssetOperator):
    """Load in-memory records or GCS URIs directly into a BigQuery table."""

    template_fields: Collection[str] = (
        'destination_table_id',
        'records',
        'source_uris',
    )
    ui_color = '#4285f4'

    def __init__(
        self,
        *,
        destination_table: Table | str,
        records: Sequence[Mapping[str, Any]] | XComArg | str | None = None,
        source_uris: Sequence[str] | None = None,
        source_format: str = 'NEWLINE_DELIMITED_JSON',
        gcp_conn_id: str | None = None,
        write_disposition: str = 'WRITE_TRUNCATE',
        create_disposition: str = 'CREATE_IF_NEEDED',
        schema_fields: Sequence[Mapping[str, Any]] | None = None,
        partition_by: str | None = None,
        partition_type: str | None = None,
        cluster_fields: Sequence[str] | None = None,
        location: str | None = None,
        emit_asset: bool = True,
        dry_run: bool = False,
        **kwargs: Any,  # noqa: ANN401
    ) -> None:
        if isinstance(source_uris, str):
            raise TypeError('source_uris must be a sequence of URIs, not a string')
        if (records is not None) == bool(source_uris):
            raise ValueError('Provide exactly one of records or source_uris')
        is_tbl = isinstance(destination_table, Table)
        conn_id = (
            gcp_conn_id
            if gcp_conn_id is not None
            else (destination_table.conn_id if is_tbl else 'google_cloud_default')
        )
        if is_tbl:
            location = location if location is not None else destination_table.location
            schema_fields = (
                schema_fields
                if schema_fields is not None
                else destination_table.schema_fields
            )
            partition_by = (
                partition_by
                if partition_by is not None
                else destination_table.partition_by
            )
            cluster_fields = (
                cluster_fields
                if cluster_fields is not None
                else (destination_table.cluster_by or None)
            )
        eff_pt = (
            partition_type
            if partition_type is not None
            else (
                destination_table.partition_type.value
                if is_tbl and destination_table.partition_type is not None
                else 'DAY'
            )
        )
        wd, cd = _validate_dispositions(write_disposition, create_disposition)
        part_type = eff_pt.upper()
        if part_type not in enums.PartitionType.values():
            raise ValueError(f'Invalid partition_type {eff_pt!r}')
        clusters = list(cluster_fields or ())
        if '' in clusters:
            raise ValueError('cluster_fields cannot contain empty values')
        destination_table_id = _extract_table_id(destination_table)
        uris = list(source_uris) if source_uris is not None else None
        if emit_asset:
            if uris:
                kwargs.setdefault('inlets', _dedup_assets([Asset(uri=u) for u in uris]))
            kwargs.setdefault('outlets', [_table_asset(destination_table, conn_id)])
        super().__init__(**kwargs)
        self.destination_table_id = destination_table_id
        self.records = records
        self.source_uris = uris
        self.source_format = source_format
        self.gcp_conn_id = conn_id
        self.write_disposition = wd
        self.create_disposition = cd
        self.schema_fields = [dict(f) for f in schema_fields] if schema_fields else None
        self.partition_by = partition_by
        self.partition_type = part_type
        self.cluster_fields = clusters or None
        self.location = location
        self.emit_asset = emit_asset
        self.is_dry_run = dry_run

    def execute(self, context: Context) -> str:
        """Load JSON records or GCS URIs into BigQuery."""
        _ = context
        records = _materialize_records(self.records)
        if self.is_dry_run:
            summary = OperationSummary(
                operation_type='bigquery_load',
                rows_loaded=len(records) if records is not None else 0,
                format_used=self.source_format.lower(),
                dry_run=True,
            )
            self.log.info(summary.to_log_summary())
            return self.destination_table_id
        if records is not None and len(records) == 0:
            summary = OperationSummary(
                operation_type='bigquery_load',
                rows_loaded=0,
                format_used=self.source_format.lower(),
            )
            self.log.info(summary.to_log_summary())
            return self.destination_table_id

        t0 = time.monotonic()
        hook = _get_bigquery_hook_cls()(
            gcp_conn_id=self.gcp_conn_id,
            use_legacy_sql=False,
            **({'location': self.location} if self.location is not None else {}),
        )
        loc = self.location if self.location is not None else hook.location
        client = hook.get_client(location=loc)
        default_project = getattr(client, 'project', None) or hook.project_id
        dst = _qualify_table_id(self.destination_table_id, default_project)
        cfg = _build_load_job_config(
            source_format=self.source_format,
            write_disposition=self.write_disposition,
            create_disposition=self.create_disposition,
            schema_fields=self.schema_fields,
            partition_by=self.partition_by,
            partition_type=self.partition_type,
            cluster_fields=self.cluster_fields,
        )
        rows_loaded = self._run_load(client, dst, cfg, loc, records=records)
        summary = OperationSummary(
            operation_type='bigquery_load',
            rows_loaded=rows_loaded,
            duration_seconds=time.monotonic() - t0,
            format_used=self.source_format.lower(),
        )
        self.log.info(summary.to_log_summary())
        return dst

    def _run_load(
        self,
        client: bigquery.Client,
        dst: str,
        cfg: bigquery.LoadJobConfig,
        loc: str | None,
        *,
        records: list[dict[str, Any]] | None = None,
    ) -> int:
        if records is not None:
            client.load_table_from_json(
                records, dst, job_config=cfg, location=loc
            ).result(timeout=600)
            return len(records)
        job = client.load_table_from_uri(
            list(self.source_uris or ()), dst, job_config=cfg, location=loc
        )
        job.result(timeout=600)
        out_rows = getattr(job, 'output_rows', None)
        return out_rows if isinstance(out_rows, int) else 0


__all__ = ['BigQueryCopyTableOperator', 'BigQueryLoadRecordsOperator']
