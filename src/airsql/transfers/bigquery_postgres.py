"""Operator to transfer data from BigQuery to PostgreSQL via GCS staging."""

from __future__ import annotations

import re
import uuid
from collections.abc import Mapping
from typing import TYPE_CHECKING, Any

from airflow.sdk import BaseOperator

from airsql import enums
from airsql._extras import require_attr, require_module
from airsql._lineage import build_openlineage_facets
from airsql.transfers import _common as cmn
from airsql.transfers.gcs_postgres import (
    GCSToPostgresOperator,
    _validate_replace_options,
)

if TYPE_CHECKING:
    from collections.abc import Callable, Collection, Sequence

    import jinja2
    from airflow.providers.google.cloud.operators.bigquery import (
        BigQueryInsertJobOperator,
    )
    from airflow.sdk import Context

    from airsql import modes
else:
    BigQueryInsertJobOperator: Any = None

_EXTRACT_FMT = {
    'parquet': 'PARQUET',
    'csv': 'CSV',
    'jsonl': 'NEWLINE_DELIMITED_JSON',
    'json': 'NEWLINE_DELIMITED_JSON',
}
_EXPORT_SQL_FMT = {
    'parquet': 'PARQUET',
    'csv': 'CSV',
    'jsonl': 'JSON',
    'json': 'JSON',
}
_TF = [
    'source_table',
    'destination_table',
    'gcs_temp_path',
    'sql',
    'where',
    'delete_where',
    'update_where',
    'source_table_check_sql',
]
_GCS_BUCKET_RE = re.compile(r'^[A-Za-z0-9](?:[A-Za-z0-9._-]{0,220}[A-Za-z0-9])?$')
_FORBIDDEN_OPTION_CHARS = frozenset({"'", '"', '`', ';', '\\', '\n', '\r', '\t', '\0'})
_ASCII_PRINTABLE_MIN = 32
_ASCII_DEL = 127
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


def _has_forbidden_option_chars(value: str) -> bool:
    return (
        any(
            ch in _FORBIDDEN_OPTION_CHARS
            or ch.isspace()
            or ord(ch) < _ASCII_PRINTABLE_MIN
            or ord(ch) == _ASCII_DEL
            for ch in value
        )
        or '--' in value
        or '/*' in value
        or '*/' in value
    )


def _get_insert_job_operator_cls() -> Callable[..., Any]:
    """Return the BigQuery insert-job operator class lazily."""
    if BigQueryInsertJobOperator is not None:
        return BigQueryInsertJobOperator
    return require_attr(
        'airflow.providers.google.cloud.operators.bigquery',
        'BigQueryInsertJobOperator',
        extra='bigquery',
        package='apache-airflow-providers-google',
        feature='BigQueryToPostgresOperator',
    )


def _bigquery_to_gcs_module() -> Any:  # noqa: ANN401
    return globals().get('bigquery_to_gcs') or require_module(
        'airflow.providers.google.cloud.transfers.bigquery_to_gcs',
        extra='bigquery',
        package='apache-airflow-providers-google',
        feature='BigQueryToPostgresOperator',
    )


def __getattr__(name: str) -> Any:  # noqa: ANN401
    if name == 'bigquery_to_gcs':
        return _bigquery_to_gcs_module()
    raise AttributeError(f'module {__name__!r} has no attribute {name!r}')


def _validate_export_options(
    bucket: str, object_path: str, export_format_token: str
) -> str:
    if export_format_token not in {*_EXTRACT_FMT.values(), *_EXPORT_SQL_FMT.values()}:
        raise ValueError(f'Invalid BigQuery export format {export_format_token!r}')
    if not isinstance(bucket, str) or not _GCS_BUCKET_RE.fullmatch(bucket):
        raise ValueError(f'Invalid GCS bucket name {bucket!r}')
    if (
        not isinstance(object_path, str)
        or not object_path
        or object_path.startswith(('gs://', '/'))
        or '//' in object_path
        or _has_forbidden_option_chars(object_path)
    ):
        raise ValueError(f'Invalid GCS staging path {object_path!r}')
    uri = f'gs://{bucket}/{object_path}'
    if _has_forbidden_option_chars(uri):
        raise ValueError(f'Invalid GCS export URI {uri!r}')
    return uri


def _build_export_data_sql(
    uri: str, export_format_sql: str, source_query: str, *, include_header: bool
) -> str:
    options = [f"uri='{uri}'", f"format='{export_format_sql}'", 'overwrite=false']
    if include_header:
        options.append('header=true')
    return f'EXPORT DATA OPTIONS({", ".join(options)}) AS {source_query}'


def _inject_execution_nonce(path: str) -> str:
    if not path or path.startswith(('gs://', '/')) or '//' in path:
        return path
    nonce = f'run_{uuid.uuid4().hex[:8]}'
    parent, sep, name = path.rpartition('/')
    if not sep:
        return f'{nonce}/{name}'
    if not name:
        return f'{parent}/{nonce}/data'
    return f'{parent}/{nonce}/{name}'


def _execution_prefix_pattern(out: str) -> str:
    parent, sep, _ = out.rpartition('/')
    if sep and parent and '*' not in parent:
        return f'{parent}/*'
    return out


def _validate_init_params(
    *,
    source_project_dataset_table: str | None,
    sql_query: str | None,
    where: str | None,
    fmt: str,
    replace: bool,
    conflict_columns: Sequence[str] | None,
    partition_column: str | None,
    delete_where: str | None,
    maximum_bytes_billed: int | None,
    replace_mode: modes.ReplaceMode | None,
    replace_writer_lock: modes.WriterLockMode | None,
    allow_empty_snapshot: bool | None,
    create_if_empty: bool,
    create_if_missing: bool,
    evolve_schema: bool,
) -> None:
    cmn.validate_source(source_project_dataset_table, sql_query, where)
    if fmt not in enums.BigQueryExportFormat.values():
        raise ValueError(f"Unsupported export_format '{fmt}'")
    strategies = (replace, conflict_columns, partition_column, delete_where)
    if sum(map(bool, strategies)) > 1:
        raise ValueError('Load strategies are mutually exclusive')
    if maximum_bytes_billed is not None and (
        isinstance(maximum_bytes_billed, bool) or maximum_bytes_billed <= 0
    ):
        raise ValueError('maximum_bytes_billed must be a positive integer')
    _validate_replace_options(
        replace_mode,
        replace_writer_lock,
        allow_empty_snapshot,
        replace=replace,
        create_if_missing=create_if_missing,
        create_if_empty=create_if_empty,
        evolve_schema=evolve_schema,
    )


class BigQueryToPostgresOperator(BaseOperator):
    """Transfer data from BigQuery to PostgreSQL via GCS staging."""

    template_fields: Collection[str] = _TF
    ui_color = '#336791'

    def __init__(
        self,
        *,
        source_project_dataset_table: str | None = None,
        sql: str | None = None,
        where: str | None = None,
        postgres_conn_id: str,
        destination_table: str,
        gcp_conn_id: str = 'google_cloud_default',
        gcs_bucket: str,
        gcs_temp_path: str | None = None,
        export_format: str = enums.BigQueryExportFormat.PARQUET,
        auto_detect_json_columns: bool = True,
        check_source_exists: bool = True,
        source_table_check_sql: str | None = None,
        conflict_columns: Sequence[str] | None = None,
        replace: bool = True,
        delete_where: str | None = None,
        create_if_empty: bool = False,
        create_if_missing: bool = False,
        evolve_schema: bool = False,
        primary_key: Sequence[str] | None = None,
        update_where: str | None = None,
        lock_timeout: int | str | None = None,
        statement_timeout: int | str | None = None,
        partition_column: str | None = None,
        postgres_type_overrides: Mapping[str, str] | None = None,
        grant_table_privileges: bool = False,
        emit_asset: bool = True,
        cleanup_temp_files: bool = True,
        dry_run: bool = False,
        batch_size: int | None = 50_000,
        maximum_bytes_billed: int | None = None,
        location: str | None = None,
        replace_mode: modes.ReplaceMode | None = None,
        replace_writer_lock: modes.WriterLockMode | None = None,
        allow_empty_snapshot: bool | None = None,
        **kwargs: Any,  # noqa: ANN401
    ) -> None:
        super().__init__(**kwargs)
        fmt = export_format.lower()
        _validate_init_params(
            source_project_dataset_table=source_project_dataset_table,
            sql_query=sql,
            where=where,
            fmt=fmt,
            replace=replace,
            conflict_columns=conflict_columns,
            partition_column=partition_column,
            delete_where=delete_where,
            maximum_bytes_billed=maximum_bytes_billed,
            replace_mode=replace_mode,
            replace_writer_lock=replace_writer_lock,
            allow_empty_snapshot=allow_empty_snapshot,
            create_if_empty=create_if_empty,
            create_if_missing=create_if_missing,
            evolve_schema=evolve_schema,
        )
        self.source_project_dataset_table = source_project_dataset_table
        self.source_table: str = source_project_dataset_table or ''
        self.sql = sql
        self.where = where
        self.postgres_conn_id = postgres_conn_id
        self.destination_table = destination_table
        self.gcp_conn_id = gcp_conn_id
        self.gcs_bucket = gcs_bucket
        self.gcs_temp_path = gcs_temp_path
        self._explicit_gcs_temp_path = gcs_temp_path is not None
        self._temp_path_isolated: bool = False
        self.export_format = fmt
        self.auto_detect_json_columns = auto_detect_json_columns
        self.check_source_exists = check_source_exists
        self.source_table_check_sql = source_table_check_sql
        self.conflict_columns: list[str] | None = (
            list(conflict_columns) if conflict_columns else None
        )
        self.replace = replace
        self.replace_mode = replace_mode
        self.replace_writer_lock = replace_writer_lock
        self.allow_empty_snapshot = allow_empty_snapshot
        self.delete_where = delete_where
        self.create_if_empty = create_if_empty
        self.create_if_missing = create_if_missing
        self.evolve_schema = evolve_schema
        self.primary_key: tuple[str, ...] = tuple(primary_key or ())
        self.update_where = update_where
        self.lock_timeout = lock_timeout
        self.statement_timeout = statement_timeout
        self.partition_column = partition_column
        self.postgres_type_overrides: dict[str, str] = dict(
            postgres_type_overrides or {}
        )
        self.grant_table_privileges = grant_table_privileges
        self.emit_asset = emit_asset
        self.cleanup_temp_files = cleanup_temp_files
        self._dry_run = dry_run
        self.batch_size: int = batch_size or 50_000
        self.maximum_bytes_billed = maximum_bytes_billed
        self.location = location
        self._render_hints: dict[str, Any] = {}
        self._init_assets(emit_asset)

    def _init_assets(self, emit_asset: bool) -> None:
        if not emit_asset:
            return
        if not self.inlets:
            self.inlets = (
                [cmn.table_asset('bigquery', self.gcp_conn_id, self.source_table)]
                if self.source_table
                else []
            )
        if not self.outlets:
            self.outlets = [
                cmn.table_asset(
                    'postgres', self.postgres_conn_id, self.destination_table
                )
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

    def _load_kwargs(self, bq_schema: dict[str, str]) -> dict[str, Any]:
        return {
            'task_id': f'{self.task_id}_load',
            'postgres_conn_id': self.postgres_conn_id,
            'gcp_conn_id': self.gcp_conn_id,
            'conflict_columns': self.conflict_columns,
            'replace': self.replace,
            'replace_mode': self.replace_mode,
            'replace_writer_lock': self.replace_writer_lock,
            'allow_empty_snapshot': self.allow_empty_snapshot,
            'delete_where': self.delete_where,
            'partition_column': self.partition_column,
            'grant_table_privileges': self.grant_table_privileges,
            'create_if_empty': self.create_if_empty,
            'create_if_missing': self.create_if_missing,
            'evolve_schema': self.evolve_schema,
            'primary_key': self.primary_key,
            'update_where': self.update_where,
            'lock_timeout': self.lock_timeout,
            'statement_timeout': self.statement_timeout,
            'postgres_type_overrides': self.postgres_type_overrides,
            'batch_size': self.batch_size,
            'source_schema': bq_schema,
        }

    def _get_source_query(self) -> str:
        if self.sql:
            return self.sql
        t, w = cmn.quote_bq_table(self.source_table), self.where
        q = cmn.raw_sql('SELECT * FROM {} WHERE {}' if w else 'SELECT * FROM {}')
        return q.format(t, *([cmn.raw_sql(w)] if w else ())).as_string(None)

    def _resolve_temp_path(self, context: Mapping[str, Any], fmt: str) -> str:
        if self._explicit_gcs_temp_path and self.gcs_temp_path is not None:
            path = (
                self.gcs_temp_path
                if self._temp_path_isolated
                else _inject_execution_nonce(self.gcs_temp_path)
            )
            if fmt == 'jsonl' and path.endswith('.parquet'):
                return f'{path.removesuffix(".parquet")}.jsonl'
            return path
        merged: dict[str, Any] = {**self._render_hints, **context}
        return cmn.build_attempt_temp_path(
            'temp/bq_to_postgres',
            getattr(self, 'dag_id', None),
            self.task_id,
            merged,
            fmt,
        )

    def _prep_export(
        self, context: Context, *, location: str | None = None
    ) -> tuple[dict[str, str], str, str, str]:
        has_f = bool(self.sql or self.where)
        st = None if has_f else self.source_table
        sq = self._get_source_query() if has_f else None
        sch, jc = cmn.inspect_bigquery_schema(
            self.gcp_conn_id, table=st, sql_query=sq, location=location
        )
        fmt = self.export_format
        if self.auto_detect_json_columns and fmt == 'parquet' and jc:
            self.log.info('Detected JSON columns %s; switching to JSONL', jc)
            fmt = 'jsonl'
        path = self._resolve_temp_path(context, fmt)
        b, d, e = path.rpartition('.')
        wp = f'{b}-*.{e}' if d else f'{path}-*.data'
        return sch, fmt, path, (path if '*' in path else wp)

    def _extract_to_gcs(
        self, context: Context, fmt: str, uri: str, *, location: str | None = None
    ) -> None:
        eid = f'{self.task_id}_extract'
        if self.sql or self.where:
            q = _build_export_data_sql(
                uri,
                _EXPORT_SQL_FMT[fmt],
                self._get_source_query(),
                include_header=(fmt == 'csv'),
            )
            query_cfg: dict[str, Any] = {'query': q, 'useLegacySql': False}
            if self.maximum_bytes_billed is not None:
                query_cfg['maximumBytesBilled'] = str(self.maximum_bytes_billed)
            _get_insert_job_operator_cls()(
                task_id=eid,
                configuration={'query': query_cfg},
                gcp_conn_id=self.gcp_conn_id,
                location=location,
                deferrable=False,
            ).execute(context)
            return
        _bigquery_to_gcs_module().BigQueryToGCSOperator(
            task_id=eid,
            source_project_dataset_table=self.source_table,
            destination_cloud_storage_uris=[uri],
            gcp_conn_id=self.gcp_conn_id,
            export_format=_EXTRACT_FMT[fmt],
            print_header=(fmt == 'csv'),
            location=location,
            deferrable=False,
        ).execute(context)

    @staticmethod
    def _select_load_object(
        bkt: str,
        out: str,
        pre_existing: Mapping[str, object],
        owned: Mapping[str, object],
    ) -> str | list[str]:
        if pre_existing:
            raise ValueError(
                f'GCS staging path gs://{bkt}/{out} has colliding pre-existing objects'
            )
        if owned:
            manifest = sorted(owned)
            return manifest[0] if len(manifest) == 1 else manifest
        raise FileNotFoundError(f'No objects matched gs://{bkt}/{out}')

    def execute(self, context: Context) -> str:
        """Execute BigQuery-to-PostgreSQL transfer via GCS staging."""
        dst, bkt, cid = self.destination_table, self.gcs_bucket, self.gcp_conn_id
        if self._dry_run:
            self.log.info('[DRY RUN] BQ -> %s', dst)
            return dst
        eff_loc = cmn.resolve_bq_location(cid, self.location)
        if self.check_source_exists:
            cmn.run_source_sensor(
                'bigquery',
                context,
                self.task_id,
                cid,
                self._get_source_query(),
                self.source_table_check_sql,
                maximum_bytes_billed=self.maximum_bytes_billed,
                location=eff_loc,
            )
        bq_schema, fmt, _, out = self._prep_export(context, location=eff_loc)
        fmt_tok = (
            _EXPORT_SQL_FMT[fmt] if (self.sql or self.where) else _EXTRACT_FMT[fmt]
        )
        uri = _validate_export_options(bkt, out, fmt_tok)
        gcs_hook = cmn.get_gcs_hook_cls()(gcp_conn_id=cid)
        prefix_pat = _execution_prefix_pattern(out)
        pre_existing = cmn.snapshot_gcs_objects(gcs_hook, bkt, prefix_pat)
        if pre_existing:
            raise ValueError(
                f'GCS staging path gs://{bkt}/{out} already contains existing objects: '
                f'{sorted(pre_existing)[:5]}'
            )
        owned: dict[str, object] = {}
        try:
            self._extract_to_gcs(context, fmt, uri, location=eff_loc)
            listed_prefix = cmn.snapshot_gcs_objects(gcs_hook, bkt, prefix_pat)
            if pre_existing or any(name in pre_existing for name in listed_prefix):
                raise ValueError(
                    f'GCS staging path gs://{bkt}/{out} has colliding pre-existing objects'
                )
            post_objects = cmn.snapshot_gcs_objects(gcs_hook, bkt, out)
            owned = cmn.owned_gcs_objects(pre_existing, post_objects)
            load_obj = self._select_load_object(bkt, out, pre_existing, owned)
            lk = self._load_kwargs(bq_schema)
            GCSToPostgresOperator(
                target_table_name=dst,
                bucket_name=bkt,
                object_name=load_obj,
                **lk,
            ).execute(context)
        finally:
            if self.cleanup_temp_files:
                if not owned:
                    post_objects = cmn.snapshot_gcs_objects(gcs_hook, bkt, prefix_pat)
                    owned = cmn.owned_gcs_objects(pre_existing, post_objects)
                cmn.cleanup_gcs_owned(
                    gcs_hook,
                    bkt,
                    {name: gen for name, gen in owned.items() if gen is not None},
                    log=self.log,
                )
        return dst
