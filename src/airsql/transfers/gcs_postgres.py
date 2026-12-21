"""Operator to load Parquet, CSV, or JSONL objects from GCS into PostgreSQL."""

from __future__ import annotations

from pathlib import Path
from typing import TYPE_CHECKING, Any

from airflow.sdk import Asset, BaseOperator, ObjectStoragePath

from airsql import modes
from airsql._assets import (
    init_auto_outlets,
    publish_write_metrics,
    render_with_partition_key_guard,
    resolve_target_assets,
    suppress_auto_outlets,
    validate_asset_partition_key_spec,
)
from airsql._lineage import build_openlineage_facets, is_transient_staging_uri
from airsql.storage import (
    build_read_adapter,
    expand_storage_paths,
    has_custom_attached_fs,
    is_gcs_path,
    parse_storage_path,
    to_asset_uri,
)
from airsql.transfers import _common as cmn

if TYPE_CHECKING:
    from collections.abc import Collection, Iterable, Mapping, Sequence

    import jinja2
    from airflow.sdk import Context

    from airsql._assets import AssetPartitionKeyInput
    from airsql.schema import SchemaContract
    from airsql.storage import StoragePathLike

_TF = [
    'target_table_name',
    'bucket_name',
    'object_name',
    'source_path',
    'delete_where',
    'update_where',
    'asset_partition_key',
]


def _source_path_items(
    source_path: ObjectStoragePath | str | list[ObjectStoragePath | str],
) -> list[ObjectStoragePath | str]:
    if isinstance(source_path, (str, ObjectStoragePath)):
        return [source_path]
    return list(source_path)


def _normalize_source_path(
    source_path: StoragePathLike | Sequence[StoragePathLike],
) -> ObjectStoragePath | str | list[ObjectStoragePath | str]:
    if isinstance(source_path, (str, Path, ObjectStoragePath)):
        if isinstance(source_path, str) and not source_path.strip():
            raise ValueError('source_path must not be empty')
        parse_storage_path(source_path)
        return str(source_path) if isinstance(source_path, Path) else source_path
    raw_items = list(source_path)
    if not raw_items:
        raise ValueError('source_path must not be empty')
    normalized: list[ObjectStoragePath | str] = []
    for item in raw_items:
        if isinstance(item, str) and not item.strip():
            raise ValueError('source_path must not be empty')
        parse_storage_path(item)
        normalized.append(str(item) if isinstance(item, Path) else item)
    return normalized


def _resolve_init_sources(
    bucket_name: str | None,
    object_name: str | Sequence[str] | None,
    source_path: StoragePathLike | Sequence[StoragePathLike] | None,
) -> tuple[
    str,
    str | list[str],
    ObjectStoragePath | str | list[ObjectStoragePath | str] | None,
]:
    if source_path is not None:
        if bucket_name is not None or object_name is not None:
            raise ValueError(
                'source_path cannot be combined with bucket_name or object_name'
            )
        return ('', '', _normalize_source_path(source_path))
    if not bucket_name:
        raise ValueError('bucket_name is required')
    if not object_name or (
        not isinstance(object_name, str)
        and any(not o or not isinstance(o, str) for o in object_name)
    ):
        raise ValueError('object_name must not be empty')
    obj = object_name if isinstance(object_name, str) else list(object_name)
    return (bucket_name, obj, None)


def load_gcs_to_postgres(
    *args: Any,  # noqa: ANN401
    **kwargs: Any,  # noqa: ANN401
) -> modes.OperationSummary:
    """Forward to the lazy GCS -> PostgreSQL engine implementation."""
    from airsql.transfers._pg_copy import load_gcs_to_postgres as impl  # noqa: PLC0415

    return impl(*args, **kwargs)


def _validate_replace_options(
    replace_mode: modes.ReplaceMode | None,
    replace_writer_lock: modes.WriterLockMode | None,
    allow_empty_snapshot: bool | None,
    *,
    replace: bool,
    create_if_missing: bool = False,
    create_if_empty: bool = False,
    evolve_schema: bool = False,
) -> None:
    if replace_mode is not None and replace_mode not in {'truncate', 'reader_safe'}:
        raise ValueError(
            f"Invalid replace_mode {replace_mode!r}; expected 'truncate' or 'reader_safe'"
        )
    if replace_mode is not None and not replace:
        raise ValueError('replace_mode requires replace=True')
    if replace_writer_lock is not None and replace_writer_lock not in {
        'serialize',
        'fail_fast',
    }:
        raise ValueError(
            f'Invalid replace_writer_lock {replace_writer_lock!r}; '
            "expected 'serialize' or 'fail_fast'"
        )
    if replace_writer_lock is not None and not (
        replace and replace_mode == 'reader_safe'
    ):
        raise ValueError("replace_writer_lock requires replace_mode='reader_safe'")
    if allow_empty_snapshot is not None and not (
        replace and replace_mode == 'reader_safe'
    ):
        raise ValueError("allow_empty_snapshot requires replace_mode='reader_safe'")
    if (
        replace
        and replace_mode == 'reader_safe'
        and any((create_if_missing, create_if_empty, evolve_schema))
    ):
        raise ValueError(
            "replace_mode='reader_safe' does not allow target DDL "
            '(create_if_missing, create_if_empty, evolve_schema)'
        )


def _upsert(op: GCSToPostgresOperator) -> modes.LoadUpsert:
    cols, raw_ex = tuple(op.conflict_columns or ()), op.audit_cols_to_exclude
    ex = modes.DEFAULT_AUDIT_EXCLUDE_COLS if raw_ex is None else frozenset(raw_ex)
    return modes.LoadUpsert(cols, ex, op.update_where)


def _strategy(op: GCSToPostgresOperator) -> modes.LoadStrategy:
    fl = (op.replace, op.conflict_columns, op.partition_column, op.delete_where)
    if sum(map(bool, fl)) > 1:
        raise ValueError('Load strategies are mutually exclusive')
    if op.update_where and not op.conflict_columns:
        raise ValueError('update_where requires conflict_columns')
    _validate_replace_options(
        op.replace_mode,
        op.replace_writer_lock,
        op.allow_empty_snapshot,
        replace=op.replace,
        create_if_missing=op.create_if_missing,
        create_if_empty=op.create_if_empty,
        evolve_schema=op.evolve_schema,
    )
    if op.replace:
        if op.replace_mode == 'reader_safe':
            return modes.LoadReaderSafeReplace(
                writer_lock=op.replace_writer_lock or 'serialize',
                allow_empty_snapshot=(
                    True if op.allow_empty_snapshot is None else op.allow_empty_snapshot
                ),
            )
        return modes.LoadReplace()
    if op.conflict_columns:
        return _upsert(op)
    if pc := op.partition_column:
        bq = op.source_schema.get(pc, '').upper()
        pg_t = op.postgres_type_overrides.get(pc) or cmn.BQ_TO_PG_TYPE_MAP.get(bq)
        return modes.LoadPartitionSwap(column=pc, pg_type=pg_t)
    return modes.LoadDeleteInsert(w) if (w := op.delete_where) else modes.LoadAppend()


def _creation(op: GCSToPostgresOperator) -> modes.TableCreation:
    if op.create_if_missing or op.create_if_empty or op.evolve_schema:
        ov, ss, pk = op.postgres_type_overrides, op.source_schema, op.primary_key
        return modes.CreateTable(op.create_if_empty, ov, ss, pk, op.evolve_schema)
    return modes.RequireExisting()


def _is_transient_asset(asset: object) -> bool:
    uri = getattr(asset, 'uri', None)
    return isinstance(uri, str) and is_transient_staging_uri(uri)


def _strip_transient_assets(assets: Iterable[Any] | None) -> list[Any]:
    return [asset for asset in (assets or ()) if not _is_transient_asset(asset)]


def _init_inlets(op: GCSToPostgresOperator) -> list[Asset]:
    if op.source_path is not None:
        inlet_uris = (
            to_asset_uri(parse_storage_path(p)[0])
            for p in _source_path_items(op.source_path)
            if isinstance(p, ObjectStoragePath) or '://' in p
        )
        return [Asset(uri=u) for u in inlet_uris if not is_transient_staging_uri(u)]
    objs = [op.object_name] if isinstance(op.object_name, str) else op.object_name
    return [
        asset
        for o in objs
        if not is_transient_staging_uri((asset := cmn.gcs_asset(op.bucket_name, o)).uri)
    ]


def _init_assets(
    op: GCSToPostgresOperator,
    *,
    emit_asset: bool,
    user_supplied_outlets: bool,
) -> None:
    if emit_asset:
        if not op.inlets:
            op.inlets = _init_inlets(op)
        if not op.outlets:
            out_asset = cmn.table_asset(
                'postgres', op.postgres_conn_id, op.target_table_name
            )
            op.outlets = [] if is_transient_staging_uri(out_asset.uri) else [out_asset]
    op.inlets = _strip_transient_assets(op.inlets)
    op.outlets = _strip_transient_assets(op.outlets)
    init_auto_outlets(
        op,
        [o for o in (op.outlets or ()) if isinstance(o, Asset)],
        user_supplied=user_supplied_outlets or not emit_asset,
    )


class GCSToPostgresOperator(BaseOperator):
    """Load Parquet, CSV, or JSONL files from GCS into PostgreSQL via COPY."""

    template_fields: Collection[str] = _TF
    ui_color = '#336791'

    def __init__(
        self,
        target_table_name: str,
        bucket_name: str | None = None,
        object_name: str | Sequence[str] | None = None,
        postgres_conn_id: str | None = None,
        gcp_conn_id: str = 'google_cloud_default',
        conflict_columns: Sequence[str] | None = None,
        replace: bool = False,
        delete_where: str | None = None,
        partition_column: str | None = None,
        grant_table_privileges: bool = False,
        create_if_empty: bool = False,
        create_if_missing: bool = False,
        evolve_schema: bool = False,
        primary_key: Sequence[str] | None = None,
        update_where: str | None = None,
        lock_timeout: int | str | None = None,
        statement_timeout: int | str | None = None,
        source_schema: Mapping[str, str] | None = None,
        postgres_type_overrides: Mapping[str, str] | None = None,
        audit_cols_to_exclude: Iterable[str] | None = None,
        dry_run: bool = False,
        batch_size: int | None = 50_000,
        emit_asset: bool = True,
        *args: Any,  # noqa: ANN401
        source_path: StoragePathLike | Sequence[StoragePathLike] | None = None,
        storage_conn_id: str | None = None,
        replace_mode: modes.ReplaceMode | None = None,
        replace_writer_lock: modes.WriterLockMode | None = None,
        allow_empty_snapshot: bool | None = None,
        schema_contract: SchemaContract | None = None,
        asset_partition_key: AssetPartitionKeyInput = None,
        **kwargs: Any,  # noqa: ANN401
    ) -> None:
        user_supplied_outlets = 'outlets' in kwargs
        super().__init__(*args, **kwargs)
        if not postgres_conn_id:
            raise ValueError('postgres_conn_id is required')
        if batch_size is not None and batch_size < 1:
            raise ValueError('batch_size must be greater than zero')
        if conflict_columns is not None and not conflict_columns:
            raise ValueError('conflict_columns must not be empty')
        if delete_where is not None and not delete_where.strip():
            raise ValueError('delete_where must not be empty')
        if partition_column is not None and not partition_column.strip():
            raise ValueError('partition_column must not be empty')
        validate_asset_partition_key_spec(asset_partition_key)
        bkt, obj, norm_source_path = _resolve_init_sources(
            bucket_name, object_name, source_path
        )
        _validate_replace_options(
            replace_mode,
            replace_writer_lock,
            allow_empty_snapshot,
            replace=replace,
            create_if_missing=create_if_missing,
            create_if_empty=create_if_empty,
            evolve_schema=evolve_schema,
        )
        self.target_table_name, self.bucket_name = target_table_name, bkt
        self.object_name: str | list[str] = obj
        self.source_path: (
            ObjectStoragePath | str | list[ObjectStoragePath | str] | None
        ) = norm_source_path
        self.storage_conn_id = storage_conn_id
        self.postgres_conn_id = postgres_conn_id
        self.gcp_conn_id, self.partition_column = gcp_conn_id, partition_column
        self.conflict_columns = list(conflict_columns) if conflict_columns else None
        self.replace, self.delete_where = replace, delete_where
        self.replace_mode, self.replace_writer_lock = replace_mode, replace_writer_lock
        self.allow_empty_snapshot, self.schema_contract = (
            allow_empty_snapshot,
            schema_contract,
        )
        self.grant_table_privileges = grant_table_privileges
        self.create_if_empty = create_if_empty
        self.create_if_missing = create_if_missing
        self.evolve_schema, self.update_where = evolve_schema, update_where
        self.primary_key = tuple(primary_key or ())
        self.lock_timeout, self.statement_timeout = lock_timeout, statement_timeout
        self.source_schema = dict(source_schema or {})
        self.postgres_type_overrides = dict(postgres_type_overrides or {})
        self.audit_cols_to_exclude = audit_cols_to_exclude
        self._dry_run, self.batch_size = dry_run, batch_size or 50_000
        self.emit_asset = emit_asset
        self.asset_partition_key: AssetPartitionKeyInput = asset_partition_key
        self.last_summary: modes.OperationSummary | None = None
        self.strategy, self.table_creation = _strategy(self), _creation(self)
        _init_assets(
            self,
            emit_asset=emit_asset,
            user_supplied_outlets=user_supplied_outlets,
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
        target_schema = {
            col: cmn.BQ_TO_PG_TYPE_MAP.get(dtype.upper(), dtype)
            for col, dtype in self.source_schema.items()
        }
        target_schema.update(self.postgres_type_overrides)
        if not target_schema:
            return {}
        schemas: dict[str, dict[str, str]] = {}
        out_uris = [
            asset.uri
            for asset in (self.outlets or [])
            if not is_transient_staging_uri(asset.uri)
        ]
        if not out_uris:
            default_out_uri = cmn.table_asset(
                'postgres', self.postgres_conn_id, self.target_table_name
            ).uri
            if not is_transient_staging_uri(default_out_uri):
                out_uris = [default_out_uri]
        for uri in out_uris:
            schemas[uri] = dict(target_schema)
        if self.source_schema and self.inlets and len(self.inlets) == 1:
            in_uri = self.inlets[0].uri
            if not is_transient_staging_uri(in_uri) and in_uri not in schemas:
                schemas[in_uri] = dict(self.source_schema)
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

    def _execute_source_path(
        self,
        source_path: ObjectStoragePath | str | list[ObjectStoragePath | str],
        st: modes.LoadStrategy,
        extra_kw: dict[str, Any],
    ) -> modes.OperationSummary:
        raw_items = _source_path_items(source_path)
        parsed_pairs = [parse_storage_path(item) for item in raw_items]
        tbl, pg, bsz = self.target_table_name, self.postgres_conn_id, self.batch_size
        gp, lto, sto = (
            self.grant_table_privileges,
            self.lock_timeout,
            self.statement_timeout,
        )
        tc = self.table_creation
        eff_conns = {
            cid or self.storage_conn_id or self.gcp_conn_id for _, cid in parsed_pairs
        }
        buckets = {p.bucket for p, _ in parsed_pairs}
        native_gcs = (
            all(is_gcs_path(p) and bool(p.key) for p, _ in parsed_pairs)
            and len(buckets) == 1
            and '' not in buckets
            and len(eff_conns) == 1
        )
        if native_gcs:
            eff_conn = next(iter(eff_conns))
            if not any(
                has_custom_attached_fs(p, conn_id=eff_conn) for p, _ in parsed_pairs
            ):
                keys = [p.key for p, _ in parsed_pairs]
                obj: str | list[str] = keys[0] if len(keys) == 1 else keys
                return load_gcs_to_postgres(
                    pg,
                    eff_conn,
                    tbl,
                    next(iter(buckets)),
                    obj,
                    st,
                    tc,
                    bsz,
                    gp,
                    lto,
                    sto,
                    log=self.log,
                    **extra_kw,
                )
        expanded = [
            match
            for raw_item in raw_items
            for match in expand_storage_paths(raw_item, conn_id=self.storage_conn_id)
        ]
        adapter, keys = build_read_adapter(
            expanded, conn_id=self.storage_conn_id, log=self.log
        )
        obj = keys[0] if len(keys) == 1 else keys
        return load_gcs_to_postgres(
            pg,
            adapter,
            tbl,
            adapter.bucket_key,
            obj,
            st,
            tc,
            bsz,
            gp,
            lto,
            sto,
            log=self.log,
            **extra_kw,
        )

    def execute(self, context: Context) -> str:
        """Execute the GCS-to-PostgreSQL load or exit early in dry-run mode."""
        s = self
        tbl, bkt, obj = s.target_table_name, s.bucket_name, s.object_name
        target_assets = resolve_target_assets(
            s, [cmn.table_asset('postgres', s.postgres_conn_id, tbl)]
        )
        if s._dry_run:
            suppress_auto_outlets(s, target_assets)
            if s.source_path is not None:
                uris = [
                    to_asset_uri(parse_storage_path(item)[0])
                    for item in _source_path_items(s.source_path)
                ]
                s.log.info('[DRY RUN] Load %s -> %s', uris, tbl)
            else:
                s.log.info('[DRY RUN] Load gs://%s/%s -> %s', bkt, obj, tbl)
            return tbl
        st = _strategy(s)
        extra_kw: dict[str, Any] = (
            {'source_schema': s.source_schema}
            if isinstance(st, modes.LoadReaderSafeReplace) and s.source_schema
            else {}
        )
        if s.schema_contract is not None:
            extra_kw['schema_contract'] = s.schema_contract
        if s.source_path is not None:
            s.last_summary = s._execute_source_path(s.source_path, st, extra_kw)
        else:
            pg, gcs, bsz = s.postgres_conn_id, s.gcp_conn_id, s.batch_size
            gp, lto, sto = (
                s.grant_table_privileges,
                s.lock_timeout,
                s.statement_timeout,
            )
            s.last_summary = load_gcs_to_postgres(
                pg,
                gcs,
                tbl,
                bkt,
                obj,
                st,
                s.table_creation,
                bsz,
                gp,
                lto,
                sto,
                log=s.log,
                **extra_kw,
            )
        publish_write_metrics(
            s,
            context,
            summary=s.last_summary,
            target_assets=target_assets,
            partition_key=s.asset_partition_key,
        )
        return tbl
