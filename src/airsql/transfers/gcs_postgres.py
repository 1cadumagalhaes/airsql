"""Operator to load Parquet, CSV, or JSONL objects from GCS into PostgreSQL."""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

from airflow.sdk import BaseOperator

from airsql import modes
from airsql._lineage import build_openlineage_facets
from airsql.transfers import _common as cmn

if TYPE_CHECKING:
    from collections.abc import Collection, Iterable, Mapping, Sequence

    from airflow.sdk import Context

_TF = [
    'target_table_name',
    'bucket_name',
    'object_name',
    'delete_where',
    'update_where',
]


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


class GCSToPostgresOperator(BaseOperator):
    """Load Parquet, CSV, or JSONL files from GCS into PostgreSQL via COPY."""

    template_fields: Collection[str] = _TF
    ui_color = '#336791'

    def __init__(
        self,
        target_table_name: str,
        bucket_name: str,
        object_name: str | Sequence[str],
        postgres_conn_id: str,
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
        replace_mode: modes.ReplaceMode | None = None,
        replace_writer_lock: modes.WriterLockMode | None = None,
        allow_empty_snapshot: bool | None = None,
        **kwargs: Any,  # noqa: ANN401
    ) -> None:
        super().__init__(*args, **kwargs)
        if batch_size is not None and batch_size < 1:
            raise ValueError('batch_size must be greater than zero')
        if conflict_columns is not None and not conflict_columns:
            raise ValueError('conflict_columns must not be empty')
        if delete_where is not None and not delete_where.strip():
            raise ValueError('delete_where must not be empty')
        if partition_column is not None and not partition_column.strip():
            raise ValueError('partition_column must not be empty')
        if not object_name or (
            not isinstance(object_name, str)
            and any(not o or not isinstance(o, str) for o in object_name)
        ):
            raise ValueError('object_name must not be empty')
        _validate_replace_options(
            replace_mode,
            replace_writer_lock,
            allow_empty_snapshot,
            replace=replace,
            create_if_missing=create_if_missing,
            create_if_empty=create_if_empty,
            evolve_schema=evolve_schema,
        )
        self.target_table_name, self.bucket_name = target_table_name, bucket_name
        self.object_name: str | list[str] = (
            object_name if isinstance(object_name, str) else list(object_name)
        )
        self.postgres_conn_id = postgres_conn_id
        self.gcp_conn_id, self.partition_column = gcp_conn_id, partition_column
        self.conflict_columns = list(conflict_columns) if conflict_columns else None
        self.replace, self.delete_where = replace, delete_where
        self.replace_mode, self.replace_writer_lock = replace_mode, replace_writer_lock
        self.allow_empty_snapshot = allow_empty_snapshot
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
        self.last_summary: modes.OperationSummary | None = None
        self.strategy, self.table_creation = _strategy(self), _creation(self)
        if emit_asset:
            if not self.inlets:
                objs = (
                    [self.object_name]
                    if isinstance(self.object_name, str)
                    else self.object_name
                )
                self.inlets = [cmn.gcs_asset(bucket_name, o) for o in objs]
            if not self.outlets:
                self.outlets = [
                    cmn.table_asset('postgres', postgres_conn_id, target_table_name)
                ]

    def get_openlineage_facets_on_start(self) -> object:
        """Return OpenLineage facets from operator inlets and outlets."""
        return build_openlineage_facets(self.inlets or [], self.outlets or [])

    def get_openlineage_facets_on_complete(
        self, task_instance: object = None
    ) -> object:
        """Return OpenLineage facets on task completion."""
        _ = task_instance
        return build_openlineage_facets(self.inlets or [], self.outlets or [])

    def execute(self, context: Context) -> str:
        """Execute the GCS-to-PostgreSQL load or exit early in dry-run mode."""
        _ = context
        s = self
        tbl, bkt, obj = s.target_table_name, s.bucket_name, s.object_name
        if s._dry_run:
            s.log.info('[DRY RUN] Load gs://%s/%s -> %s', bkt, obj, tbl)
            return tbl
        pg, gcs, bsz = s.postgres_conn_id, s.gcp_conn_id, s.batch_size
        gp, lto, sto = s.grant_table_privileges, s.lock_timeout, s.statement_timeout
        st, tc = _strategy(s), s.table_creation
        extra_kw: dict[str, Any] = (
            {'source_schema': s.source_schema}
            if isinstance(st, modes.LoadReaderSafeReplace) and s.source_schema
            else {}
        )
        s.last_summary = load_gcs_to_postgres(
            pg, gcs, tbl, bkt, obj, st, tc, bsz, gp, lto, sto, log=s.log, **extra_kw
        )
        return tbl
