"""Operator to load Parquet, CSV, or JSONL objects from GCS into PostgreSQL."""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

from airflow.sdk import BaseOperator

from airsql import modes
from airsql.transfers import _common as cmn
from airsql.transfers._pg_copy import load_gcs_to_postgres

if TYPE_CHECKING:
    from collections.abc import Collection, Iterable, Mapping, Sequence

    from airflow.sdk import Context

_TF = ['target_table_name', 'bucket_name', 'object_name', 'delete_where']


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
    if op.replace:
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
        object_name: str,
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
        *args: Any,  # noqa: ANN401
        **kwargs: Any,  # noqa: ANN401
    ) -> None:
        super().__init__(*args, **kwargs)
        if batch_size is not None and batch_size < 1:
            raise ValueError('batch_size must be greater than zero')
        self.target_table_name, self.bucket_name = target_table_name, bucket_name
        self.object_name, self.postgres_conn_id = object_name, postgres_conn_id
        self.gcp_conn_id, self.partition_column = gcp_conn_id, partition_column
        self.conflict_columns = list(conflict_columns) if conflict_columns else None
        self.replace, self.delete_where = replace, delete_where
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
        self.last_summary: modes.OperationSummary | None = None
        self.strategy, self.table_creation = _strategy(self), _creation(self)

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
        s.last_summary = load_gcs_to_postgres(
            pg, gcs, tbl, bkt, obj, st, tc, bsz, gp, lto, sto, log=s.log
        )
        return tbl
