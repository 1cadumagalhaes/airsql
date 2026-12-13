"""Operator to transfer data from BigQuery to PostgreSQL via GCS staging."""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

from airflow.providers.google.cloud.operators.bigquery import BigQueryInsertJobOperator
from airflow.providers.google.cloud.transfers import bigquery_to_gcs
from airflow.sdk import BaseOperator
from psycopg import sql

from airsql import enums
from airsql.transfers import _common as cmn
from airsql.transfers.gcs_postgres import GCSToPostgresOperator

if TYPE_CHECKING:
    from collections.abc import Collection, Mapping, Sequence

    from airflow.sdk import Context

_FMT = {'parquet': 'PARQUET', 'csv': 'CSV', 'jsonl': 'NEWLINE_DELIMITED_JSON'}
_S_LK = 'postgres_conn_id,gcp_conn_id,conflict_columns,replace,delete_where,partition_column,grant_table_privileges,create_if_empty,create_if_missing,evolve_schema,primary_key,update_where,lock_timeout,statement_timeout,postgres_type_overrides,batch_size'
_LK = _S_LK.split(',')
_TF = [
    'source_table',
    'destination_table',
    'gcs_temp_path',
    'sql',
    'where',
    'delete_where',
]


class BigQueryToPostgresOperator(BaseOperator):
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
        **kwargs: Any,  # noqa: ANN401
    ) -> None:
        super().__init__(**kwargs)
        fmt = export_format.lower()
        cmn.validate_source(source_project_dataset_table, sql, where)
        if fmt not in enums.BigQueryExportFormat.values():
            raise ValueError(f"Unsupported export_format '{fmt}'")
        fl = (replace, conflict_columns, partition_column, delete_where)
        if sum(map(bool, fl)) > 1:
            raise ValueError('Load strategies are mutually exclusive')
        r = "{{ run_id | replace(':', '_') | replace('+', '_') }}"
        p0 = f'temp/bq_to_postgres/{self.task_id}/{r}/data.{fmt}'
        export_format, source_table = fmt, source_project_dataset_table or ''
        gcs_temp_path = gcs_temp_path or p0
        conflict_columns = list(conflict_columns) if conflict_columns else None
        primary_key, batch_size = tuple(primary_key or ()), batch_size or 50_000
        postgres_type_overrides = dict(postgres_type_overrides or {})
        c: dict[str, Any] = dict(locals())
        c.pop('self', None)
        vars(self).update(c)
        self._keys: tuple[str, ...] = tuple(c)
        if emit_asset:
            self.outlets = [cmn.table_asset('postgres', destination_table)]

    def _cfg(self) -> dict[str, Any]:
        return {k: getattr(self, k) for k in self._keys}

    def _get_source_query(self) -> str:
        c = self._cfg()
        if c['sql']:
            return c['sql']
        t, w = cmn.quote_bq_table(c['source_table']), c['where']
        q = sql.SQL('SELECT * FROM {} WHERE {}' if w else 'SELECT * FROM {}')
        return q.format(t, *([cmn.raw_sql(w)] if w else ())).as_string(None)

    def _prep_export(self) -> tuple[dict[str, str], str, str, str]:
        c = self._cfg()
        has_f = bool(c['sql'] or c['where'])
        st = None if has_f else c['source_table']
        sq = self._get_source_query() if has_f else None
        sch, jc = cmn.inspect_bigquery_schema(c['gcp_conn_id'], table=st, sql_query=sq)
        fmt, path = c['export_format'], c['gcs_temp_path']
        if c['auto_detect_json_columns'] and fmt == 'parquet' and jc:
            self.log.info('Detected JSON columns %s; switching to JSONL', jc)
            fmt, path = 'jsonl', path.replace('.parquet', '.jsonl')
        b, d, e = path.rpartition('.')
        wp = f'{b}-*.{e}' if d else f'{path}-*.data'
        return sch, fmt, path, (path if '*' in path else wp)

    def execute(self, context: Context) -> str:
        c, tid = self._cfg(), self.task_id
        bkt, cid, dst = c['gcs_bucket'], c['gcp_conn_id'], c['destination_table']
        if c['dry_run']:
            self.log.info('[DRY RUN] BQ -> %s', dst)
            return dst
        if c['check_source_exists']:
            q, ck = self._get_source_query(), c['source_table_check_sql']
            cmn.run_source_sensor('bigquery', context, tid, cid, q, ck)
        bq_schema, fmt, _, out = self._prep_export()
        api, eid, st = _FMT[fmt], f'{tid}_extract', c['source_table']
        try:
            if c['sql'] or c['where']:
                q = f"EXPORT DATA OPTIONS(uri='gs://{bkt}/{out}', format='{api}', overwrite=true) AS {self._get_source_query()}"
                cfg = {'query': {'query': q}}
                BigQueryInsertJobOperator(
                    task_id=eid, configuration=cfg, gcp_conn_id=cid
                ).execute(context)
            else:
                uris = [f'gs://{bkt}/{out}']
                kw_b: dict[str, Any] = {
                    'task_id': eid,
                    'source_project_dataset_table': st,
                }
                kw_b |= {'destination_cloud_storage_uris': uris, 'gcp_conn_id': cid}
                kw_b |= {'export_format': api, 'print_header': fmt == 'csv'}
                bigquery_to_gcs.BigQueryToGCSOperator(**kw_b).execute(context)
            lk: dict[str, Any] = {k: c[k] for k in _LK}
            lk['task_id'], lk['source_schema'] = f'{tid}_load', bq_schema
            GCSToPostgresOperator(dst, bkt, out, **lk).execute(context)
        finally:
            if c['cleanup_temp_files']:
                cmn.cleanup_gcs_prefix(cid, bkt, out, log=self.log)
        return dst
