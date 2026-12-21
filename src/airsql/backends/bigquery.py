"""BigQuery backend with server-side query jobs, dry-run, and native MERGE."""

from __future__ import annotations

import concurrent.futures
import datetime
import decimal
import hashlib
import json
import logging
import re
import string
import time
from contextlib import contextmanager, suppress
from dataclasses import dataclass, replace
from typing import TYPE_CHECKING, Any, Literal, assert_never, cast, overload
from uuid import uuid4

from airsql import backends as _bk
from airsql import modes
from airsql._dataframe import (
    DataFrameType,
    polars_from_arrow,
    require_polars,
    validate_df_type,
)
from airsql._extras import require_attr, require_module
from airsql._recovery import (
    JobCheckpoint,
    ReconciliationRequest,
    TaskStateCheckpointStore,
    compute_operation_fingerprint,
    extract_task_identity,
    reconcile_external_job,
    remaining_timeout,
    resolve_deadline_utc,
    resolve_timeout_seconds,
)
from airsql.scd2 import (
    build_bigquery_scd2_script,
    resolve_scd2_columns,
    translate_bigquery_scd2_error,
)
from airsql.schema import (
    CanonicalType,
    ColumnSpec,
    SchemaContract,
    SchemaContractError,
    SchemaDiff,
    SchemaSpec,
    column_spec_to_bigquery_field,
    evaluate_schema_contract,
    schema_from_bigquery_fields,
    schema_from_dataframe,
)

if TYPE_CHECKING:
    from collections.abc import Callable, Generator, Iterable, Mapping, Sequence
    from types import ModuleType

    import pandas as pd
    from airflow.providers.google.cloud.hooks.bigquery import BigQueryHook
    from google.cloud import bigquery as bq

    from airsql._recovery import (
        CheckpointPrimitive,
        ExternalJobState,
        RecoveryPhase,
    )
    from airsql.planner.external_tables import ExternalTablePlan, ExternalTableSpec
    from airsql.table import Table

_TMO = 600
_LOC = 'us-central1'
_SCD2_SCRIPT_CREATED_MARKER = '__scd2_script_created__'
_logger = logging.getLogger(__name__)
_IDENT_RE = re.compile(r'^[A-Za-z0-9_.\-]+$')
_NOT_MATCHED = string.Template('WHEN NOT MATCHED THEN INSERT ($cols) VALUES ($vals)')
_MATCHED = string.Template('WHEN MATCHED$cond THEN UPDATE SET $assignments')
_SELECT_ALL = string.Template('SELECT * FROM $src')
_DELETE_INSERT_TX = string.Template(
    'BEGIN TRANSACTION;\n'
    'DELETE FROM $tid WHERE $where;\n'
    'INSERT INTO $tid $src;\n'
    'COMMIT TRANSACTION;'
)
_PRE_TRUNCATE_MERGE_TX = string.Template(
    'BEGIN TRANSACTION;\nDELETE FROM $tid WHERE TRUE;\n$merge;\nCOMMIT TRANSACTION;'
)


def _bq() -> ModuleType:
    return require_module(
        'google.cloud.bigquery',
        extra='bigquery',
        package='google-cloud-bigquery',
        feature='BigQueryBackend',
    )


def _bq_exceptions() -> tuple[type[Exception], type[Exception]]:
    mod = require_module(
        'google.api_core.exceptions',
        extra='bigquery',
        package='google-api-core',
        feature='BigQueryBackend',
    )
    return mod.Conflict, mod.NotFound


_BQ_TYPES: tuple[tuple[type, str], ...] = (
    (bool, 'BOOL'),
    (int, 'INT64'),
    (float, 'FLOAT64'),
    (decimal.Decimal, 'NUMERIC'),
    (bytes, 'BYTES'),
    (datetime.datetime, 'TIMESTAMP'),
    (datetime.date, 'DATE'),
)


def _q(name: str) -> str:
    if not _IDENT_RE.fullmatch(name):
        raise ValueError(f'Unsafe BigQuery identifier: {name!r}')
    return f'`{name}`'


def _bq_cast_type(col: ColumnSpec) -> str:
    field_type = str(column_spec_to_bigquery_field(col)['type'])
    if col.canonical_type is CanonicalType.ARRAY:
        return f'ARRAY<{field_type}>'
    return field_type


def _bq_col_list(cols: Sequence[str]) -> str:
    return ', '.join(_q(name) for name in cols)


def _bq_projection(cols: Sequence[str], cast_columns: Mapping[str, ColumnSpec]) -> str:
    parts: list[str] = []
    for name in cols:
        target_col = cast_columns.get(name)
        if target_col is not None:
            parts.append(
                f'CAST({_q(name)} AS {_bq_cast_type(target_col)}) AS {_q(name)}'
            )
        else:
            parts.append(_q(name))
    return ', '.join(parts)


def _bq_projected_source(
    body_sql: str,
    cols: Sequence[str],
    cast_columns: Mapping[str, ColumnSpec],
) -> str:
    projected = _bq_projection(cols, cast_columns)
    return f'SELECT {projected} FROM ({body_sql}) AS _src'  # noqa: S608


def _bq_staged_merge_source(
    table_ref: str,
    cols: Sequence[str],
    cast_columns: Mapping[str, ColumnSpec],
) -> str:
    projected = _bq_projection(cols, cast_columns)
    return f'(SELECT {projected} FROM {table_ref})'  # noqa: S608


def _bq_named_insert_source(
    table_ref: str,
    cols: Sequence[str],
    cast_columns: Mapping[str, ColumnSpec],
) -> str:
    projected = _bq_projection(cols, cast_columns)
    return f'({_bq_col_list(cols)}) SELECT {projected} FROM {table_ref}'  # noqa: S608


def _contract_columns(diff: SchemaDiff) -> tuple[str, ...]:
    return (*diff.matched_columns, *(col.name for col in diff.columns_to_add))


def _needs_bq_projection(diff: SchemaDiff) -> bool:
    return bool(
        diff.reordered
        or diff.cast_columns
        or diff.ignored_source_columns
        or diff.omitted_defaulted_columns
        or diff.columns_to_add
    )


def _add_bq_columns(
    cl: bq.Client,
    tid: str,
    cols_to_add: Sequence[ColumnSpec],
    type_overrides: Mapping[str, str] | None,
) -> None:
    if not cols_to_add:
        return
    update_table = getattr(cl, 'update_table', None)
    if not callable(update_table):
        raise RuntimeError(  # noqa: TRY004
            'BigQuery client does not support update_table; cannot evolve schema'
        )
    mod = _bq()
    tbl = cl.get_table(tid)
    existing = list(tbl.schema or [])
    existing_names = {field.name for field in existing}
    additions = [
        mod.SchemaField.from_api_repr(
            column_spec_to_bigquery_field(
                col, type_overrides=type_overrides, for_evolution=True
            )
        )
        for col in cols_to_add
        if col.name not in existing_names
    ]
    if not additions:
        return
    tbl.schema = [*existing, *additions]
    update_table(tbl, ['schema'])


def _bq_type(val: object) -> str:
    return next((t for c, t in _BQ_TYPES if isinstance(val, c)), 'STRING')


def _pd_to_bq_type(series: pd.Series) -> str:
    pd = require_module('pandas', extra='dataframe', feature='BigQueryBackend')

    dt = series.dtype
    if pd.api.types.is_bool_dtype(dt):
        return 'BOOL'
    if pd.api.types.is_integer_dtype(dt):
        return 'INT64'
    if pd.api.types.is_float_dtype(dt):
        return 'FLOAT64'
    if pd.api.types.is_datetime64_any_dtype(dt):
        return 'TIMESTAMP' if getattr(dt, 'tz', None) is not None else 'DATETIME'
    if pd.api.types.is_object_dtype(dt):
        first = next((v for v in series if v is not None), None)
        if isinstance(first, datetime.date) and not isinstance(
            first, datetime.datetime
        ):
            return 'DATE'
    return 'STRING'


def _df_schema_fields(df: pd.DataFrame, target: Table) -> list[bq.SchemaField]:
    mod = _bq()
    if target.schema_fields:
        return [mod.SchemaField.from_api_repr(f) for f in target.schema_fields]
    return [mod.SchemaField(str(c), _pd_to_bq_type(df[c])) for c in df.columns]


def _qp(
    params: Mapping[str, Any] | None,
) -> list[bq.ScalarQueryParameter | bq.ArrayQueryParameter]:
    if not params:
        return []
    mod = _bq()
    out: list[bq.ScalarQueryParameter | bq.ArrayQueryParameter] = []
    for k, v in params.items():
        if isinstance(v, (list, tuple)):
            first = next((item for item in v if item is not None), None)
            elem_type = _bq_type(first) if first is not None else 'STRING'
            out.append(mod.ArrayQueryParameter(k, elem_type, list(v)))
        else:
            out.append(mod.ScalarQueryParameter(k, _bq_type(v), v))
    return out


def _jkw(t: Table, disp: str) -> dict[str, Any]:
    mod = _bq()
    pt = t.partition_type.value if t.partition_type else mod.TimePartitioningType.DAY
    tp = (
        mod.TimePartitioning(field=t.partition_by, type_=pt) if t.partition_by else None
    )
    return {
        'write_disposition': disp,
        'create_disposition': 'CREATE_IF_NEEDED',
        'time_partitioning': tp,
        'clustering_fields': t.cluster_by or None,
    }


def _load_schema(
    target: Table,
    extra_fields: Sequence[ColumnSpec],
    type_overrides: Mapping[str, str] | None,
) -> list[bq.SchemaField] | None:
    mod = _bq()
    sf = target.schema_fields
    schema = [mod.SchemaField.from_api_repr(f) for f in sf] if sf else None
    if schema is None or not extra_fields:
        return schema
    existing = {field.name for field in schema}
    additions = [
        mod.SchemaField.from_api_repr(
            column_spec_to_bigquery_field(
                col, type_overrides=type_overrides, for_evolution=True
            )
        )
        for col in extra_fields
        if col.name not in existing
    ]
    return [*schema, *additions]


def _load_jkw(target: Table, disp: str, *, schema_update: bool) -> dict[str, Any]:
    jkw = _jkw(target, disp)
    if schema_update:
        jkw['schema_update_options'] = [_bq().SchemaUpdateOption.ALLOW_FIELD_ADDITION]
    return jkw


def _job_metrics(job: object) -> tuple[int | None, int | None]:
    nb = getattr(job, 'total_bytes_processed', None)
    dml = getattr(job, 'num_dml_affected_rows', None)
    if dml is not None:
        _logger.info('BigQuery job affected %d DML rows', dml)
    else:
        _logger.debug('BigQuery job did not report num_dml_affected_rows')
    return nb, dml


def _sum(  # noqa: PLR0913
    op: str,
    t0: float,
    fmt: str,
    rows: int = 0,
    ld: int = 0,
    *,
    dry: bool = False,
    nb: int | None = None,
    warnings: tuple[str, ...] = (),
    errors: tuple[str, ...] = (),
) -> modes.OperationSummary:
    dur = time.monotonic() - t0
    return modes.OperationSummary(
        op, rows, ld, 0, dur, None, fmt, errors, warnings, dry, nb
    )


def _merge_sql(
    tid: str,
    src: str,
    ins: list[str],
    conf: tuple[str, ...],
    upd: list[str],
    wx: str | None,
) -> str:
    on = ' AND '.join(f'target.{_q(c)} = source.{_q(c)}' for c in conf)
    lines = [f'MERGE {_q(tid)} AS target', f'USING {src} AS source', f'ON {on}']
    if upd:
        cond = f' AND ({wx})' if wx else ''
        assigns = ', '.join(f'{_q(c)} = source.{_q(c)}' for c in upd)
        lines.append(_MATCHED.substitute(cond=cond, assignments=assigns))
    cs, vs = ', '.join(_q(c) for c in ins), ', '.join(f'source.{_q(c)}' for c in ins)
    return '\n'.join([*lines, _NOT_MATCHED.substitute(cols=cs, vals=vs)])


_VALID_HANDLE_STATES: tuple[Literal['active', 'succeeded', 'failed'], ...] = (
    'active',
    'succeeded',
    'failed',
)


@dataclass(frozen=True, slots=True, kw_only=True)
class BigQuerySubmitOptions:
    """Options controlling BigQuery job submission and durable recovery."""

    params: Mapping[str, Any] | None = None
    context: Mapping[str, Any] | None = None
    durable: bool = True
    deadline_iso: str | None = None
    target_phase: RecoveryPhase = 'submitted'
    phase_key: str = 'main'
    on_table_created: Callable[[], None] | None = None
    location: str | None = None
    project: str | None = None
    on_job_submitted: Callable[[str, str, str], None] | None = None
    schema_contract: SchemaContract | None = None


def _require_str_field(data: Mapping[str, Any], name: str) -> str:
    value = data.get(name)
    if not isinstance(value, str) or not value:
        raise ValueError(f'BigQueryJobHandle field {name!r} must be a non-empty str')
    return value


def _optional_str_field(data: Mapping[str, Any], name: str) -> str | None:
    value = data.get(name)
    if value is None:
        return None
    if not isinstance(value, str):
        raise TypeError(f'BigQueryJobHandle field {name!r} must be str or None')
    return value


def _int_field(data: Mapping[str, Any], name: str, *, default: int = 0) -> int:
    value = data.get(name, default)
    if isinstance(value, bool) or not isinstance(value, int):
        raise TypeError(f'BigQueryJobHandle field {name!r} must be an int')
    return value


def _bool_field(data: Mapping[str, Any], name: str, *, default: bool) -> bool:
    value = data.get(name, default)
    if not isinstance(value, bool):
        raise TypeError(f'BigQueryJobHandle field {name!r} must be a bool')
    return value


@dataclass(frozen=True, slots=True, kw_only=True)
class BigQueryJobHandle:
    """Serializable handle identifying a submitted or recovered BigQuery job."""

    job_id: str
    project_id: str
    location: str
    conn_id: str
    operation: str
    state: Literal['active', 'succeeded', 'failed']
    destination_table_id: str | None = None
    claimed_table_created: str | None = None
    has_dml_metrics: bool = True
    rows_input: int = 0
    format_used: str = 'sql'
    reattached: bool = False
    checkpoint_phase_key: str = 'main'
    checkpoint_generation: int = 0
    checkpoint_fingerprint: str = ''
    deadline_iso: str | None = None

    def to_deferred_dict(self) -> dict[str, Any]:
        """Serialize handle into pure JSON primitives with no credentials."""
        return {
            'job_id': self.job_id,
            'project_id': self.project_id,
            'location': self.location,
            'conn_id': self.conn_id,
            'operation': self.operation,
            'state': self.state,
            'destination_table_id': self.destination_table_id,
            'claimed_table_created': self.claimed_table_created,
            'has_dml_metrics': self.has_dml_metrics,
            'rows_input': self.rows_input,
            'format_used': self.format_used,
            'reattached': self.reattached,
            'checkpoint_phase_key': self.checkpoint_phase_key,
            'checkpoint_generation': self.checkpoint_generation,
            'checkpoint_fingerprint': self.checkpoint_fingerprint,
            'deadline_iso': self.deadline_iso,
        }

    @classmethod
    def from_deferred_dict(cls, data: Mapping[str, Any]) -> BigQueryJobHandle:
        """Deserialize and validate a handle from deferred trigger state."""
        raw_state = _require_str_field(data, 'state')
        if raw_state not in _VALID_HANDLE_STATES:
            raise ValueError(f'Invalid BigQueryJobHandle state: {raw_state!r}')
        format_used = data.get('format_used', 'sql')
        phase_key = data.get('checkpoint_phase_key', 'main')
        fingerprint = data.get('checkpoint_fingerprint', '')
        if (
            not isinstance(format_used, str)
            or not isinstance(phase_key, str)
            or not isinstance(fingerprint, str)
        ):
            raise TypeError('BigQueryJobHandle string metadata fields must be str')
        return cls(
            job_id=_require_str_field(data, 'job_id'),
            project_id=_require_str_field(data, 'project_id'),
            location=_require_str_field(data, 'location'),
            conn_id=_require_str_field(data, 'conn_id'),
            operation=_require_str_field(data, 'operation'),
            state=raw_state,
            destination_table_id=_optional_str_field(data, 'destination_table_id'),
            claimed_table_created=_optional_str_field(data, 'claimed_table_created'),
            has_dml_metrics=_bool_field(data, 'has_dml_metrics', default=True),
            rows_input=_int_field(data, 'rows_input', default=0),
            format_used=format_used,
            reattached=_bool_field(data, 'reattached', default=False),
            checkpoint_phase_key=phase_key,
            checkpoint_generation=_int_field(data, 'checkpoint_generation', default=0),
            checkpoint_fingerprint=fingerprint,
            deadline_iso=_optional_str_field(data, 'deadline_iso'),
        )


def _classify_bq_job_state(job: object) -> ExternalJobState:
    state = getattr(job, 'state', None)
    if isinstance(state, str):
        upper = state.upper()
        if upper in {'PENDING', 'RUNNING'}:
            return 'active'
        if upper == 'DONE':
            return 'failed' if getattr(job, 'error_result', None) else 'succeeded'
    running = getattr(job, 'running', None)
    if callable(running) and running():
        return 'active'
    if getattr(job, 'error_result', None):
        return 'failed'
    return 'succeeded'


def _optional_job_id_kw(job_id: str | None) -> dict[str, Any]:
    return {'job_id': job_id} if job_id is not None else {}


def _table_ts_iso(tbl: object | None, attr: str) -> str | None:
    if tbl is None:
        return None
    val = getattr(tbl, attr, None)
    if val is None:
        return None
    if isinstance(val, datetime.datetime):
        return val.isoformat()
    return str(val)


def _table_created_iso(tbl: bq.Table | None) -> str | None:
    return _table_ts_iso(tbl, 'created')


def _resolve_bq_check_timeouts(
    timeout_seconds: float | None,
    job_timeout_ms: int | None,
    default_job_timeout_ms: int | None,
) -> tuple[int | None, float]:
    ms_candidates: list[int] = []
    sec_candidates: list[float] = []
    for raw_ms in (default_job_timeout_ms, job_timeout_ms):
        if raw_ms is not None and raw_ms > 0:
            ms_candidates.append(raw_ms)
            sec_candidates.append(raw_ms / 1000.0)
    if timeout_seconds is not None and timeout_seconds > 0:
        ms_candidates.append(max(1, int(timeout_seconds * 1000)))
        sec_candidates.append(float(timeout_seconds))
    eff_job_timeout_ms = min(ms_candidates) if ms_candidates else None
    result_timeout = min(sec_candidates) if sec_candidates else float(_TMO)
    return eff_job_timeout_ms, result_timeout


def _is_bq_timeout_error(exc: BaseException) -> bool:
    if isinstance(exc, (TimeoutError, concurrent.futures.TimeoutError)):
        return True
    if type(exc).__name__ in {'DeadlineExceeded', 'GatewayTimeout'}:
        return True
    msg = str(exc).lower()
    return any(
        token in msg
        for token in (
            'timed out',
            'timeout exceeded',
            'deadline exceeded',
            'job timeout',
        )
    )


def _raise_if_job_error(job: object, job_id: str) -> None:
    if err := getattr(job, 'error_result', None):
        raise RuntimeError(f'BigQuery job {job_id} failed: {err}')


def _raise_if_handle_failed(handle: BigQueryJobHandle, job: object) -> None:
    if handle.state == 'failed':
        _raise_if_job_error(job, handle.job_id)
        raise RuntimeError(f'BigQuery job {handle.job_id} failed')


def _remaining_timeout_seconds(
    deadline_iso: str | None, explicit_timeout: float | None
) -> float:
    if explicit_timeout is not None:
        return explicit_timeout
    if deadline_iso is None:
        return _TMO
    rem = remaining_timeout(resolve_deadline_utc(deadline_iso=deadline_iso))
    if rem is None:
        return _TMO
    return max(rem.total_seconds(), 0.0)


def _is_durable_active(context: Mapping[str, Any] | None, *, durable: bool) -> bool:
    return (
        context is not None
        and durable
        and TaskStateCheckpointStore(context, durable=durable).is_active
    )


def _df_fingerprint(df: pd.DataFrame) -> str:
    dtypes = [(str(c), str(dt)) for c, dt in zip(df.columns, df.dtypes, strict=False)]
    body = df.to_json(
        orient='split',
        date_format='iso',
        double_precision=15,
        default_handler=str,
    )
    payload = json.dumps(
        {'shape': list(df.shape), 'dtypes': dtypes, 'body': body},
        sort_keys=True,
    )
    return hashlib.sha256(payload.encode('utf-8')).hexdigest()[:32]


def _target_fingerprint(
    target: Table,
    tid: str,
    *,
    contract: SchemaContract | None = None,
) -> dict[str, Any]:
    fp: dict[str, Any] = {
        'tid': tid,
        'location': target.location,
        'project': target.project,
        'partition_by': target.partition_by,
        'partition_type': target.partition_type.value
        if target.partition_type
        else None,
        'cluster_by': list(target.cluster_by) if target.cluster_by else None,
        'schema_fields': target.schema_fields,
    }
    eff_contract = contract if contract is not None else target.schema_contract
    if eff_contract is not None:
        fp['schema_contract'] = eff_contract.to_dict()
    return fp


def _mode_fingerprint(mode: modes.WriteMode) -> dict[str, Any]:
    info: dict[str, Any] = {'type': type(mode).__name__}
    if isinstance(mode, modes.Replace):
        info['truncate'] = mode.truncate
    elif isinstance(mode, modes.Merge):
        info.update({
            'conflict_columns': list(mode.conflict_columns),
            'update_columns': list(mode.update_columns)
            if mode.update_columns is not None
            else None,
            'update_where': mode.update_where,
            'pre_truncate': mode.pre_truncate,
        })
    elif isinstance(mode, modes.DeleteInsert):
        info['where'] = mode.where
    elif isinstance(mode, modes.SCD2):
        info.update({
            'business_keys': list(mode.business_keys),
            'tracked_columns': list(mode.tracked_columns)
            if mode.tracked_columns is not None
            else None,
            'valid_from_column': mode.valid_from_column,
            'valid_to_column': mode.valid_to_column,
            'open_valid_to': mode.open_valid_to,
            'is_current_column': mode.is_current_column,
            'effective_at': mode.effective_at,
            'effective_at_column': mode.effective_at_column,
            'duplicate_key_policy': mode.duplicate_key_policy,
            'late_arrival_policy': mode.late_arrival_policy,
            'deduplicate_order_by': list(mode.deduplicate_order_by)
            if mode.deduplicate_order_by is not None
            else None,
        })
    return info


def _format_records(
    res: Iterable[Any], job: object, *, as_dict: bool
) -> list[dict[str, Any]] | list[tuple[Any, ...]]:
    rows = list(res)
    if not rows:
        return []
    if not as_dict:
        return [tuple(r.values() if hasattr(r, 'values') else r) for r in rows]
    schema = getattr(res, 'schema', None) or getattr(job, 'schema', None) or []
    cols = [f.name for f in schema]
    return [
        dict(r.items())
        if hasattr(r, 'items')
        else (
            dict(zip(cols, r, strict=False))
            if cols
            else {str(i): v for i, v in enumerate(r)}
        )
        for r in rows
    ]


def _extract_scalar(res: Iterable[Any]) -> object:
    first = next(iter(res), None)
    if first is None:
        return None
    vals = tuple(first.values()) if hasattr(first, 'values') else tuple(first)
    return vals[0] if vals else None


def _sql_summary_from_job(
    handle: BigQueryJobHandle, job: object, t0: float
) -> modes.OperationSummary:
    nb, dml = _job_metrics(job)
    if handle.operation == 'ddl':
        rows = dml or 0
        return _sum('ddl', t0, handle.format_used, rows, rows, nb=nb)
    warnings: tuple[str, ...] = ()
    if handle.has_dml_metrics and dml is None:
        if handle.format_used == 'dataframe':
            ld = 0
            rows = handle.rows_input
            warnings = (
                'BigQuery DML job did not report num_dml_affected_rows; '
                'rows_loaded is unreported (0).',
            )
        else:
            rows = ld = 0
            warnings = (
                'BigQuery job did not report num_dml_affected_rows; '
                'affected row count is unreported (0).',
            )
    else:
        ld = dml if dml is not None else 0
        rows = handle.rows_input if handle.format_used == 'dataframe' else ld
    return _sum(
        handle.operation, t0, handle.format_used, rows, ld, nb=nb, warnings=warnings
    )


def _load_summary_from_job(
    handle: BigQueryJobHandle, job: object, t0: float
) -> modes.OperationSummary:
    nb, _ = _job_metrics(job)
    out_rows = getattr(job, 'output_rows', None)
    ld = (
        out_rows
        if isinstance(out_rows, int) and not isinstance(out_rows, bool)
        else handle.rows_input
    )
    return _sum(handle.operation, t0, handle.format_used, handle.rows_input, ld, nb=nb)


def _meta_str(meta: Mapping[str, CheckpointPrimitive], key: str) -> str | None:
    value = meta.get(key)
    return value if isinstance(value, str) else None


def _meta_int(
    meta: Mapping[str, CheckpointPrimitive], key: str, *, default: int
) -> int:
    value = meta.get(key)
    if isinstance(value, bool) or not isinstance(value, int):
        return default
    return value


def _meta_bool(
    meta: Mapping[str, CheckpointPrimitive], key: str, *, default: bool
) -> bool:
    value = meta.get(key)
    return value if isinstance(value, bool) else default


def _ensure_read_dataframe_deps(df_type: DataFrameType = 'pandas') -> None:
    validated = validate_df_type(df_type)
    _ = _bq()
    if validated == 'polars':
        _ = require_polars(feature='BigQueryBackend.read_dataframe')
        _ = require_module(
            'pyarrow', extra='dataframe', feature='BigQueryBackend.read_dataframe'
        )
        return
    _ = require_module(
        'pandas', extra='dataframe', feature='BigQueryBackend.read_dataframe'
    )
    _ = require_module(
        'pyarrow', extra='dataframe', feature='BigQueryBackend.read_dataframe'
    )
    _ = require_module(
        'db_dtypes',
        extra='bigquery',
        package='db-dtypes',
        feature='BigQueryBackend.read_dataframe',
    )


def _row_iter_to_polars(row_iter: object, *, feature: str) -> Any:  # noqa: ANN401
    to_arrow = getattr(row_iter, 'to_arrow', None)
    if not callable(to_arrow):
        raise TypeError(
            f"{feature} with df_type='polars' requires a BigQuery RowIterator "
            f'with a callable to_arrow() method (got {type(row_iter).__name__}). '
            'AirSQL does not fall back to to_dataframe() for Polars reads.'
        )
    return polars_from_arrow(to_arrow(), feature=feature)


class _BQReconcileAdapter:
    """ExternalJobAdapter bridging BigQueryBackend to reconcile_external_job."""

    def __init__(
        self,
        backend: BigQueryBackend,
        submit_fn: Callable[[str | None], tuple[str, Any, str | None, str | None]],
    ) -> None:
        self._backend = backend
        self._submit_fn = submit_fn

    def lookup(
        self,
        job_id: str,
        project_id: str | None,
        location: str | None,
    ) -> tuple[ExternalJobState, Any]:
        return self._backend.inspect_job_state(
            job_id, project_id=project_id, location=location
        )

    def submit(
        self,
        job_id: str | None,
    ) -> tuple[str, Any, str | None, str | None]:
        return self._submit_fn(job_id)

    def extract_state(self, job: object) -> ExternalJobState:
        return _classify_bq_job_state(job)

    def is_conflict(self, exc: Exception) -> bool:
        conflict, _ = _bq_exceptions()
        return isinstance(exc, conflict)


@dataclass(frozen=True, slots=True, kw_only=True)
class _ReconcileSpec:
    operation: str
    fingerprint: str
    project_id: str | None
    location: str
    options: BigQuerySubmitOptions
    destination_table_id: str | None = None
    has_dml_metrics: bool = True
    rows_input: int = 0
    format_used: str = 'sql'


@dataclass(frozen=True, slots=True)
class _SqlContractPlan:
    diff: SchemaDiff
    existed: bool
    query_sql: str
    merge_source: str
    delete_insert_src: str
    schema_update: bool
    add_columns: tuple[ColumnSpec, ...]
    source_columns: tuple[str, ...]
    type_overrides: Mapping[str, str]


@dataclass(frozen=True, slots=True)
class _DfContractPlan:
    diff: SchemaDiff
    existed: bool
    prep: pd.DataFrame
    columns: tuple[str, ...]
    schema_update: bool
    load_extra_fields: tuple[ColumnSpec, ...]
    add_columns: tuple[ColumnSpec, ...]
    type_overrides: Mapping[str, str]


@dataclass(frozen=True, slots=True)
class _StagedDmlPlan:
    diff: SchemaDiff
    existed: bool
    columns: tuple[str, ...]
    add_columns: tuple[ColumnSpec, ...]
    type_overrides: Mapping[str, str]


class BigQueryBackend:
    """BigQuery backend executing server-side SQL and DataFrame load jobs."""

    dialect: Literal['postgres', 'bigquery', 'trino', 'duckdb'] = 'bigquery'

    def __init__(
        self,
        conn_id: str,
        *,
        location: str | None = None,
        job_timeout_ms: int | None = None,
        priority: Literal['INTERACTIVE', 'BATCH'] | None = None,
        maximum_bytes_billed: int | None = None,
    ) -> None:
        self.conn_id = conn_id
        self.location = location
        self.job_timeout_ms = job_timeout_ms
        self.priority = priority
        self.maximum_bytes_billed = maximum_bytes_billed

    def _qcfg(
        self,
        qp: Sequence[bq.ScalarQueryParameter | bq.ArrayQueryParameter] | None = None,
        *,
        dry: bool = False,
        destination: str | None = None,
        jkw: Mapping[str, Any] | None = None,
    ) -> bq.QueryJobConfig:
        kw: dict[str, Any] = {
            'use_legacy_sql': False,
            'dry_run': dry,
            'use_query_cache': not dry,
            'query_parameters': list(qp) if qp else [],
        }
        if destination is not None:
            kw['destination'] = destination
        if jkw:
            kw.update(jkw)
        if self.job_timeout_ms is not None:
            kw['job_timeout_ms'] = self.job_timeout_ms
        if self.priority is not None:
            kw['priority'] = self.priority
        if self.maximum_bytes_billed is not None:
            kw['maximum_bytes_billed'] = self.maximum_bytes_billed
        mod = _bq()
        return mod.QueryJobConfig(**kw)

    def _get_hook(self) -> BigQueryHook:
        hook_cls = require_attr(
            'airflow.providers.google.cloud.hooks.bigquery',
            'BigQueryHook',
            extra='bigquery',
            package='apache-airflow-providers-google',
            feature='BigQueryBackend',
        )

        if self.location is not None:
            return hook_cls(
                gcp_conn_id=self.conn_id,
                use_legacy_sql=False,
                location=self.location,
            )
        return hook_cls(gcp_conn_id=self.conn_id, use_legacy_sql=False)

    def _read_ctx(
        self,
        target: Table | None = None,
        *,
        location: str | None = None,
        project: str | None = None,
    ) -> tuple[bq.Client, str]:
        hk = self._get_hook()
        loc = (
            (target.location if target is not None else None)
            or location
            or self.location
            or hk.location
            or _LOC
        )
        proj = (
            (target.project if target is not None else None) or project or hk.project_id
        )
        cl = hk.get_client(project_id=proj, location=loc)
        return cl, loc

    def _ctx(self, target: Table) -> tuple[bq.Client, str, str]:
        cl, loc = self._read_ctx(target)
        return cl, target.bigquery_table_id(default_project=cl.project), loc

    def _initial_deadline_iso(self, explicit: str | None) -> str | None:
        if explicit is not None:
            return explicit
        tmo_s = resolve_timeout_seconds(job_timeout_ms=self.job_timeout_ms)
        dl = resolve_deadline_utc(timeout_seconds=tmo_s)
        return dl.isoformat() if dl is not None else None

    def get_job(
        self,
        job_id: str,
        *,
        project_id: str | None = None,
        location: str | None = None,
    ) -> Any:  # noqa: ANN401
        cl, loc = self._read_ctx(location=location, project=project_id)
        return cl.get_job(
            job_id,
            project=project_id or getattr(cl, 'project', None),
            location=loc,
        )

    def inspect_job_state(
        self,
        job_id: str,
        *,
        project_id: str | None = None,
        location: str | None = None,
    ) -> tuple[ExternalJobState, Any]:
        _, not_found = _bq_exceptions()
        try:
            job = self.get_job(job_id, project_id=project_id, location=location)
        except not_found:
            return 'not_found', None
        return _classify_bq_job_state(job), job

    def cancel_job(
        self,
        job_id: str,
        *,
        project_id: str | None = None,
        location: str | None = None,
    ) -> None:
        cl, loc = self._read_ctx(location=location, project=project_id)
        cl.cancel_job(
            job_id,
            project=project_id or getattr(cl, 'project', None),
            location=loc,
        )

    def cleanup_claimed_shell_by_created(
        self,
        tid: str,
        created_iso: str | None,
        *,
        location: str | None = None,
        project: str | None = None,
    ) -> None:
        if created_iso is None or created_iso == _SCD2_SCRIPT_CREATED_MARKER:
            return
        cl, _ = self._read_ctx(location=location, project=project)
        _, not_found = _bq_exceptions()
        try:
            cur_tbl = cl.get_table(tid)
        except not_found:
            return
        if _table_created_iso(cur_tbl) == created_iso and (cur_tbl.num_rows or 0) == 0:
            cl.delete_table(tid, not_found_ok=True)

    def _notify_if_created_by_iso(
        self,
        tid: str | None,
        created_iso: str | None,
        on_table_created: Callable[[], None] | None,
        *,
        location: str | None = None,
        project: str | None = None,
    ) -> None:
        if tid is None or created_iso is None or on_table_created is None:
            return
        cl, _ = self._read_ctx(location=location, project=project)
        _, not_found = _bq_exceptions()
        try:
            cur_tbl = cl.get_table(tid)
        except not_found:
            return
        if (
            created_iso == _SCD2_SCRIPT_CREATED_MARKER
            or _table_created_iso(cur_tbl) == created_iso
        ):
            on_table_created()

    def mark_checkpoint_phase(
        self,
        handle: BigQueryJobHandle,
        *,
        context: Mapping[str, Any] | None,
        durable: bool = True,
        phase: RecoveryPhase,
    ) -> None:
        store = TaskStateCheckpointStore(context, durable=durable)
        if not store.is_active or not handle.checkpoint_fingerprint:
            return
        checkpoint = JobCheckpoint(
            backend='bigquery',
            operation=handle.operation,
            phase=phase,
            job_id=handle.job_id,
            fingerprint=handle.checkpoint_fingerprint,
            phase_key=handle.checkpoint_phase_key,
            project_id=handle.project_id,
            location=handle.location,
            conn_id=handle.conn_id,
            generation=handle.checkpoint_generation,
            deadline_iso=handle.deadline_iso,
            metadata={
                'destination_table_id': handle.destination_table_id,
                'claimed_table_created': handle.claimed_table_created,
                'has_dml_metrics': handle.has_dml_metrics,
                'rows_input': handle.rows_input,
                'format_used': handle.format_used,
            },
        )
        store.save(checkpoint)

    def _reconcile_job(
        self,
        spec: _ReconcileSpec,
        submit_fn: Callable[[str | None], tuple[str, Any, str | None, str | None]],
        captured: dict[str, Any],
    ) -> tuple[BigQueryJobHandle, Any]:
        opts = spec.options
        store = TaskStateCheckpointStore(opts.context, durable=opts.durable)
        identity = extract_task_identity(opts.context) if store.is_active else None
        base_meta: dict[str, CheckpointPrimitive] = {
            'destination_table_id': spec.destination_table_id,
            'claimed_table_created': None,
            'has_dml_metrics': spec.has_dml_metrics,
            'rows_input': spec.rows_input,
            'format_used': spec.format_used,
        }
        request = ReconciliationRequest(
            store=store,
            identity=identity,
            backend='bigquery',
            operation=spec.operation,
            fingerprint=spec.fingerprint,
            phase_key=opts.phase_key,
            conn_id=self.conn_id,
            project_id=spec.project_id,
            location=spec.location,
            deadline_iso=self._initial_deadline_iso(opts.deadline_iso),
            metadata=base_meta,
            target_phase=opts.target_phase,
        )
        reconciled = reconcile_external_job(
            request, _BQReconcileAdapter(self, submit_fn)
        )
        ckpt = reconciled.checkpoint
        meta = dict(ckpt.metadata)
        updated = False
        for key in (
            'claimed_table_created',
            'destination_table_id',
            'has_dml_metrics',
            'rows_input',
            'format_used',
        ):
            if key in captured and captured[key] is not None:
                meta[key] = captured[key]
                updated = True
        if updated and store.is_active:
            store.save(
                JobCheckpoint(
                    backend='bigquery',
                    operation=ckpt.operation,
                    phase=ckpt.phase,
                    job_id=ckpt.job_id,
                    fingerprint=ckpt.fingerprint,
                    phase_key=ckpt.phase_key,
                    project_id=ckpt.project_id,
                    location=ckpt.location,
                    conn_id=ckpt.conn_id,
                    generation=ckpt.generation,
                    deadline_iso=ckpt.deadline_iso,
                    metadata=meta,
                )
            )
        job = reconciled.job
        proj = str(
            ckpt.project_id or getattr(job, 'project', None) or spec.project_id or ''
        )
        loc = str(ckpt.location or getattr(job, 'location', None) or spec.location)
        handle = BigQueryJobHandle(
            job_id=ckpt.job_id,
            project_id=proj,
            location=loc,
            conn_id=self.conn_id,
            operation=spec.operation,
            state=reconciled.state,
            destination_table_id=_meta_str(meta, 'destination_table_id'),
            claimed_table_created=_meta_str(meta, 'claimed_table_created'),
            has_dml_metrics=_meta_bool(
                meta, 'has_dml_metrics', default=spec.has_dml_metrics
            ),
            rows_input=_meta_int(meta, 'rows_input', default=spec.rows_input),
            format_used=_meta_str(meta, 'format_used') or spec.format_used,
            reattached=reconciled.reattached,
            checkpoint_phase_key=ckpt.phase_key,
            checkpoint_generation=ckpt.generation,
            checkpoint_fingerprint=ckpt.fingerprint,
            deadline_iso=ckpt.deadline_iso,
        )
        if not captured.get('notified') and opts.on_job_submitted is not None:
            opts.on_job_submitted(handle.job_id, handle.project_id, handle.location)
        return handle, job

    def _finish_submit(
        self,
        job_id: str | None,
        job: object,
        cl: bq.Client,
        loc: str,
        opts: BigQuerySubmitOptions,
        captured: dict[str, Any],
    ) -> tuple[str, Any, str | None, str | None]:
        jid = str(job_id or getattr(job, 'job_id', None) or f'airsql_{uuid4().hex}')
        proj = str(
            getattr(job, 'project', None)
            or opts.project
            or getattr(cl, 'project', None)
            or ''
        )
        resolved_loc = str(getattr(job, 'location', None) or loc)
        if opts.on_job_submitted is not None:
            opts.on_job_submitted(jid, proj, resolved_loc)
            captured['notified'] = True
        return jid, job, proj or None, resolved_loc

    def submit_ddl(
        self,
        sql: str,
        *,
        options: BigQuerySubmitOptions | None = None,
    ) -> tuple[BigQueryJobHandle, Any]:
        opts = options or BigQuerySubmitOptions()
        cl, loc = self._read_ctx(location=opts.location, project=opts.project)
        proj = opts.project or getattr(cl, 'project', None)
        qp = _qp(opts.params)
        fp = compute_operation_fingerprint(
            'bigquery', 'ddl', sql, opts.params, loc, proj
        )
        captured: dict[str, Any] = {}

        def _submit(
            job_id: str | None,
        ) -> tuple[str, Any, str | None, str | None]:
            job = cl.query(
                sql,
                job_config=self._qcfg(qp),
                location=loc,
                **_optional_job_id_kw(job_id),
            )
            return self._finish_submit(job_id, job, cl, loc, opts, captured)

        spec = _ReconcileSpec(
            operation='ddl',
            fingerprint=fp,
            project_id=proj,
            location=loc,
            options=opts,
            has_dml_metrics=False,
            format_used='sql',
        )
        return self._reconcile_job(spec, _submit, captured)

    def submit_read_query(
        self,
        sql: str,
        *,
        operation: Literal['dataframe', 'records', 'scalar', 'check'],
        options: BigQuerySubmitOptions | None = None,
        df_type: DataFrameType = 'pandas',
    ) -> tuple[BigQueryJobHandle, Any]:
        if operation == 'dataframe':
            _ensure_read_dataframe_deps(df_type)
        opts = options or BigQuerySubmitOptions()
        cl, loc = self._read_ctx(location=opts.location, project=opts.project)
        proj = opts.project or getattr(cl, 'project', None)
        qp = _qp(opts.params)
        op_name = f'read_{operation}'
        fp = compute_operation_fingerprint(
            'bigquery', op_name, sql, opts.params, loc, proj
        )
        captured: dict[str, Any] = {}

        def _submit(
            job_id: str | None,
        ) -> tuple[str, Any, str | None, str | None]:
            job = cl.query(
                sql,
                job_config=self._qcfg(qp),
                location=loc,
                **_optional_job_id_kw(job_id),
            )
            return self._finish_submit(job_id, job, cl, loc, opts, captured)

        spec = _ReconcileSpec(
            operation=op_name,
            fingerprint=fp,
            project_id=proj,
            location=loc,
            options=opts,
            has_dml_metrics=False,
            format_used='sql',
        )
        return self._reconcile_job(spec, _submit, captured)

    def submit_sql_to_table(
        self,
        sql: str,
        target: Table,
        mode: modes.WriteMode,
        *,
        options: BigQuerySubmitOptions | None = None,
    ) -> tuple[BigQueryJobHandle, Any]:
        if isinstance(mode, modes.Replace) and mode.reader_safe:
            raise ValueError(
                'reader_safe replace is not supported for BigQuery targets'
            )
        opts = options or BigQuerySubmitOptions()
        if isinstance(mode, modes.ExecuteDDL):
            ddl_opts = BigQuerySubmitOptions(
                params=opts.params,
                context=opts.context,
                durable=opts.durable,
                deadline_iso=opts.deadline_iso,
                target_phase=opts.target_phase,
                phase_key=opts.phase_key,
                on_table_created=opts.on_table_created,
                location=opts.location or target.location,
                project=opts.project or target.project,
                on_job_submitted=opts.on_job_submitted,
            )
            return self.submit_ddl(sql, options=ddl_opts)
        cl, tid, loc = self._ctx(target)
        proj = target.project or opts.project or getattr(cl, 'project', None)
        op = type(mode).__name__.lower()
        qp = _qp(opts.params)
        contract = (
            opts.schema_contract
            if opts.schema_contract is not None
            else target.schema_contract
        )
        plan = None
        if contract is not None:
            plan = self._sql_contract_plan(
                (cl, tid, loc), sql, target, mode, contract, qp
            )
        fp = compute_operation_fingerprint(
            'bigquery',
            op,
            sql,
            _target_fingerprint(target, tid, contract=contract),
            _mode_fingerprint(mode),
            opts.params,
            loc,
            proj,
        )
        captured: dict[str, Any] = {}

        def _submit(
            job_id: str | None,
        ) -> tuple[str, Any, str | None, str | None]:
            job = self._submit_sql_write(
                (cl, tid, loc),
                sql,
                target,
                mode,
                qp,
                job_id=job_id,
                on_table_created=opts.on_table_created,
                captured=captured,
                contract_plan=plan,
            )
            return self._finish_submit(job_id, job, cl, loc, opts, captured)

        spec = _ReconcileSpec(
            operation=op,
            fingerprint=fp,
            project_id=proj,
            location=loc,
            options=opts,
            destination_table_id=tid,
            has_dml_metrics=True,
            format_used='sql',
        )
        return self._reconcile_job(spec, _submit, captured)

    def _submit_sql_write(  # noqa: PLR0913
        self,
        ctx: tuple[bq.Client, str, str],
        sql: str,
        target: Table,
        mode: modes.WriteMode,
        qp: Sequence[bq.ScalarQueryParameter | bq.ArrayQueryParameter],
        *,
        job_id: str | None,
        on_table_created: Callable[[], None] | None,
        captured: dict[str, Any],
        contract_plan: _SqlContractPlan | None = None,
    ) -> object:
        cl, tid, loc = ctx
        conflict, _ = _bq_exceptions()
        if contract_plan is not None and contract_plan.add_columns:
            _add_bq_columns(
                cl, tid, contract_plan.add_columns, contract_plan.type_overrides
            )
        if isinstance(mode, (modes.Merge, modes.SCD2)):
            return self._submit_merge_or_scd2_write(
                ctx,
                sql,
                target,
                mode,
                qp,
                job_id=job_id,
                captured=captured,
                contract_plan=contract_plan,
            )
        eff_sql = contract_plan.query_sql if contract_plan is not None else sql
        check_exists = (
            isinstance(mode, (modes.FailIfExists, modes.DeleteInsert))
            or on_table_created is not None
        )
        existed = self._exists(cl, tid) if check_exists else False
        if isinstance(mode, modes.FailIfExists) and existed:
            raise ValueError(f'Table {target} already exists')
        need_schema = not existed and (
            isinstance(mode, modes.FailIfExists) or on_table_created is not None
        )
        claim_schema = (
            self._sql_claim_schema(cl, eff_sql, target, loc, qp)
            if need_schema
            else None
        )
        claimed_tbl, exists_now = self._claim_if_needed(
            ctx,
            target,
            mode,
            existed=existed,
            on_table_created=on_table_created,
            schema=claim_schema,
        )
        captured['claimed_table_created'] = _table_created_iso(claimed_tbl)
        if claimed_tbl is None and isinstance(mode, modes.DeleteInsert) and exists_now:
            src = (
                contract_plan.delete_insert_src
                if contract_plan is not None
                else sql.strip().rstrip(';')
            )
            stmt = _DELETE_INSERT_TX.substitute(tid=_q(tid), where=mode.where, src=src)
            return cl.query(
                stmt,
                job_config=self._qcfg(qp),
                location=loc,
                **_optional_job_id_kw(job_id),
            )
        jkw = _jkw(target, self._disp(mode))
        if contract_plan is not None and contract_plan.schema_update:
            jkw['schema_update_options'] = [
                _bq().SchemaUpdateOption.ALLOW_FIELD_ADDITION
            ]
        cfg = self._qcfg(qp, destination=tid, jkw=jkw)
        try:
            job = self._with_ds_submit(
                cl,
                tid,
                loc,
                lambda: cl.query(
                    eff_sql,
                    job_config=cfg,
                    location=loc,
                    **_optional_job_id_kw(job_id),
                ),
            )
        except Exception as exc:
            if not isinstance(exc, conflict):
                self._cleanup_claimed_shell(cl, tid, claimed_tbl)
            raise
        if claimed_tbl is not None and on_table_created is not None:
            on_table_created()
        return job

    def _submit_merge_or_scd2_write(
        self,
        ctx: tuple[bq.Client, str, str],
        sql: str,
        target: Table,
        mode: modes.Merge | modes.SCD2,
        qp: Sequence[bq.ScalarQueryParameter | bq.ArrayQueryParameter],
        *,
        job_id: str | None,
        captured: dict[str, Any],
        contract_plan: _SqlContractPlan | None = None,
    ) -> object:
        cl, tid, loc = ctx
        if isinstance(mode, modes.Merge):
            if contract_plan is not None:
                sc = list(contract_plan.source_columns)
                merge_src = f'({contract_plan.merge_source})'
            else:
                pr = cl.query(sql, job_config=self._qcfg(qp, dry=True), location=loc)
                sc = [f.name for f in pr.schema] if pr.schema else []
                merge_src = f'({sql})'
            stmt = self._build_merge_statement(cl, target, tid, mode, merge_src, sc, qp)
            return cl.query(
                stmt,
                job_config=self._qcfg(qp),
                location=loc,
                **_optional_job_id_kw(job_id),
            )
        stmt, created_new = self._build_scd2_statement(
            cl, target, tid, mode, loc, sql, qp, contract_plan=contract_plan
        )
        if created_new:
            captured['claimed_table_created'] = _SCD2_SCRIPT_CREATED_MARKER
            return self._with_ds_submit(
                cl,
                tid,
                loc,
                lambda: cl.query(
                    stmt,
                    job_config=self._qcfg(qp),
                    location=loc,
                    **_optional_job_id_kw(job_id),
                ),
            )
        return cl.query(
            stmt,
            job_config=self._qcfg(qp),
            location=loc,
            **_optional_job_id_kw(job_id),
        )

    def submit_load_dataframe(
        self,
        df: pd.DataFrame,
        target: Table,
        mode: modes.WriteMode,
        *,
        timestamp_column: str | None = None,
        stage_table_id: str | None = None,
        options: BigQuerySubmitOptions | None = None,
    ) -> tuple[BigQueryJobHandle, Any]:
        if isinstance(mode, modes.Replace) and mode.reader_safe:
            raise ValueError(
                'reader_safe replace is not supported for BigQuery targets'
            )
        if stage_table_id is None and isinstance(mode, modes.ExecuteDDL):
            raise TypeError('ExecuteDDL mode is not supported for write_dataframe')
        if stage_table_id is None and isinstance(mode, modes.SCD2):
            raise TypeError(
                'SCD2 mode is not supported for write_dataframe; '
                'use SQL execution (execute_sql_to_table)'
            )
        _ = _bq()
        _ = require_module(
            'pandas', extra='dataframe', feature='BigQueryBackend.write_dataframe'
        )
        orig_cols = [str(c) for c in df.columns]
        if not orig_cols:
            raise ValueError('Source DataFrame has no columns')
        opts = options or BigQuerySubmitOptions()
        cl, tid, loc = self._ctx(target)
        proj = target.project or opts.project or getattr(cl, 'project', None)
        dest_tid = stage_table_id or tid
        op = 'stage_load' if stage_table_id is not None else type(mode).__name__.lower()
        contract = (
            opts.schema_contract
            if opts.schema_contract is not None
            else target.schema_contract
        )
        plan = None
        if stage_table_id is None and contract is not None:
            plan = self._df_contract_plan(
                (cl, tid, loc), df, target, mode, timestamp_column, contract
            )
        fp = compute_operation_fingerprint(
            'bigquery',
            op,
            dest_tid,
            _target_fingerprint(target, tid, contract=contract),
            _mode_fingerprint(mode),
            timestamp_column,
            loc,
            proj,
            _df_fingerprint(df),
        )
        captured: dict[str, Any] = {}

        def _submit(
            job_id: str | None,
        ) -> tuple[str, Any, str | None, str | None]:
            if stage_table_id is not None:
                job = self._load_df_submit(
                    cl, df, target, stage_table_id, 'WRITE_TRUNCATE', loc, job_id=job_id
                )
            else:
                job = self._submit_df_write(
                    (cl, tid, loc),
                    df,
                    target,
                    mode,
                    timestamp_column=timestamp_column,
                    on_table_created=opts.on_table_created,
                    job_id=job_id,
                    captured=captured,
                    contract_plan=plan,
                )
            return self._finish_submit(job_id, job, cl, loc, opts, captured)

        spec = _ReconcileSpec(
            operation=op,
            fingerprint=fp,
            project_id=proj,
            location=loc,
            options=opts,
            destination_table_id=dest_tid,
            has_dml_metrics=False,
            rows_input=len(df),
            format_used='dataframe',
        )
        return self._reconcile_job(spec, _submit, captured)

    def _submit_df_write(  # noqa: PLR0913
        self,
        ctx: tuple[bq.Client, str, str],
        df: pd.DataFrame,
        target: Table,
        mode: modes.WriteMode,
        *,
        timestamp_column: str | None,
        on_table_created: Callable[[], None] | None,
        job_id: str | None,
        captured: dict[str, Any],
        contract_plan: _DfContractPlan | None = None,
    ) -> object:
        cl, tid, loc = ctx
        conflict, _ = _bq_exceptions()
        if contract_plan is not None:
            existed = contract_plan.existed
            prep = contract_plan.prep
            if contract_plan.add_columns:
                _add_bq_columns(
                    cl, tid, contract_plan.add_columns, contract_plan.type_overrides
                )
        else:
            orig_cols = [str(c) for c in df.columns]
            existed, schema = self._inspect_table(cl, tid)
            if isinstance(mode, modes.FailIfExists) and existed:
                raise ValueError(f'Table {target} already exists')
            if not isinstance(mode, modes.FailIfExists) and not (
                isinstance(mode, modes.Replace) and not mode.truncate
            ):
                _bk.validate_matched_columns(
                    orig_cols, list(schema), is_empty=df.empty, target_label=target
                )
            prep = _bk.apply_automatic_timestamps(
                self, df, target, timestamp_column, schema=schema
            )
        claim_schema = (
            _df_schema_fields(prep, target)
            if not existed
            and (isinstance(mode, modes.FailIfExists) or on_table_created is not None)
            and (target.schema_fields or target.partition_by or target.cluster_by)
            else None
        )
        claimed_tbl, _ = self._claim_if_needed(
            ctx,
            target,
            mode,
            existed=existed,
            on_table_created=on_table_created,
            schema=claim_schema,
        )
        captured['claimed_table_created'] = _table_created_iso(claimed_tbl)
        captured['rows_input'] = len(prep)
        disp = self._disp(mode)
        try:
            job = self._load_df_submit(
                cl,
                prep,
                target,
                tid,
                disp,
                loc,
                job_id=job_id,
                schema_update=contract_plan.schema_update
                if contract_plan is not None
                else False,
                extra_fields=contract_plan.load_extra_fields
                if contract_plan is not None
                else (),
                type_overrides=contract_plan.type_overrides
                if contract_plan is not None
                else None,
            )
        except Exception as exc:
            if not isinstance(exc, conflict):
                self._cleanup_claimed_shell(cl, tid, claimed_tbl)
            raise
        if claimed_tbl is not None and on_table_created is not None:
            on_table_created()
        return job

    def submit_staged_dataframe_dml(
        self,
        *,
        stage_table_id: str,
        stage_columns: Sequence[str],
        target: Table,
        mode: modes.Merge | modes.DeleteInsert,
        rows_input: int,
        options: BigQuerySubmitOptions | None = None,
        schema_diff: SchemaDiff | None = None,
    ) -> tuple[BigQueryJobHandle, Any]:
        opts = options or BigQuerySubmitOptions()
        cl, tid, loc = self._ctx(target)
        proj = target.project or opts.project or getattr(cl, 'project', None)
        op = type(mode).__name__.lower()
        cols = list(stage_columns)
        contract = (
            opts.schema_contract
            if opts.schema_contract is not None
            else target.schema_contract
        )
        plan = None
        if contract is not None:
            plan = self._staged_dml_contract_plan(
                (cl, tid, loc),
                stage_table_id,
                cols,
                target,
                contract,
                schema_diff,
            )
        dml_cols = list(plan.columns) if plan is not None else cols
        fp = compute_operation_fingerprint(
            'bigquery',
            f'staged_{op}',
            stage_table_id,
            cols,
            _target_fingerprint(target, tid, contract=contract),
            _mode_fingerprint(mode),
            rows_input,
            loc,
            proj,
        )
        captured: dict[str, Any] = {}

        def _submit(
            job_id: str | None,
        ) -> tuple[str, Any, str | None, str | None]:
            if isinstance(mode, modes.Merge) and mode.pre_truncate and rows_input == 0:
                raise ValueError(
                    'Refusing to pre_truncate target with 0 rows in source DataFrame'
                )
            if plan is not None and plan.add_columns:
                _add_bq_columns(cl, tid, plan.add_columns, plan.type_overrides)
            if isinstance(mode, modes.Merge):
                if plan is not None:
                    merge_src = _bq_staged_merge_source(
                        _q(stage_table_id), dml_cols, plan.diff.cast_columns
                    )
                    stmt = self._build_merge_statement(
                        cl, target, tid, mode, merge_src, dml_cols, qp=None
                    )
                else:
                    stmt = self._build_merge_statement(
                        cl, target, tid, mode, _q(stage_table_id), cols, qp=None
                    )
            else:
                if plan is not None:
                    src = _bq_named_insert_source(
                        _q(stage_table_id), dml_cols, plan.diff.cast_columns
                    )
                else:
                    src = _SELECT_ALL.substitute(src=_q(stage_table_id))
                stmt = _DELETE_INSERT_TX.substitute(
                    tid=_q(tid),
                    where=mode.where,
                    src=src,
                )
            job = cl.query(
                stmt,
                job_config=self._qcfg(),
                location=loc,
                **_optional_job_id_kw(job_id),
            )
            return self._finish_submit(job_id, job, cl, loc, opts, captured)

        spec = _ReconcileSpec(
            operation=op,
            fingerprint=fp,
            project_id=proj,
            location=loc,
            options=opts,
            destination_table_id=tid,
            has_dml_metrics=True,
            rows_input=rows_input,
            format_used='dataframe',
        )
        return self._reconcile_job(spec, _submit, captured)

    def _resolve_job_for_finalize(self, handle: BigQueryJobHandle, job: object) -> Any:  # noqa: ANN401
        if job is not None:
            return job
        return self.get_job(
            handle.job_id, project_id=handle.project_id, location=handle.location
        )

    def finalize_sql_job(
        self,
        handle: BigQueryJobHandle,
        *,
        timeout: float | None = None,
        job: object = None,
        t0: float | None = None,
    ) -> modes.OperationSummary:
        start = t0 if t0 is not None else time.monotonic()
        tmo = _remaining_timeout_seconds(handle.deadline_iso, timeout)
        resolved = self._resolve_job_for_finalize(handle, job)
        try:
            _raise_if_job_error(resolved, handle.job_id)
            resolved.result(timeout=tmo)
        except Exception as exc:
            if handle.destination_table_id and handle.claimed_table_created:
                self.cleanup_claimed_shell_by_created(
                    handle.destination_table_id,
                    handle.claimed_table_created,
                    location=handle.location,
                    project=handle.project_id,
                )
            if (translated := translate_bigquery_scd2_error(exc)) is not None:
                raise translated from exc
            raise
        return _sql_summary_from_job(handle, resolved, start)

    @overload
    def finalize_read_dataframe(
        self,
        handle: BigQueryJobHandle,
        *,
        timeout: float | None = None,
        job: object = None,
        df_type: Literal['pandas'] = 'pandas',
    ) -> pd.DataFrame: ...

    @overload
    def finalize_read_dataframe(
        self,
        handle: BigQueryJobHandle,
        *,
        timeout: float | None = None,
        job: object = None,
        df_type: Literal['polars'],
    ) -> Any: ...  # noqa: ANN401

    @overload
    def finalize_read_dataframe(
        self,
        handle: BigQueryJobHandle,
        *,
        timeout: float | None = None,
        job: object = None,
        df_type: DataFrameType = 'pandas',
    ) -> Any: ...  # noqa: ANN401

    def finalize_read_dataframe(
        self,
        handle: BigQueryJobHandle,
        *,
        timeout: float | None = None,
        job: object = None,
        df_type: DataFrameType = 'pandas',
    ) -> Any:
        validated = validate_df_type(df_type)
        if validated == 'polars':
            _ensure_read_dataframe_deps('polars')
        tmo = _remaining_timeout_seconds(handle.deadline_iso, timeout)
        resolved = self._resolve_job_for_finalize(handle, job)
        _raise_if_job_error(resolved, handle.job_id)
        row_iter = resolved.result(timeout=tmo)
        if validated == 'polars':
            return _row_iter_to_polars(
                row_iter, feature='BigQueryBackend.finalize_read_dataframe'
            )
        return _bk.normalize_dataframe_dtypes(row_iter.to_dataframe())

    def finalize_read_records(
        self,
        handle: BigQueryJobHandle,
        *,
        as_dict: bool = True,
        timeout: float | None = None,
        job: object = None,
    ) -> list[dict[str, Any]] | list[tuple[Any, ...]]:
        tmo = _remaining_timeout_seconds(handle.deadline_iso, timeout)
        resolved = self._resolve_job_for_finalize(handle, job)
        _raise_if_job_error(resolved, handle.job_id)
        res = resolved.result(timeout=tmo)
        return _format_records(res, resolved, as_dict=as_dict)

    def finalize_read_scalar(
        self,
        handle: BigQueryJobHandle,
        *,
        timeout: float | None = None,
        job: object = None,
    ) -> object:
        tmo = _remaining_timeout_seconds(handle.deadline_iso, timeout)
        resolved = self._resolve_job_for_finalize(handle, job)
        _raise_if_job_error(resolved, handle.job_id)
        res = resolved.result(timeout=tmo)
        return _extract_scalar(res)

    def finalize_load_dataframe(
        self,
        handle: BigQueryJobHandle,
        *,
        timeout: float | None = None,
        job: object = None,
        t0: float | None = None,
    ) -> modes.OperationSummary:
        start = t0 if t0 is not None else time.monotonic()
        tmo = _remaining_timeout_seconds(handle.deadline_iso, timeout)
        resolved = self._resolve_job_for_finalize(handle, job)
        try:
            _raise_if_job_error(resolved, handle.job_id)
            resolved.result(timeout=tmo)
        except Exception:
            if handle.destination_table_id and handle.claimed_table_created:
                self.cleanup_claimed_shell_by_created(
                    handle.destination_table_id,
                    handle.claimed_table_created,
                    location=handle.location,
                    project=handle.project_id,
                )
            raise
        return _load_summary_from_job(handle, resolved, start)

    def _run_durable_read[R](
        self,
        handle: BigQueryJobHandle,
        job: object,
        *,
        context: Mapping[str, Any] | None,
        durable: bool,
        finalize_fn: Callable[[], R],
    ) -> R:
        try:
            _raise_if_handle_failed(handle, job)
            result = finalize_fn()
        except Exception:
            self.mark_checkpoint_phase(
                handle, context=context, durable=durable, phase='failed'
            )
            raise
        self.mark_checkpoint_phase(
            handle, context=context, durable=durable, phase='completed'
        )
        return result

    def _run_durable_write(
        self,
        handle: BigQueryJobHandle,
        job: object,
        *,
        context: Mapping[str, Any] | None,
        durable: bool,
        t0: float,
        is_load: bool = False,
    ) -> modes.OperationSummary:
        try:
            _raise_if_handle_failed(handle, job)
            if (
                handle.state == 'succeeded'
                and str(getattr(job, 'state', '')).upper() == 'DONE'
            ):
                summary = (
                    _load_summary_from_job(handle, job, t0)
                    if is_load
                    else _sql_summary_from_job(handle, job, t0)
                )
            elif is_load:
                summary = self.finalize_load_dataframe(handle, job=job, t0=t0)
            else:
                summary = self.finalize_sql_job(handle, job=job, t0=t0)
        except Exception:
            self.mark_checkpoint_phase(
                handle, context=context, durable=durable, phase='failed'
            )
            raise
        self.mark_checkpoint_phase(
            handle, context=context, durable=durable, phase='completed'
        )
        return summary

    @overload
    def read_dataframe(
        self,
        sql: str,
        *,
        params: Mapping[str, Any] | None = None,
        context: Mapping[str, Any] | None = None,
        durable: bool = True,
        df_type: Literal['pandas'] = 'pandas',
    ) -> pd.DataFrame: ...

    @overload
    def read_dataframe(
        self,
        sql: str,
        *,
        params: Mapping[str, Any] | None = None,
        context: Mapping[str, Any] | None = None,
        durable: bool = True,
        df_type: Literal['polars'],
    ) -> Any: ...  # noqa: ANN401

    @overload
    def read_dataframe(
        self,
        sql: str,
        *,
        params: Mapping[str, Any] | None = None,
        context: Mapping[str, Any] | None = None,
        durable: bool = True,
        df_type: DataFrameType = 'pandas',
    ) -> Any: ...  # noqa: ANN401

    def read_dataframe(
        self,
        sql: str,
        *,
        params: Mapping[str, Any] | None = None,
        context: Mapping[str, Any] | None = None,
        durable: bool = True,
        df_type: DataFrameType = 'pandas',
    ) -> Any:
        validated = validate_df_type(df_type)
        _ensure_read_dataframe_deps(validated)
        if _is_durable_active(context, durable=durable):
            handle, job = self.submit_read_query(
                sql,
                operation='dataframe',
                options=BigQuerySubmitOptions(
                    params=params, context=context, durable=durable
                ),
                df_type=validated,
            )
            return self._run_durable_read(
                handle,
                job,
                context=context,
                durable=durable,
                finalize_fn=lambda: self.finalize_read_dataframe(
                    handle, job=job, df_type=validated
                ),
            )
        cl, loc = self._read_ctx()
        job = cl.query(sql, job_config=self._qcfg(_qp(params)), location=loc)
        row_iter = job.result(timeout=_TMO)
        if validated == 'polars':
            return _row_iter_to_polars(
                row_iter, feature='BigQueryBackend.read_dataframe'
            )
        return _bk.normalize_dataframe_dtypes(row_iter.to_dataframe())

    def read_records(
        self,
        sql: str,
        *,
        params: Mapping[str, Any] | None = None,
        as_dict: bool = True,
        context: Mapping[str, Any] | None = None,
        durable: bool = True,
    ) -> list[dict[str, Any]] | list[tuple[Any, ...]]:
        if _is_durable_active(context, durable=durable):
            handle, job = self.submit_read_query(
                sql,
                operation='records',
                options=BigQuerySubmitOptions(
                    params=params, context=context, durable=durable
                ),
            )
            return self._run_durable_read(
                handle,
                job,
                context=context,
                durable=durable,
                finalize_fn=lambda: self.finalize_read_records(
                    handle, as_dict=as_dict, job=job
                ),
            )
        cl, loc = self._read_ctx()
        job = cl.query(sql, job_config=self._qcfg(_qp(params)), location=loc)
        res = job.result(timeout=_TMO)
        return _format_records(res, job, as_dict=as_dict)

    def read_scalar(
        self,
        sql: str,
        *,
        params: Mapping[str, Any] | None = None,
        context: Mapping[str, Any] | None = None,
        durable: bool = True,
    ) -> object:
        if _is_durable_active(context, durable=durable):
            handle, job = self.submit_read_query(
                sql,
                operation='scalar',
                options=BigQuerySubmitOptions(
                    params=params, context=context, durable=durable
                ),
            )
            return self._run_durable_read(
                handle,
                job,
                context=context,
                durable=durable,
                finalize_fn=lambda: self.finalize_read_scalar(handle, job=job),
            )
        cl, loc = self._read_ctx()
        job = cl.query(sql, job_config=self._qcfg(_qp(params)), location=loc)
        res = job.result(timeout=_TMO)
        return _extract_scalar(res)

    def execute_ddl(
        self,
        sql: str,
        *,
        dry_run: bool = False,
        params: Mapping[str, Any] | None = None,
        location: str | None = None,
        project: str | None = None,
        context: Mapping[str, Any] | None = None,
        durable: bool = True,
    ) -> modes.OperationSummary:
        t0 = time.monotonic()
        if not dry_run and _is_durable_active(context, durable=durable):
            handle, job = self.submit_ddl(
                sql,
                options=BigQuerySubmitOptions(
                    params=params,
                    context=context,
                    durable=durable,
                    location=location,
                    project=project,
                ),
            )
            return self._run_durable_write(
                handle, job, context=context, durable=durable, t0=t0
            )
        cl, loc = self._read_ctx(location=location, project=project)
        job = cl.query(
            sql, job_config=self._qcfg(_qp(params), dry=dry_run), location=loc
        )
        if not dry_run:
            job.result(timeout=_TMO)
        nb, dml = _job_metrics(job)
        rows = dml or 0
        return _sum('ddl', t0, 'sql', rows, rows, dry=dry_run, nb=nb)

    def drop_table(self, target: Table) -> None:
        cl, tid, _ = self._ctx(target)
        cl.delete_table(tid, not_found_ok=True)

    def create_external_table(
        self,
        spec: ExternalTableSpec,
        *,
        table_name: str | None = None,
        dry_run: bool = False,
        location: str | None = None,
        project: str | None = None,
    ) -> modes.OperationSummary:
        """Create a BigQuery external or BigLake table via DDL."""
        from airsql.planner.external_tables import (  # noqa: PLC0415
            build_create_external_table_sql,
        )

        sql = build_create_external_table_sql(spec, table_name=table_name)
        return self.execute_ddl(
            sql,
            dry_run=dry_run,
            location=location or spec.location,
            project=project,
        )

    def drop_external_table(
        self,
        table_name: str | Table,
        *,
        location: str | None = None,
        project: str | None = None,
    ) -> None:
        """Drop an external table idempotently using ``DROP TABLE IF EXISTS``."""
        from airsql.table import Table as _Table  # noqa: PLC0415

        if isinstance(table_name, _Table):
            self.drop_table(table_name)
            return
        from airsql.planner.external_tables import (  # noqa: PLC0415
            build_drop_temp_external_table_sql,
        )

        sql = build_drop_temp_external_table_sql(table_name)
        self.execute_ddl(sql, location=location, project=project)

    @contextmanager
    def temporary_external_table(
        self,
        spec: ExternalTableSpec,
        *,
        binding_name: str = 'ext',
        attempt_key: str | None = None,
        location: str | None = None,
        project: str | None = None,
    ) -> Generator[ExternalTablePlan]:
        """Context manager that creates and reliably drops a temp external table."""
        from airsql.planner.capabilities import redact_secrets  # noqa: PLC0415
        from airsql.planner.external_tables import (  # noqa: PLC0415
            build_attempt_temp_external_table_name,
            build_create_external_table_sql,
            build_drop_temp_external_table_sql,
            plan_bigquery_external_source,
        )

        plan = plan_bigquery_external_source(
            binding_name=binding_name,
            spec=spec,
            attempt_key=attempt_key,
        ).require_allowed()
        name = plan.temp_table_name or build_attempt_temp_external_table_name(
            binding_name,
            attempt_key=attempt_key,
        )
        create_sql = (
            plan.create_sql
            if plan.is_temporary and plan.create_sql is not None
            else build_create_external_table_sql(spec, table_name=name, temporary=True)
        )
        drop_sql = (
            plan.drop_sql
            if plan.is_temporary and plan.drop_sql is not None
            else build_drop_temp_external_table_sql(name)
        )
        yielded_plan = (
            plan
            if plan.temp_table_name is not None
            else replace(
                plan,
                is_temporary=True,
                temp_table_name=name,
                create_sql=create_sql,
                drop_sql=drop_sql,
            )
        )
        eff_location = location or spec.location
        try:
            self.execute_ddl(create_sql, location=eff_location, project=project)
            yield yielded_plan
        finally:
            try:
                self.drop_external_table(name, location=eff_location, project=project)
            except Exception as exc:  # noqa: BLE001
                _logger.warning(
                    'Failed to drop temporary external table %s: %s',
                    redact_secrets(name),
                    redact_secrets(str(exc)),
                )

    def execute_with_temp_external_tables(  # noqa: PLR0913
        self,
        sql: str,
        temp_tables: Mapping[str, ExternalTableSpec] | Sequence[ExternalTableSpec],
        *,
        target: Table | None = None,
        target_spec: ExternalTableSpec | None = None,
        mode: modes.WriteMode | None = None,
        dry_run: bool = False,
        params: Mapping[str, Any] | None = None,
        location: str | None = None,
        project: str | None = None,
    ) -> modes.OperationSummary:
        """Run a BigQuery query against temporary external tables with zero load jobs."""
        from collections.abc import Mapping as _Mapping  # noqa: PLC0415

        from airsql.planner.external_tables import (  # noqa: PLC0415
            TempExternalTableRegistry,
            build_attempt_temp_external_table_name,
            build_create_external_table_sql,
            build_drop_temp_external_table_sql,
            plan_bigquery_external_source,
            validate_bigquery_external_target,
        )

        if target_spec is not None:
            validate_bigquery_external_target(target_spec, mode).require_allowed()

        items = (
            list(temp_tables.items())
            if isinstance(temp_tables, _Mapping)
            else [(spec.name, spec) for spec in temp_tables]
        )
        planned = [
            (
                binding_name,
                spec,
                plan_bigquery_external_source(
                    binding_name=binding_name,
                    spec=spec,
                ).require_allowed(),
            )
            for binding_name, spec in items
        ]

        registry = TempExternalTableRegistry()
        try:
            if not dry_run:
                for binding_name, spec, plan in planned:
                    name = (
                        plan.temp_table_name
                        or build_attempt_temp_external_table_name(binding_name)
                    )
                    create_sql = (
                        plan.create_sql
                        if plan.is_temporary and plan.create_sql is not None
                        else build_create_external_table_sql(
                            spec, table_name=name, temporary=True
                        )
                    )
                    drop_sql = (
                        plan.drop_sql
                        if plan.is_temporary and plan.drop_sql is not None
                        else build_drop_temp_external_table_sql(name)
                    )
                    eff_location = location or spec.location
                    registry.register(
                        self,
                        name,
                        drop_sql=drop_sql,
                        location=eff_location,
                        project=project,
                    )
                    self.execute_ddl(create_sql, location=eff_location, project=project)
            if target is not None:
                return self.execute_sql_to_table(
                    sql,
                    target,
                    mode or modes.Append(),
                    dry_run=dry_run,
                    params=params,
                )
            return self.execute_ddl(
                sql,
                dry_run=dry_run,
                params=params,
                location=location,
                project=project,
            )
        finally:
            if not dry_run:
                registry.cleanup_all(_logger)

    def inspect_external_table_metadata(self, target: Table) -> dict[str, Any]:
        """Inspect BigQuery table metadata and classify its :class:`RelationKind`."""
        from airsql.planner.capabilities import (  # noqa: PLC0415
            RelationKind,
            get_relation_capabilities,
        )

        cl, tid, _ = self._ctx(target)
        _, not_found = _bq_exceptions()
        try:
            tbl = cl.get_table(tid)
        except not_found:
            return {'exists': False, 'relation_kind': RelationKind.UNKNOWN.value}

        table_type = getattr(tbl, 'table_type', None)
        ext_cfg = getattr(tbl, 'external_data_configuration', None)
        biglake_cfg = getattr(tbl, 'biglake_configuration', None)
        table_format = getattr(tbl, 'table_format', None)

        conn_id: str | None = None
        src_fmt: str | None = None
        src_uris: list[str] = []
        hive_mode: str | None = None
        req_pf: bool | None = None

        if ext_cfg is not None:
            conn_id = getattr(ext_cfg, 'connection_id', None)
            src_fmt = str(getattr(ext_cfg, 'source_format', '') or '').upper() or None
            src_uris = list(getattr(ext_cfg, 'source_uris', None) or ())
            hive_opts = getattr(ext_cfg, 'hive_partitioning', None)
            if hive_opts is not None:
                hive_mode = getattr(hive_opts, 'mode', None)
                req_pf = getattr(hive_opts, 'require_partition_filter', None)
            if src_fmt == 'ICEBERG' and conn_id:
                rel_kind = RelationKind.BIGLAKE_ICEBERG_EXTERNAL
            elif conn_id:
                rel_kind = RelationKind.BIGLAKE_EXTERNAL_TABLE
            else:
                rel_kind = RelationKind.EXTERNAL_TABLE
        elif (
            biglake_cfg is not None
            or str(table_type or '').upper() == 'BIGLAKE'
            or str(table_format or '').upper() == 'ICEBERG'
        ):
            rel_kind = RelationKind.BIGLAKE_MANAGED_ICEBERG
            conn_id = (
                getattr(biglake_cfg, 'connection_id', None)
                if biglake_cfg is not None
                else getattr(tbl, 'connection_id', None)
            )
            src_fmt = str(table_format or '').upper() or 'ICEBERG'
        else:
            rel_kind = RelationKind.MANAGED_TABLE

        return {
            'exists': True,
            'relation_kind': rel_kind.value,
            'table_type': table_type,
            'source_format': src_fmt,
            'source_uris': src_uris,
            'connection_id': conn_id,
            'hive_partitioning_mode': hive_mode,
            'require_partition_filter': req_pf,
            'is_read_only': get_relation_capabilities(rel_kind).read_only,
        }

    def table_exists(self, table: Table) -> bool:
        cl, tid, _ = self._ctx(table)
        return self._exists(cl, tid)

    def get_table_schema(self, target: Table) -> dict[str, str]:
        cl, tid, _ = self._ctx(target)
        _, schema = self._inspect_table(cl, tid)
        return schema

    @staticmethod
    def _inspect_table(cl: bq.Client, tid: str) -> tuple[bool, dict[str, str]]:
        _, not_found = _bq_exceptions()
        try:
            tbl = cl.get_table(tid)
        except not_found:
            return False, {}
        return True, {f.name: f.field_type for f in tbl.schema}

    def get_table_schema_spec(self, target: Table) -> SchemaSpec:
        cl, tid, _ = self._ctx(target)
        _, spec = self._inspect_table_spec(cl, target, tid)
        return spec

    def capture_target_snapshot(self, target: Table) -> dict[str, Any]:
        """Capture existence, etag, timestamps, and row count for a target table."""
        cl, tid, _ = self._ctx(target)
        _, not_found = _bq_exceptions()
        try:
            tbl = cl.get_table(tid)
        except not_found:
            return {
                'exists': False,
                'table_id': tid,
                'etag': None,
                'modified': None,
                'created': None,
                'num_rows': None,
            }
        etag = getattr(tbl, 'etag', None)
        raw_rows = getattr(tbl, 'num_rows', None)
        num_rows = (
            int(raw_rows)
            if raw_rows is not None and not isinstance(raw_rows, bool)
            else None
        )
        return {
            'exists': True,
            'table_id': tid,
            'etag': str(etag) if etag is not None else None,
            'modified': _table_ts_iso(tbl, 'modified'),
            'created': _table_ts_iso(tbl, 'created'),
            'num_rows': num_rows,
        }

    def materialize_staged_candidate(
        self,
        sql: str,
        candidate: Table,
        *,
        target: Table,
        mode: modes.Replace,
        params: Mapping[str, Any] | None = None,
        schema_contract: SchemaContract | None = None,
    ) -> tuple[int, int | None, tuple[str, ...]]:
        """Materialize a query into an isolated BigQuery candidate table."""
        contract = (
            schema_contract if schema_contract is not None else target.schema_contract
        )
        qp = _qp(params)
        cl, tgt_tid, tgt_loc = self._ctx(target)
        cand_tid = candidate.bigquery_table_id(default_project=cl.project)
        loc = candidate.location or tgt_loc
        eff_sql = sql
        warnings: tuple[str, ...] = ()
        if contract is not None:
            plan = self._sql_contract_plan(
                (cl, tgt_tid, tgt_loc),
                sql,
                target,
                mode,
                contract,
                qp,
                allow_target_ddl=False,
            )
            if plan is not None:
                if plan.add_columns:
                    raise SchemaContractError(plan.diff, str(target))
                eff_sql = plan.query_sql
                warnings = plan.diff.warnings
        bytes_processed, dml_rows = self._query_to_table(
            (cl, cand_tid, loc),
            eff_sql,
            candidate,
            'WRITE_TRUNCATE',
            qp,
            claimed_tbl=None,
        )
        if dml_rows is not None:
            staged_rows = int(dml_rows)
        else:
            _, not_found = _bq_exceptions()
            try:
                cand_tbl = cl.get_table(cand_tid)
            except not_found:
                staged_rows = 0
            else:
                raw_rows = getattr(cand_tbl, 'num_rows', None)
                staged_rows = (
                    int(raw_rows)
                    if raw_rows is not None and not isinstance(raw_rows, bool)
                    else 0
                )
        return staged_rows, bytes_processed, warnings

    def run_staged_check(
        self,
        sql: str,
        *,
        params: Mapping[str, Any] | None = None,
        timeout_seconds: float | None = None,
        job_timeout_ms: int | None = None,
        maximum_bytes_billed: int | None = None,
        location: str | None = None,
        priority: Literal['INTERACTIVE', 'BATCH'] | str | None = None,
    ) -> list[tuple[Any, ...]]:
        """Execute a read-only staged validation check query in BigQuery."""
        mod = _bq()
        cl, loc = self._read_ctx(location=location)
        eff_job_timeout_ms, result_timeout = _resolve_bq_check_timeouts(
            timeout_seconds, job_timeout_ms, self.job_timeout_ms
        )
        kw: dict[str, Any] = {
            'use_legacy_sql': False,
            'dry_run': False,
            'use_query_cache': True,
            'query_parameters': _qp(params),
        }
        eff_max_bytes = (
            maximum_bytes_billed
            if maximum_bytes_billed is not None
            else self.maximum_bytes_billed
        )
        eff_priority = priority if priority is not None else self.priority
        if eff_max_bytes is not None:
            kw['maximum_bytes_billed'] = eff_max_bytes
        if eff_priority is not None:
            kw['priority'] = eff_priority
        if eff_job_timeout_ms is not None:
            kw['job_timeout_ms'] = eff_job_timeout_ms
        cfg = mod.QueryJobConfig(**kw)
        job = cl.query(sql, job_config=cfg, location=loc)
        try:
            res = job.result(timeout=result_timeout)
        except Exception as exc:
            if _is_bq_timeout_error(exc):
                cancel = getattr(job, 'cancel', None)
                if callable(cancel):
                    with suppress(Exception):
                        cancel()
                if isinstance(exc, TimeoutError):
                    raise
                raise TimeoutError(str(exc)) from exc
            raise
        return cast('list[tuple[Any, ...]]', _format_records(res, job, as_dict=False))

    def promote_staged_candidate(
        self,
        candidate: Table,
        target: Table,
        *,
        mode: modes.Replace,
        expected_snapshot: Mapping[str, Any],
        staged_rows: int,
    ) -> tuple[int, int | None]:
        """Atomically promote a validated BigQuery candidate into target."""
        if staged_rows == 0 and not mode.allow_empty_snapshot:
            raise ValueError(
                'Empty snapshot rejected because allow_empty_snapshot=False'
            )
        current = self.capture_target_snapshot(target)
        expected_exists = bool(expected_snapshot.get('exists'))
        current_exists = bool(current.get('exists'))
        if expected_exists != current_exists:
            raise modes.ConcurrentSnapshotReplaceError(
                f'Target {target} existence changed concurrently during staged validation '
                f'(expected exists={expected_exists}, got exists={current_exists})'
            )
        if expected_exists:
            for key in ('etag', 'modified', 'created'):
                exp_val = expected_snapshot.get(key)
                if exp_val is not None and exp_val != current.get(key):
                    raise modes.ConcurrentSnapshotReplaceError(
                        f'Target {target} {key} changed concurrently during staged validation'
                    )
        mod = _bq()
        cl, tgt_tid, tgt_loc = self._ctx(target)
        cand_tid = candidate.bigquery_table_id(default_project=cl.project)
        loc = candidate.location or tgt_loc
        cfg = mod.CopyJobConfig(write_disposition='WRITE_TRUNCATE')
        job = self._with_ds(
            cl,
            tgt_tid,
            tgt_loc,
            lambda: cl.copy_table(cand_tid, tgt_tid, job_config=cfg, location=loc),
        )
        bytes_processed, _ = _job_metrics(job)
        return staged_rows, bytes_processed

    @staticmethod
    def _inspect_table_spec(
        cl: bq.Client, target: Table, tid: str
    ) -> tuple[bool, SchemaSpec]:
        _, not_found = _bq_exceptions()
        try:
            tbl = cl.get_table(tid)
        except not_found:
            if target.schema_fields:
                return False, schema_from_bigquery_fields(target.schema_fields)
            return False, SchemaSpec(columns=(), dialect='bigquery')
        fields = list(tbl.schema or [])
        if not fields:
            return True, SchemaSpec(columns=(), dialect='bigquery')
        return True, schema_from_bigquery_fields(fields)

    @staticmethod
    def _filter_scd2_history_columns(
        tgt_spec: SchemaSpec, mode: modes.WriteMode | None
    ) -> SchemaSpec:
        if not isinstance(mode, modes.SCD2) or not tgt_spec.columns:
            return tgt_spec
        history_cols = {mode.valid_from_column, mode.valid_to_column}
        if mode.is_current_column is not None:
            history_cols.add(mode.is_current_column)
        return SchemaSpec(
            columns=tuple(
                col for col in tgt_spec.columns if col.name not in history_cols
            ),
            dialect=tgt_spec.dialect,
        )

    def _sql_contract_plan(
        self,
        ctx: tuple[bq.Client, str, str],
        sql: str,
        target: Table,
        mode: modes.WriteMode,
        contract: SchemaContract,
        qp: Sequence[bq.ScalarQueryParameter | bq.ArrayQueryParameter],
        *,
        allow_target_ddl: bool = True,
    ) -> _SqlContractPlan | None:
        cl, tid, loc = ctx
        existed, tgt_spec = self._inspect_table_spec(cl, target, tid)
        if isinstance(mode, modes.FailIfExists) and existed:
            raise ValueError(f'Table {target} already exists')
        if not tgt_spec.columns:
            return None
        pr = cl.query(sql, job_config=self._qcfg(qp, dry=True), location=loc)
        if not pr.schema:
            return None
        src_spec = schema_from_bigquery_fields(pr.schema, from_query=True)
        filtered_tgt_spec = self._filter_scd2_history_columns(tgt_spec, mode)
        diff = evaluate_schema_contract(
            src_spec, filtered_tgt_spec, contract, allow_target_ddl=allow_target_ddl
        )
        if not diff.is_compatible:
            raise SchemaContractError(diff, str(target))
        cols = _contract_columns(diff)
        pr_names = [f.name for f in pr.schema]
        eff_cols = list(cols)
        extra_control_cols = False
        if isinstance(mode, modes.SCD2):
            pr_name_set = set(pr_names)
            control_candidates: list[str] = []
            if mode.effective_at_column is not None:
                control_candidates.append(mode.effective_at_column)
            if mode.deduplicate_order_by is not None:
                control_candidates.extend(mode.deduplicate_order_by)
            col_set = set(eff_cols)
            for ctrl in control_candidates:
                if ctrl in pr_name_set and ctrl not in col_set:
                    eff_cols.append(ctrl)
                    col_set.add(ctrl)
                    extra_control_cols = True
        body = sql.strip().rstrip(';')
        needs = _needs_bq_projection(diff) or extra_control_cols
        query_sql = (
            _bq_projected_source(body, eff_cols, diff.cast_columns) if needs else sql
        )
        delete_insert_src = (
            f'({_bq_col_list(eff_cols)}) '
            f'{_bq_projected_source(body, eff_cols, diff.cast_columns)}'
        )
        evolved = existed and not (
            isinstance(mode, modes.Replace) and not mode.truncate
        )
        schema_update = bool(
            evolved and diff.columns_to_add and isinstance(mode, modes.Append)
        )
        add_columns = (
            diff.columns_to_add
            if evolved
            and diff.columns_to_add
            and isinstance(mode, (modes.Merge, modes.DeleteInsert, modes.SCD2))
            else ()
        )
        source_columns = tuple(eff_cols) if needs else tuple(pr_names)
        return _SqlContractPlan(
            diff=diff,
            existed=existed,
            query_sql=query_sql,
            merge_source=query_sql,
            delete_insert_src=delete_insert_src,
            schema_update=schema_update,
            add_columns=add_columns,
            source_columns=source_columns,
            type_overrides=dict(contract.type_overrides),
        )

    def _df_contract_plan(
        self,
        ctx: tuple[bq.Client, str, str],
        df: pd.DataFrame,
        target: Table,
        mode: modes.WriteMode,
        timestamp_column: str | None,
        contract: SchemaContract,
    ) -> _DfContractPlan | None:
        cl, tid, _ = ctx
        existed, tgt_spec = self._inspect_table_spec(cl, target, tid)
        if isinstance(mode, modes.FailIfExists) and existed:
            raise ValueError(f'Table {target} already exists')
        if not tgt_spec.columns:
            return None
        schema = {col.name: col.raw_type for col in tgt_spec.columns}
        _bk.validate_matched_columns(
            [str(c) for c in df.columns],
            list(schema),
            is_empty=df.empty,
            target_label=target,
        )
        prep = _bk.apply_automatic_timestamps(
            self, df, target, timestamp_column, schema=schema
        )
        src_spec = schema_from_dataframe(
            prep,
            dialect='bigquery',
            type_overrides=contract.type_overrides or None,
        )
        diff = evaluate_schema_contract(
            src_spec, tgt_spec, contract, allow_target_ddl=True
        )
        if not diff.is_compatible:
            raise SchemaContractError(diff, str(target))
        cols = _contract_columns(diff)
        sliced = prep.loc[:, list(cols)] if cols else prep
        evolved = existed and not (
            isinstance(mode, modes.Replace) and not mode.truncate
        )
        schema_update = bool(
            evolved and diff.columns_to_add and isinstance(mode, modes.Append)
        )
        load_extra_fields = (
            diff.columns_to_add
            if evolved
            and diff.columns_to_add
            and isinstance(mode, (modes.Append, modes.Replace))
            else ()
        )
        add_columns = (
            diff.columns_to_add
            if evolved
            and diff.columns_to_add
            and isinstance(mode, (modes.Merge, modes.DeleteInsert))
            else ()
        )
        return _DfContractPlan(
            diff=diff,
            existed=existed,
            prep=sliced,
            columns=cols,
            schema_update=schema_update,
            load_extra_fields=load_extra_fields,
            add_columns=add_columns,
            type_overrides=dict(contract.type_overrides),
        )

    @staticmethod
    def _stage_source_spec(
        cl: bq.Client,
        stage_table_id: str,
        stage_columns: Sequence[str],
        tgt_spec: SchemaSpec,
    ) -> SchemaSpec:
        _, not_found = _bq_exceptions()
        try:
            stage_tbl = cl.get_table(stage_table_id)
        except not_found:
            fields: list[Any] = []
        else:
            fields = list(stage_tbl.schema or [])
        if fields:
            return schema_from_bigquery_fields(fields)
        columns: list[ColumnSpec] = []
        for ordinal, raw_name in enumerate(stage_columns):
            name = str(raw_name)
            existing = tgt_spec.by_name.get(name)
            if existing is not None:
                columns.append(existing)
            else:
                columns.append(
                    ColumnSpec(
                        name=name,
                        raw_type='UNKNOWN',
                        canonical_type=CanonicalType.UNKNOWN,
                        nullable=True,
                        ordinal=ordinal,
                    )
                )
        return SchemaSpec(columns=tuple(columns), dialect='bigquery')

    def _staged_dml_contract_plan(
        self,
        ctx: tuple[bq.Client, str, str],
        stage_table_id: str,
        stage_columns: Sequence[str],
        target: Table,
        contract: SchemaContract,
        schema_diff: SchemaDiff | None,
    ) -> _StagedDmlPlan | None:
        cl, tid, _ = ctx
        existed, tgt_spec = self._inspect_table_spec(cl, target, tid)
        if not tgt_spec.columns:
            return None
        diff = schema_diff
        if diff is None:
            src_spec = self._stage_source_spec(
                cl, stage_table_id, stage_columns, tgt_spec
            )
            diff = evaluate_schema_contract(
                src_spec, tgt_spec, contract, allow_target_ddl=True
            )
        if not diff.is_compatible:
            raise SchemaContractError(diff, str(target))
        add_columns = diff.columns_to_add if existed and diff.columns_to_add else ()
        return _StagedDmlPlan(
            diff=diff,
            existed=existed,
            columns=_contract_columns(diff),
            add_columns=add_columns,
            type_overrides=dict(contract.type_overrides),
        )

    def execute_sql_to_table(  # noqa: PLR0913
        self,
        sql: str,
        target: Table,
        mode: modes.WriteMode,
        *,
        dry_run: bool = False,
        timestamp_column: str | None = None,
        params: Mapping[str, Any] | None = None,
        on_table_created: Callable[[], None] | None = None,
        context: Mapping[str, Any] | None = None,
        durable: bool = True,
        schema_contract: SchemaContract | None = None,
    ) -> modes.OperationSummary:
        if isinstance(mode, modes.Replace) and mode.reader_safe:
            raise ValueError(
                'reader_safe replace is not supported for BigQuery targets'
            )
        _ = timestamp_column
        if isinstance(mode, modes.ExecuteDDL):
            return self.execute_ddl(
                sql,
                dry_run=dry_run,
                params=params,
                location=target.location,
                project=target.project,
                context=context,
                durable=durable,
            )
        contract = (
            schema_contract if schema_contract is not None else target.schema_contract
        )
        t0, op = time.monotonic(), type(mode).__name__.lower()
        if not dry_run and _is_durable_active(context, durable=durable):
            handle, job = self.submit_sql_to_table(
                sql,
                target,
                mode,
                options=BigQuerySubmitOptions(
                    params=params,
                    context=context,
                    durable=durable,
                    on_table_created=on_table_created,
                    schema_contract=contract,
                ),
            )
            summary = self._run_durable_write(
                handle, job, context=context, durable=durable, t0=t0
            )
            self._notify_if_created_by_iso(
                handle.destination_table_id,
                handle.claimed_table_created,
                on_table_created,
                location=handle.location,
                project=handle.project_id,
            )
            return summary
        qp = _qp(params)
        cl, tid, loc = self._ctx(target)
        if dry_run:
            return self._dry_run_sql_summary(
                (cl, tid, loc), sql, target, op, t0, qp, contract, mode=mode
            )
        plan = self._plan_sql_write((cl, tid, loc), sql, target, mode, contract, qp)
        nb, dml = self._run_sql_write(
            (cl, tid, loc), sql, target, mode, qp, on_table_created, plan
        )
        warnings: tuple[str, ...] = ()
        if dml is None:
            rows = 0
            warnings = (
                'BigQuery job did not report num_dml_affected_rows; '
                'affected row count is unreported (0).',
            )
        else:
            rows = dml
        if plan is not None:
            warnings = (*warnings, *plan.diff.warnings)
        return _sum(op, t0, 'sql', rows, rows, nb=nb, warnings=warnings)

    def _dry_run_sql_summary(
        self,
        ctx: tuple[bq.Client, str, str],
        sql: str,
        target: Table,
        op: str,
        t0: float,
        qp: Sequence[bq.ScalarQueryParameter | bq.ArrayQueryParameter],
        contract: SchemaContract | None,
        mode: modes.WriteMode | None = None,
    ) -> modes.OperationSummary:
        cl, tid, loc = ctx
        job = cl.query(sql, job_config=self._qcfg(qp, dry=True), location=loc)
        if isinstance(mode, modes.SCD2) and job.schema:
            existed, tgt_schema = self._inspect_table(cl, tid)
            resolve_scd2_columns(
                mode,
                [f.name for f in job.schema],
                list(tgt_schema) if existed else None,
            )
        if contract is None:
            return _sum(op, t0, 'sql', dry=True, nb=job.total_bytes_processed)
        _, tgt_spec = self._inspect_table_spec(cl, target, tid)
        if not (tgt_spec.columns and job.schema):
            return _sum(op, t0, 'sql', dry=True, nb=job.total_bytes_processed)
        filtered_tgt_spec = self._filter_scd2_history_columns(tgt_spec, mode)
        src_spec = schema_from_bigquery_fields(job.schema, from_query=True)
        diff = evaluate_schema_contract(
            src_spec, filtered_tgt_spec, contract, allow_target_ddl=True
        )
        return _sum(
            op,
            t0,
            'sql',
            dry=True,
            nb=job.total_bytes_processed,
            errors=diff.errors,
            warnings=diff.warnings,
        )

    def _plan_sql_write(
        self,
        ctx: tuple[bq.Client, str, str],
        sql: str,
        target: Table,
        mode: modes.WriteMode,
        contract: SchemaContract | None,
        qp: Sequence[bq.ScalarQueryParameter | bq.ArrayQueryParameter],
    ) -> _SqlContractPlan | None:
        if contract is None:
            return None
        plan = self._sql_contract_plan(ctx, sql, target, mode, contract, qp)
        if plan is not None and plan.add_columns:
            _add_bq_columns(ctx[0], ctx[1], plan.add_columns, plan.type_overrides)
        return plan

    def _run_sql_write(
        self,
        ctx: tuple[bq.Client, str, str],
        sql: str,
        target: Table,
        mode: modes.WriteMode,
        qp: Sequence[bq.ScalarQueryParameter | bq.ArrayQueryParameter],
        on_table_created: Callable[[], None] | None,
        plan: _SqlContractPlan | None,
    ) -> tuple[int | None, int | None]:
        cl, tid, loc = ctx
        if isinstance(mode, modes.SCD2):
            return self._scd2(
                cl,
                target,
                tid,
                mode,
                loc,
                sql,
                qp,
                on_table_created=on_table_created,
                contract_plan=plan,
            )
        if not isinstance(mode, modes.Merge):
            return self._exec_sql_write(
                ctx,
                sql,
                target,
                mode,
                qp,
                on_table_created,
                contract_plan=plan,
            )
        if plan is not None:
            sc = list(plan.source_columns)
            merge_src = plan.merge_source
        else:
            pr = cl.query(sql, job_config=self._qcfg(qp, dry=True), location=loc)
            sc = [f.name for f in pr.schema] if pr.schema else []
            merge_src = sql
        return self._merge(cl, target, tid, mode, loc, f'({merge_src})', sc, qp)

    def _durable_staged_df_write(
        self,
        df: pd.DataFrame,
        target: Table,
        mode: modes.Merge | modes.DeleteInsert,
        *,
        context: Mapping[str, Any] | None,
        durable: bool,
        t0: float,
        contract: SchemaContract | None = None,
        timestamp_column: str | None = None,
    ) -> modes.OperationSummary:
        cl, tid, loc = self._ctx(target)
        plan = None
        if contract is not None:
            plan = self._df_contract_plan(
                (cl, tid, loc), df, target, mode, timestamp_column, contract
            )
        work_df = plan.prep if plan is not None else df
        identity = extract_task_identity(context)
        if identity is not None:
            stage_fp = compute_operation_fingerprint(
                'stage', tid, _df_fingerprint(work_df)
            )
            stage_tid = f'{tid}_tmp_{stage_fp[:12]}'
        else:
            stage_tid = f'{tid}_tmp_{uuid4().hex[:12]}'
        stage_cols = [str(c) for c in work_df.columns]
        try:
            stage_handle, stage_job = self.submit_load_dataframe(
                work_df,
                target,
                mode,
                stage_table_id=stage_tid,
                options=BigQuerySubmitOptions(
                    context=context,
                    durable=durable,
                    phase_key='stage_load',
                    location=loc,
                    project=target.project,
                ),
            )
            self._run_durable_write(
                stage_handle,
                stage_job,
                context=context,
                durable=durable,
                t0=t0,
                is_load=True,
            )
            dml_handle, dml_job = self.submit_staged_dataframe_dml(
                stage_table_id=stage_tid,
                stage_columns=stage_cols,
                target=target,
                mode=mode,
                rows_input=len(work_df),
                options=BigQuerySubmitOptions(
                    context=context,
                    durable=durable,
                    phase_key='stage_dml',
                    location=loc,
                    project=target.project,
                    schema_contract=contract,
                ),
                schema_diff=plan.diff if plan is not None else None,
            )
            return self._run_durable_write(
                dml_handle, dml_job, context=context, durable=durable, t0=t0
            )
        finally:
            cl.delete_table(stage_tid, not_found_ok=True)

    def _durable_write_dataframe(  # noqa: PLR0913
        self,
        df: pd.DataFrame,
        target: Table,
        mode: modes.WriteMode,
        *,
        timestamp_column: str | None,
        on_table_created: Callable[[], None] | None,
        context: Mapping[str, Any] | None,
        durable: bool,
        t0: float,
        contract: SchemaContract | None = None,
    ) -> modes.OperationSummary:
        if isinstance(mode, modes.Merge):
            return self._durable_staged_df_write(
                df,
                target,
                mode,
                context=context,
                durable=durable,
                t0=t0,
                contract=contract,
                timestamp_column=timestamp_column,
            )
        if isinstance(mode, modes.DeleteInsert):
            store = TaskStateCheckpointStore(context, durable=durable)
            has_main = store.load('main') is not None
            has_stage = (
                store.load('stage_load') is not None
                or store.load('stage_dml') is not None
            )
            if has_stage or (not has_main and self.table_exists(target)):
                return self._durable_staged_df_write(
                    df,
                    target,
                    mode,
                    context=context,
                    durable=durable,
                    t0=t0,
                    contract=contract,
                    timestamp_column=timestamp_column,
                )
        handle, job = self.submit_load_dataframe(
            df,
            target,
            mode,
            timestamp_column=timestamp_column,
            options=BigQuerySubmitOptions(
                context=context,
                durable=durable,
                on_table_created=on_table_created,
                schema_contract=contract,
            ),
        )
        summary = self._run_durable_write(
            handle, job, context=context, durable=durable, t0=t0, is_load=True
        )
        self._notify_if_created_by_iso(
            handle.destination_table_id,
            handle.claimed_table_created,
            on_table_created,
            location=handle.location,
            project=handle.project_id,
        )
        return summary

    def write_dataframe(  # noqa: PLR0913
        self,
        df: pd.DataFrame,
        target: Table,
        mode: modes.WriteMode,
        *,
        dry_run: bool = False,
        timestamp_column: str | None = None,
        on_table_created: Callable[[], None] | None = None,
        context: Mapping[str, Any] | None = None,
        durable: bool = True,
        schema_contract: SchemaContract | None = None,
    ) -> modes.OperationSummary:
        if isinstance(mode, modes.Replace) and mode.reader_safe:
            raise ValueError(
                'reader_safe replace is not supported for BigQuery targets'
            )
        if isinstance(mode, modes.ExecuteDDL):
            raise TypeError('ExecuteDDL mode is not supported for write_dataframe')
        if isinstance(mode, modes.SCD2):
            raise TypeError(
                'SCD2 mode is not supported for write_dataframe; '
                'use SQL execution (execute_sql_to_table)'
            )
        contract = (
            schema_contract if schema_contract is not None else target.schema_contract
        )
        t0, op = time.monotonic(), type(mode).__name__.lower()
        if dry_run:
            return self._dry_run_df_summary(
                df, target, op, t0, contract, timestamp_column=timestamp_column
            )
        _ = _bq()
        _ = require_module(
            'pandas', extra='dataframe', feature='BigQueryBackend.write_dataframe'
        )
        orig_cols = [str(c) for c in df.columns]
        if not orig_cols:
            raise ValueError('Source DataFrame has no columns')
        if _is_durable_active(context, durable=durable):
            return self._durable_write_dataframe(
                df,
                target,
                mode,
                timestamp_column=timestamp_column,
                on_table_created=on_table_created,
                context=context,
                durable=durable,
                t0=t0,
                contract=contract,
            )
        ctx = self._ctx(target)
        prep, existed, plan = self._prepare_df_sync(
            ctx, df, target, mode, timestamp_column, orig_cols, contract
        )
        nb, dml, is_dml_query = self._exec_write_df(
            ctx,
            prep,
            target,
            mode,
            existed=existed,
            on_table_created=on_table_created,
            contract_plan=plan,
        )
        warnings: tuple[str, ...] = ()
        if is_dml_query and dml is None:
            ld = 0
            warnings = (
                'BigQuery DML job did not report num_dml_affected_rows; '
                'rows_loaded is unreported (0).',
            )
        else:
            ld = dml if dml is not None else 0
        if plan is not None:
            warnings = (*warnings, *plan.diff.warnings)
        return _sum(op, t0, 'dataframe', len(prep), ld, nb=nb, warnings=warnings)

    def _dry_run_df_summary(
        self,
        df: pd.DataFrame,
        target: Table,
        op: str,
        t0: float,
        contract: SchemaContract | None,
        *,
        timestamp_column: str | None = None,
    ) -> modes.OperationSummary:
        if contract is None:
            return _sum(op, t0, 'dataframe', len(df), dry=True)
        cl, tid, _ = self._ctx(target)
        _, tgt_spec = self._inspect_table_spec(cl, target, tid)
        if not tgt_spec.columns:
            return _sum(op, t0, 'dataframe', len(df), dry=True)
        schema = {col.name: col.raw_type for col in tgt_spec.columns}
        prep = _bk.apply_automatic_timestamps(
            self, df, target, timestamp_column, schema=schema
        )
        src_spec = schema_from_dataframe(
            prep,
            dialect='bigquery',
            type_overrides=contract.type_overrides or None,
        )
        diff = evaluate_schema_contract(
            src_spec, tgt_spec, contract, allow_target_ddl=True
        )
        return _sum(
            op,
            t0,
            'dataframe',
            len(df),
            dry=True,
            errors=diff.errors,
            warnings=diff.warnings,
        )

    def _prepare_df_sync(
        self,
        ctx: tuple[bq.Client, str, str],
        df: pd.DataFrame,
        target: Table,
        mode: modes.WriteMode,
        timestamp_column: str | None,
        orig_cols: list[str],
        contract: SchemaContract | None,
    ) -> tuple[pd.DataFrame, bool, _DfContractPlan | None]:
        if contract is not None:
            plan = self._df_contract_plan(
                ctx, df, target, mode, timestamp_column, contract
            )
            if plan is not None:
                if plan.add_columns:
                    _add_bq_columns(
                        ctx[0], ctx[1], plan.add_columns, plan.type_overrides
                    )
                return plan.prep, plan.existed, plan
        existed, schema = self._inspect_table(ctx[0], ctx[1])
        if isinstance(mode, modes.FailIfExists) and existed:
            raise ValueError(f'Table {target} already exists')
        if not isinstance(mode, modes.FailIfExists) and not (
            isinstance(mode, modes.Replace) and not mode.truncate
        ):
            _bk.validate_matched_columns(
                orig_cols, list(schema), is_empty=df.empty, target_label=target
            )
        prep = _bk.apply_automatic_timestamps(
            self, df, target, timestamp_column, schema=schema
        )
        return prep, existed, None

    def _exec_write_df(
        self,
        ctx: tuple[bq.Client, str, str],
        prep: pd.DataFrame,
        target: Table,
        mode: modes.WriteMode,
        *,
        existed: bool,
        on_table_created: Callable[[], None] | None,
        contract_plan: _DfContractPlan | None = None,
    ) -> tuple[int | None, int | None, bool]:
        cl, tid, loc = ctx
        cols = [str(c) for c in prep.columns]
        if isinstance(mode, modes.Merge):

            def _run_merge(tmp: str) -> tuple[int | None, int | None]:
                if mode.pre_truncate and len(prep) == 0:
                    raise ValueError(
                        'Refusing to pre_truncate target with 0 rows in source DataFrame'
                    )
                if contract_plan is not None:
                    merge_src = _bq_staged_merge_source(
                        _q(tmp), cols, contract_plan.diff.cast_columns
                    )
                else:
                    merge_src = _q(tmp)
                return self._merge(cl, target, tid, mode, loc, merge_src, cols)

            nb, dml = self._with_staged_df(cl, prep, target, tid, loc, _run_merge)
            return nb, dml, True
        claim_schema = (
            _df_schema_fields(prep, target)
            if not existed
            and (isinstance(mode, modes.FailIfExists) or on_table_created is not None)
            and (target.schema_fields or target.partition_by or target.cluster_by)
            else None
        )
        claimed_tbl, exists_now = self._claim_if_needed(
            ctx,
            target,
            mode,
            existed=existed,
            on_table_created=on_table_created,
            schema=claim_schema,
        )
        if claimed_tbl is None and isinstance(mode, modes.DeleteInsert) and exists_now:

            def _run_delete(tmp: str) -> tuple[int | None, int | None]:
                if contract_plan is not None:
                    src = _bq_named_insert_source(
                        _q(tmp), cols, contract_plan.diff.cast_columns
                    )
                else:
                    src = _SELECT_ALL.substitute(src=_q(tmp))
                return self._delete_insert_tx(cl, tid, mode.where, src, loc)

            nb, dml = self._with_staged_df(cl, prep, target, tid, loc, _run_delete)
            return nb, dml, True
        disp = self._disp(mode)
        try:
            job = self._load_df(
                cl,
                prep,
                target,
                tid,
                disp,
                loc,
                schema_update=contract_plan.schema_update
                if contract_plan is not None
                else False,
                extra_fields=contract_plan.load_extra_fields
                if contract_plan is not None
                else (),
                type_overrides=contract_plan.type_overrides
                if contract_plan is not None
                else None,
            )
        except Exception:
            self._cleanup_claimed_shell(cl, tid, claimed_tbl)
            raise
        self._notify_if_created(cl, tid, claimed_tbl, on_table_created)
        nb, _ = _job_metrics(job)
        out_rows = getattr(job, 'output_rows', None)
        dml = (
            out_rows
            if isinstance(out_rows, int) and not isinstance(out_rows, bool)
            else len(prep)
        )
        return nb, dml, False

    def _with_staged_df[R](
        self,
        cl: bq.Client,
        df: pd.DataFrame,
        target: Table,
        tid: str,
        loc: str,
        fn: Callable[[str], R],
    ) -> R:
        tmp = f'{tid}_tmp_{uuid4().hex[:12]}'
        try:
            self._load_df(cl, df, target, tmp, 'WRITE_TRUNCATE', loc)
            return fn(tmp)
        finally:
            cl.delete_table(tmp, not_found_ok=True)

    def _delete_insert_tx(
        self,
        cl: bq.Client,
        tid: str,
        where: str,
        source_sql: str,
        loc: str,
        qp: Sequence[bq.ScalarQueryParameter | bq.ArrayQueryParameter] | None = None,
    ) -> tuple[int | None, int | None]:
        stmt = _DELETE_INSERT_TX.substitute(tid=_q(tid), where=where, src=source_sql)
        job = cl.query(stmt, job_config=self._qcfg(qp), location=loc)
        job.result(timeout=_TMO)
        return _job_metrics(job)

    @staticmethod
    def _disp(mode: modes.WriteMode) -> str:
        if isinstance(mode, (modes.Append, modes.DeleteInsert)):
            return 'WRITE_APPEND'
        if isinstance(mode, modes.FailIfExists):
            return 'WRITE_EMPTY'
        if isinstance(mode, modes.Replace):
            return 'WRITE_TRUNCATE'
        if isinstance(mode, (modes.Merge, modes.ExecuteDDL, modes.SCD2)):
            raise TypeError(f'{type(mode).__name__} does not use write_disposition')
        assert_never(mode)

    @staticmethod
    def _ensure_ds(cl: bq.Client, tid: str, loc: str) -> None:
        mod = _bq()
        parts = tid.split('.')
        ds = mod.Dataset('.'.join(parts[:2]) if len(parts) == 3 else parts[0])  # noqa: PLR2004
        ds.location = loc
        cl.create_dataset(ds, exists_ok=True)

    def _sql_claim_schema(
        self,
        cl: bq.Client,
        sql: str,
        target: Table,
        loc: str,
        qp: Sequence[bq.ScalarQueryParameter | bq.ArrayQueryParameter],
    ) -> list[bq.SchemaField] | None:
        mod = _bq()
        if target.schema_fields:
            return [mod.SchemaField.from_api_repr(f) for f in target.schema_fields]
        if not target.partition_by and not target.cluster_by:
            return None
        dry = cl.query(sql, job_config=self._qcfg(qp, dry=True), location=loc)
        return list(dry.schema) if dry.schema else None

    def _exec_sql_write(
        self,
        ctx: tuple[bq.Client, str, str],
        sql: str,
        target: Table,
        mode: modes.WriteMode,
        qp: Sequence[bq.ScalarQueryParameter | bq.ArrayQueryParameter],
        on_table_created: Callable[[], None] | None,
        *,
        contract_plan: _SqlContractPlan | None = None,
    ) -> tuple[int | None, int | None]:
        cl, tid, loc = ctx
        eff_sql = contract_plan.query_sql if contract_plan is not None else sql
        check_exists = (
            isinstance(mode, (modes.FailIfExists, modes.DeleteInsert))
            or on_table_created is not None
        )
        existed = self._exists(cl, tid) if check_exists else False
        if isinstance(mode, modes.FailIfExists) and existed:
            raise ValueError(f'Table {target} already exists')
        need_schema = not existed and (
            isinstance(mode, modes.FailIfExists) or on_table_created is not None
        )
        claim_schema = (
            self._sql_claim_schema(cl, eff_sql, target, loc, qp)
            if need_schema
            else None
        )
        claimed_tbl, exists_now = self._claim_if_needed(
            ctx,
            target,
            mode,
            existed=existed,
            on_table_created=on_table_created,
            schema=claim_schema,
        )
        if claimed_tbl is None and isinstance(mode, modes.DeleteInsert) and exists_now:
            src = (
                contract_plan.delete_insert_src
                if contract_plan is not None
                else sql.strip().rstrip(';')
            )
            return self._delete_insert_tx(cl, tid, mode.where, src, loc, qp)
        metrics = self._query_to_table(
            ctx,
            eff_sql,
            target,
            self._disp(mode),
            qp,
            claimed_tbl=claimed_tbl,
            schema_update=contract_plan.schema_update
            if contract_plan is not None
            else False,
        )
        self._notify_if_created(cl, tid, claimed_tbl, on_table_created)
        return metrics

    def _claim_table(
        self,
        cl: bq.Client,
        target: Table,
        tid: str,
        loc: str,
        *,
        schema: Sequence[bq.SchemaField] | None = None,
    ) -> bq.Table | None:
        mod = _bq()
        conflict, not_found = _bq_exceptions()
        table_obj = mod.Table(tid, schema=list(schema) if schema else None)
        if target.partition_by:
            pt = (
                target.partition_type.value
                if target.partition_type
                else mod.TimePartitioningType.DAY
            )
            table_obj.time_partitioning = mod.TimePartitioning(
                field=target.partition_by, type_=pt
            )
        if target.cluster_by:
            table_obj.clustering_fields = list(target.cluster_by)
        try:
            return cl.create_table(table_obj, exists_ok=False)
        except not_found:
            self._ensure_ds(cl, tid, loc)
            try:
                return cl.create_table(table_obj, exists_ok=False)
            except conflict:
                return None
        except conflict:
            return None

    def _claim_if_needed(
        self,
        ctx: tuple[bq.Client, str, str],
        target: Table,
        mode: modes.WriteMode,
        *,
        existed: bool,
        on_table_created: Callable[[], None] | None,
        schema: Sequence[bq.SchemaField] | None = None,
    ) -> tuple[bq.Table | None, bool]:
        if isinstance(mode, modes.FailIfExists):
            if existed:
                raise ValueError(f'Table {target} already exists')
            claimed_tbl = self._claim_table(
                ctx[0], target, ctx[1], ctx[2], schema=schema
            )
            if claimed_tbl is None:
                raise ValueError(f'Table {target} already exists')
            return claimed_tbl, False
        if existed or on_table_created is None:
            return None, existed
        claimed_tbl = self._claim_table(ctx[0], target, ctx[1], ctx[2], schema=schema)
        if claimed_tbl is not None:
            return claimed_tbl, False
        return None, True

    @staticmethod
    def _was_replaced_since_claim(
        cl: bq.Client, tid: str, claimed_tbl: bq.Table
    ) -> bool:
        _, not_found = _bq_exceptions()
        try:
            cur_tbl = cl.get_table(tid)
        except not_found:
            return True
        return cur_tbl.created != claimed_tbl.created

    @staticmethod
    def _cleanup_claimed_shell(
        cl: bq.Client, tid: str, claimed_tbl: bq.Table | None
    ) -> None:
        if claimed_tbl is None:
            return
        _, not_found = _bq_exceptions()
        try:
            cur_tbl = cl.get_table(tid)
        except not_found:
            return
        if cur_tbl.created == claimed_tbl.created and (cur_tbl.num_rows or 0) == 0:
            cl.delete_table(tid, not_found_ok=True)

    def _notify_if_created(
        self,
        cl: bq.Client,
        tid: str,
        claimed_tbl: bq.Table | None,
        on_table_created: Callable[[], None] | None,
    ) -> None:
        if (
            claimed_tbl is not None
            and on_table_created is not None
            and not self._was_replaced_since_claim(cl, tid, claimed_tbl)
        ):
            on_table_created()

    def _query_to_table(
        self,
        ctx: tuple[bq.Client, str, str],
        sql: str,
        target: Table,
        disp: str,
        qp: Sequence[bq.ScalarQueryParameter | bq.ArrayQueryParameter],
        *,
        claimed_tbl: bq.Table | None,
        schema_update: bool = False,
    ) -> tuple[int | None, int | None]:
        cl, tid, loc = ctx
        jkw = _load_jkw(target, disp, schema_update=schema_update)
        cfg = self._qcfg(qp, destination=tid, jkw=jkw)
        try:
            job = self._with_ds(
                cl, tid, loc, lambda: cl.query(sql, job_config=cfg, location=loc)
            )
        except Exception:
            self._cleanup_claimed_shell(cl, tid, claimed_tbl)
            raise
        return _job_metrics(job)

    def _with_ds[JobT: (bq.QueryJob, bq.LoadJob, bq.CopyJob)](
        self, cl: bq.Client, tid: str, loc: str, fn: Callable[[], JobT]
    ) -> JobT:
        _, not_found = _bq_exceptions()
        try:
            job = fn()
            job.result(timeout=_TMO)
        except not_found:
            self._ensure_ds(cl, tid, loc)
            job = fn()
            job.result(timeout=_TMO)
        return job

    def _with_ds_submit[JobT: (bq.QueryJob, bq.LoadJob)](
        self, cl: bq.Client, tid: str, loc: str, fn: Callable[[], JobT]
    ) -> JobT:
        _, not_found = _bq_exceptions()
        try:
            return fn()
        except not_found:
            self._ensure_ds(cl, tid, loc)
            return fn()

    def _load_df(  # noqa: PLR0913
        self,
        cl: bq.Client,
        df: pd.DataFrame,
        target: Table,
        tid: str,
        disp: str,
        loc: str,
        *,
        schema_update: bool = False,
        extra_fields: Sequence[ColumnSpec] = (),
        type_overrides: Mapping[str, str] | None = None,
    ) -> bq.LoadJob:
        mod = _bq()
        schema = _load_schema(target, extra_fields, type_overrides)
        cfg = mod.LoadJobConfig(
            schema=schema,
            **_load_jkw(target, disp, schema_update=schema_update),
        )
        ld = cl.load_table_from_dataframe
        return self._with_ds(
            cl, tid, loc, lambda: ld(df, tid, job_config=cfg, location=loc)
        )

    def _load_df_submit(  # noqa: PLR0913
        self,
        cl: bq.Client,
        df: pd.DataFrame,
        target: Table,
        tid: str,
        disp: str,
        loc: str,
        *,
        job_id: str | None = None,
        schema_update: bool = False,
        extra_fields: Sequence[ColumnSpec] = (),
        type_overrides: Mapping[str, str] | None = None,
    ) -> bq.LoadJob:
        mod = _bq()
        schema = _load_schema(target, extra_fields, type_overrides)
        cfg = mod.LoadJobConfig(
            schema=schema,
            **_load_jkw(target, disp, schema_update=schema_update),
        )
        ld = cl.load_table_from_dataframe
        return self._with_ds_submit(
            cl,
            tid,
            loc,
            lambda: ld(
                df,
                tid,
                job_config=cfg,
                location=loc,
                **_optional_job_id_kw(job_id),
            ),
        )

    def _build_merge_statement(
        self,
        cl: bq.Client,
        target: Table,
        tid: str,
        mode: modes.Merge,
        src: str,
        scols: list[str],
        qp: Sequence[bq.ScalarQueryParameter | bq.ArrayQueryParameter] | None = None,
    ) -> str:
        if not mode.conflict_columns:
            raise ValueError('conflict_columns must not be empty')
        schema = self.get_table_schema(target)
        t_cols = list(schema)
        ins = (
            [c for c in scols if c in schema] if schema and scols else (scols or t_cols)
        )
        if not ins:
            raise ValueError('No insertable columns resolved for MERGE')
        src_u = ins if qp is not None else scols
        upd = _bk.resolve_update_columns(
            src_u, t_cols, mode.conflict_columns, mode.update_columns
        )
        stmt = _merge_sql(tid, src, ins, mode.conflict_columns, upd, mode.update_where)
        if mode.pre_truncate and self._exists(cl, tid):
            stmt = _PRE_TRUNCATE_MERGE_TX.substitute(tid=_q(tid), merge=stmt)
        return stmt

    def _build_scd2_statement(
        self,
        cl: bq.Client,
        target: Table,
        tid: str,
        mode: modes.SCD2,
        loc: str,
        sql: str,
        qp: Sequence[bq.ScalarQueryParameter | bq.ArrayQueryParameter],
        *,
        contract_plan: _SqlContractPlan | None = None,
    ) -> tuple[str, bool]:
        if contract_plan is not None:
            sc = list(contract_plan.source_columns)
            eff_sql = contract_plan.query_sql
        else:
            pr = cl.query(sql, job_config=self._qcfg(qp, dry=True), location=loc)
            sc = [f.name for f in pr.schema] if pr.schema else []
            eff_sql = sql
        existed, tgt_schema = self._inspect_table(cl, tid)
        t_cols = list(tgt_schema) if existed else None
        plan = resolve_scd2_columns(mode, sc, t_cols)
        stmt = build_bigquery_scd2_script(
            plan,
            tid,
            eff_sql,
            partition_by=target.partition_by,
            partition_type=target.partition_type.value
            if target.partition_type
            else None,
            cluster_by=target.cluster_by,
        )
        return stmt, not existed

    def _scd2(  # noqa: PLR0913
        self,
        cl: bq.Client,
        target: Table,
        tid: str,
        mode: modes.SCD2,
        loc: str,
        sql: str,
        qp: Sequence[bq.ScalarQueryParameter | bq.ArrayQueryParameter],
        *,
        on_table_created: Callable[[], None] | None = None,
        contract_plan: _SqlContractPlan | None = None,
    ) -> tuple[int | None, int | None]:
        stmt, created_new = self._build_scd2_statement(
            cl, target, tid, mode, loc, sql, qp, contract_plan=contract_plan
        )
        try:
            if created_new:
                job = self._with_ds(
                    cl,
                    tid,
                    loc,
                    lambda: cl.query(stmt, job_config=self._qcfg(qp), location=loc),
                )
            else:
                job = cl.query(stmt, job_config=self._qcfg(qp), location=loc)
                job.result(timeout=_TMO)
        except Exception as exc:
            if (translated := translate_bigquery_scd2_error(exc)) is not None:
                raise translated from exc
            raise
        if created_new and on_table_created is not None:
            on_table_created()
        return _job_metrics(job)

    def _merge(
        self,
        cl: bq.Client,
        target: Table,
        tid: str,
        mode: modes.Merge,
        loc: str,
        src: str,
        scols: list[str],
        qp: Sequence[bq.ScalarQueryParameter | bq.ArrayQueryParameter] | None = None,
    ) -> tuple[int | None, int | None]:
        stmt = self._build_merge_statement(cl, target, tid, mode, src, scols, qp)
        job = cl.query(stmt, job_config=self._qcfg(qp), location=loc)
        job.result(timeout=_TMO)
        return _job_metrics(job)

    def _exists(self, cl: bq.Client, tid: str) -> bool:
        _, not_found = _bq_exceptions()
        try:
            cl.get_table(tid)
        except not_found:
            return False
        return True


__all__ = ['BigQueryBackend', 'BigQueryJobHandle', 'BigQuerySubmitOptions']
