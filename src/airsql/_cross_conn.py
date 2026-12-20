"""Bounded cross-connection Arrow streaming writer for PostgreSQL and BigQuery."""

from __future__ import annotations

import contextlib
import inspect
import io
import time
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING, Any, cast
from uuid import uuid4

from airsql import modes
from airsql._file_io import (
    _DEFAULT_BQ_TIMEOUT_S,
    _PG_JSON_OIDS,
    _align_arrow_batch,
    _arrow_to_pg_type,
    _batch_to_pg_csv_table,
    _bq,
    _call_bq_job_result,
    _extract_bq_schema,
    _extract_pg_columns,
    _extract_row_tuple,
    _pa,
    _pacsv,
    _pg_col_arrow_type,
    _pg_readonly_conn,
    _pg_types_compatible,
    _pq,
    _probe_pg_schema,
    _rows_to_record_batch,
    _supports_named_cursor,
)
from airsql.backends import (
    validate_matched_columns,
    validate_merge_columns,
)
from airsql.schema import (
    SchemaContract,
    SchemaContractError,
    SchemaDiff,
    SchemaSpec,
    column_spec_to_postgres_ddl,
    evaluate_schema_contract,
    schema_from_arrow,
    schema_from_bigquery_fields,
)

if TYPE_CHECKING:
    from collections.abc import Callable, Generator, Iterator, Mapping, Sequence
    from types import ModuleType

    import pyarrow as pa
    from psycopg.sql import Composable, Composed, Identifier

    from airsql.backends import Backend
    from airsql.table import Table

__all__ = [
    'DEFAULT_CROSS_CONN_BATCH_SIZE',
    'CrossConnWriteOptions',
    'execute_cross_connection_write',
    'iter_bigquery_arrow_batches',
    'iter_postgres_arrow_batches',
]

DEFAULT_CROSS_CONN_BATCH_SIZE = 50_000

_SNAPSHOT_LOCK_NS = 0x4153514C
_SNAPSHOT_RELKINDS = frozenset({'r', 'p'})
_RESERVED_SEQ_COL = '_airsql_seq'
_AUTO_TS_COLS = ('updated_at', 'atualizado_em')
_BQ_TS_TYPES = frozenset({'TIMESTAMP', 'DATETIME'})
_PG_TS_TYPES = frozenset({
    'timestamp',
    'timestamp without time zone',
    'timestamptz',
    'timestamp with time zone',
})


def _validate_batch_size(batch_size: int) -> None:
    if (
        isinstance(batch_size, bool)
        or not isinstance(batch_size, int)
        or batch_size < 1
    ):
        raise ValueError(
            f'batch_size must be a positive integer >= 1, got {batch_size!r}'
        )


@dataclass(frozen=True, slots=True, kw_only=True)
class CrossConnWriteOptions:
    """Configuration for bounded cross-connection streaming writes."""

    batch_size: int = DEFAULT_CROSS_CONN_BATCH_SIZE
    timestamp_column: str | None = None
    schema_contract: SchemaContract | None = None
    dry_run: bool = False

    def __post_init__(self) -> None:
        _validate_batch_size(self.batch_size)
        if self.timestamp_column is not None and (
            not isinstance(self.timestamp_column, str)
            or not self.timestamp_column.strip()
        ):
            raise ValueError('timestamp_column must not be blank')


@dataclass(frozen=True, slots=True, kw_only=True)
class _WriteRequest:
    src_backend: Any
    dst_backend: Any
    sql: str
    target: Table
    mode: modes.WriteMode
    options: CrossConnWriteOptions
    params: Mapping[str, Any] | None
    on_table_created: Callable[[], None] | None
    log: object
    t0: float
    contract: SchemaContract | None
    load_ts: datetime | None


@dataclass(frozen=True, slots=True, kw_only=True)
class _PgPlan:
    tid: Identifier
    stage_ident: Identifier
    exists: bool
    is_reader_safe: bool
    is_full_replace: bool
    target_cols: tuple[tuple[str, str], ...]
    arrow_types: Mapping[str, pa.DataType]
    copy_cols: list[str]
    load_cols: list[str]
    merge_upd: list[str]
    diff: SchemaDiff | None
    ts_col: str | None
    warnings: tuple[str, ...]


@dataclass(frozen=True, slots=True, kw_only=True)
class _BqPlan:
    cl: Any
    tid: str
    stage_tid: str
    loc: str
    timeout: float
    existed: bool
    existing_schema: Mapping[str, str]
    target_cols_upper: Mapping[str, str]
    source_schema: pa.Schema
    ins_cols: list[str]
    diff: SchemaDiff | None
    ts_col: str | None
    warnings: tuple[str, ...]


def _in_airflow_context() -> bool:
    try:
        from airflow.sdk import get_current_context  # noqa: PLC0415

        get_current_context()
    except (RuntimeError, ImportError):
        return False
    return True


def _resolve_load_ts(explicit_ts_col: str | None) -> datetime | None:
    if explicit_ts_col is not None or _in_airflow_context():
        return datetime.now(UTC)
    return None


def _resolve_ts_column(
    target_cols: Sequence[str],
    explicit_ts_col: str | None,
    *,
    has_load_ts: bool,
) -> str | None:
    if not has_load_ts:
        return None
    target_lower = {col.lower(): col for col in target_cols}
    candidates = (explicit_ts_col, *_AUTO_TS_COLS) if explicit_ts_col else _AUTO_TS_COLS
    for cand in candidates:
        if (match := target_lower.get(cand.lower())) is not None:
            return match
    if explicit_ts_col and not target_cols:
        return explicit_ts_col
    return None


def _op_name(mode: modes.WriteMode) -> str:
    return f'cross_conn_write_{type(mode).__name__.lower()}'


def _is_full_replace(mode: modes.WriteMode) -> bool:
    return (
        isinstance(mode, modes.Replace) and not mode.truncate and not mode.reader_safe
    )


def _is_reader_safe(mode: modes.WriteMode) -> bool:
    return isinstance(mode, modes.Replace) and mode.reader_safe


def _check_supported_mode(mode: modes.WriteMode) -> None:
    if isinstance(mode, modes.ExecuteDDL):
        raise TypeError('ExecuteDDL is not supported for cross-connection writes')


def _safe_rowcount(cur: Any, fallback: int) -> int:  # noqa: ANN401
    rc = getattr(cur, 'rowcount', None)
    if isinstance(rc, int) and not isinstance(rc, bool) and rc >= 0:
        return rc
    return fallback


# ---------------------------------------------------------------------------
# Bounded source readers
# ---------------------------------------------------------------------------


def _configure_cursor_sizes(cur: Any, batch_size: int) -> None:  # noqa: ANN401
    for attr in ('itersize', 'arraysize'):
        if hasattr(cur, attr):
            with contextlib.suppress(AttributeError, TypeError):
                setattr(cur, attr, batch_size)


def _iter_cursor_chunks(cur: Any, batch_size: int) -> Generator[Sequence[Any]]:  # noqa: ANN401
    fetchmany = getattr(cur, 'fetchmany', None)
    if callable(fetchmany):
        while rows := fetchmany(batch_size):
            yield rows
        return
    all_rows = list(cur.fetchall())
    for offset in range(0, len(all_rows), batch_size):
        yield all_rows[offset : offset + batch_size]


def iter_postgres_arrow_batches(
    backend: Any,  # noqa: ANN401
    sql: str,
    *,
    batch_size: int,
    params: Mapping[str, Any] | None = None,
) -> Generator[tuple[pa.Schema, pa.RecordBatch | None]]:
    """Stream PostgreSQL query results as bounded PyArrow RecordBatches."""
    from airsql.backends.postgres import (  # noqa: PLC0415
        _lit,
        _validate_single_statement,
    )

    _validate_batch_size(batch_size)
    pa = _pa('cross_connection_write')
    normalized = _validate_single_statement(sql)
    if not normalized:
        raise ValueError('SQL query must not be empty')
    qp = dict(params) if params else None
    with _pg_readonly_conn(backend) as (conn, is_dedicated):
        if is_dedicated:
            with conn.cursor() as setup_cur:
                backend._apply_timeouts(setup_cur)
                setup_cur.execute('SET LOCAL TRANSACTION READ ONLY')
        cur_cm = (
            conn.cursor(name=f'_airsql_xconn_{uuid4().hex[:12]}')
            if _supports_named_cursor(conn)
            else conn.cursor()
        )
        with cur_cm as cur:
            _configure_cursor_sizes(cur, batch_size)
            cur.execute(_lit(normalized), qp)
            yield from _drain_pg_cursor(pa, conn, cur, normalized, qp, batch_size)


def _drain_pg_cursor(
    pa: ModuleType,
    conn: object,
    cur: Any,  # noqa: ANN401
    normalized: str,
    qp: dict[str, Any] | None,
    batch_size: int,
) -> Generator[tuple[pa.Schema, pa.RecordBatch | None]]:
    chunks = _iter_cursor_chunks(cur, batch_size)
    first_rows = list(next(chunks, ()))
    desc = cur.description or _probe_pg_schema(conn, normalized, qp)
    col_metas = _extract_pg_columns(desc)
    json_cols = frozenset(
        meta.name for meta in col_metas if meta.type_code in _PG_JSON_OIDS
    )
    col_samples = (
        list(zip(*first_rows, strict=True)) if first_rows else [[] for _ in col_metas]
    )
    schema = pa.schema([
        pa.field(meta.name, _pg_col_arrow_type(pa, meta, sample))
        for meta, sample in zip(col_metas, col_samples, strict=True)
    ])
    col_samples.clear()
    if not first_rows:
        yield (schema, None)
        return
    first_batch = _rows_to_record_batch(pa, first_rows, schema, json_cols=json_cols)
    first_rows.clear()
    yield (schema, first_batch)
    for batch_rows in chunks:
        batch = _rows_to_record_batch(pa, batch_rows, schema, json_cols=json_cols)
        del batch_rows
        yield (schema, batch)


def _bq_arrow_iterable_kwargs(fn: Any) -> dict[str, Any]:  # noqa: ANN401
    desired = {'max_queue_size': 2, 'max_stream_count': 1}
    try:
        sig = inspect.signature(fn)
    except (TypeError, ValueError):
        return {}
    params = sig.parameters
    has_var_kw = any(p.kind is inspect.Parameter.VAR_KEYWORD for p in params.values())
    return {
        key: value
        for key, value in desired.items()
        if has_var_kw
        or (key in params and params[key].kind is not inspect.Parameter.POSITIONAL_ONLY)
    }


def _iter_bq_row_batches(
    pa: ModuleType,
    rows_iter: object,
    schema: pa.Schema,
    batch_size: int,
) -> Generator[pa.RecordBatch]:
    col_names = schema.names
    pages = getattr(rows_iter, 'pages', None)
    source: Iterator[Any] = (
        (row for page in pages for row in page)
        if pages is not None
        else iter(cast('Any', rows_iter))
    )
    buf: list[tuple[Any, ...]] = []
    for row in source:
        buf.append(_extract_row_tuple(row, col_names))
        if len(buf) >= batch_size:
            batch = _rows_to_record_batch(pa, buf, schema)
            buf.clear()
            yield batch
    if buf:
        batch = _rows_to_record_batch(pa, buf, schema)
        buf.clear()
        yield batch


def _iter_bq_batches_with_stats(
    backend: Any,  # noqa: ANN401
    sql: str,
    *,
    batch_size: int,
    params: Mapping[str, Any] | None,
    stats: dict[str, int | None] | None,
) -> Generator[tuple[pa.Schema, pa.RecordBatch | None]]:
    from airsql.backends.bigquery import _qp  # noqa: PLC0415

    _validate_batch_size(batch_size)
    pa = _pa('cross_connection_write')
    cl, loc = backend._read_ctx()
    job = cl.query(sql, job_config=backend._qcfg(_qp(params)), location=loc)
    tmo_ms = getattr(backend, 'job_timeout_ms', None)
    timeout = (tmo_ms / 1000.0) if tmo_ms is not None else _DEFAULT_BQ_TIMEOUT_S
    rows_iter = _call_bq_job_result(job, batch_size=batch_size, timeout=timeout)
    if stats is not None:
        raw_bytes = getattr(job, 'total_bytes_processed', None)
        stats['bytes_processed'] = (
            int(raw_bytes)
            if isinstance(raw_bytes, int) and not isinstance(raw_bytes, bool)
            else None
        )
    bq_schema = getattr(rows_iter, 'schema', None) or getattr(job, 'schema', None)
    schema = _extract_bq_schema(pa, bq_schema)
    yield from _drain_bq_rows(pa, rows_iter, schema, batch_size)


def _drain_bq_rows(
    pa: ModuleType,
    rows_iter: object,
    schema: pa.Schema,
    batch_size: int,
) -> Generator[tuple[pa.Schema, pa.RecordBatch | None]]:
    emitted = False
    to_arrow_iterable = getattr(rows_iter, 'to_arrow_iterable', None)
    if callable(to_arrow_iterable):
        kwargs = _bq_arrow_iterable_kwargs(to_arrow_iterable)
        for item in to_arrow_iterable(**kwargs):
            for aligned in _align_arrow_batch(pa, item, schema):
                for offset in range(0, aligned.num_rows, batch_size):
                    take = min(batch_size, aligned.num_rows - offset)
                    emitted = True
                    yield (schema, aligned.slice(offset, take))
    else:
        for batch in _iter_bq_row_batches(pa, rows_iter, schema, batch_size):
            emitted = True
            yield (schema, batch)
    if not emitted:
        yield (schema, None)


def iter_bigquery_arrow_batches(
    backend: Any,  # noqa: ANN401
    sql: str,
    *,
    batch_size: int,
    params: Mapping[str, Any] | None = None,
) -> Generator[tuple[pa.Schema, pa.RecordBatch | None]]:
    """Stream BigQuery query results as bounded PyArrow RecordBatches."""
    yield from _iter_bq_batches_with_stats(
        backend, sql, batch_size=batch_size, params=params, stats=None
    )


def _iter_source_batches(
    src_backend: Any,  # noqa: ANN401
    sql: str,
    *,
    batch_size: int,
    params: Mapping[str, Any] | None,
    stats: dict[str, int | None],
) -> Generator[tuple[pa.Schema, pa.RecordBatch | None]]:
    dialect = getattr(src_backend, 'dialect', None)
    if dialect == 'postgres':
        yield from iter_postgres_arrow_batches(
            src_backend, sql, batch_size=batch_size, params=params
        )
        return
    if dialect == 'bigquery':
        yield from _iter_bq_batches_with_stats(
            src_backend, sql, batch_size=batch_size, params=params, stats=stats
        )
        return
    raise ValueError(f'Unsupported source backend dialect: {dialect!r}')


# ---------------------------------------------------------------------------
# PostgreSQL target (atomic temp staging + single logical publish)
# ---------------------------------------------------------------------------


def _pg_target_schema_and_name(
    dst_backend: Any,  # noqa: ANN401
    cur: Any,  # noqa: ANN401
    target: Table,
) -> tuple[str, str]:
    from airsql.backends.postgres import is_session_temp  # noqa: PLC0415

    schema_name, table_name = target.effective_postgres_name()
    if is_session_temp(target):
        temp_schema = dst_backend._session_temp_schema(cur, table_name)
        return temp_schema or 'pg_temp', table_name
    return schema_name or 'public', table_name


def _acquire_pg_snapshot_lock(
    dst_backend: Any,  # noqa: ANN401
    cur: Any,  # noqa: ANN401
    target: Table,
    mode: modes.Replace,
) -> None:
    schema_name, table_name = _pg_target_schema_and_name(dst_backend, cur, target)
    cur.execute(
        'SELECT c.oid, c.relkind FROM pg_class c '
        'JOIN pg_namespace n ON n.oid = c.relnamespace '
        'WHERE n.nspname = %s AND c.relname = %s',
        (schema_name, table_name),
    )
    row = cur.fetchone()
    if not row:
        raise ValueError(f'Table {schema_name}.{table_name} does not exist')
    if str(row[1]) not in _SNAPSHOT_RELKINDS:
        raise ValueError(
            f'Target {schema_name}.{table_name} must be a regular or partitioned table '
            f'(got relkind={row[1]!r})'
        )
    lock_key = (_SNAPSHOT_LOCK_NS << 32) | (int(row[0]) & 0xFFFFFFFF)
    if mode.writer_lock == 'serialize':
        cur.execute('SELECT pg_advisory_xact_lock(%s)', (lock_key,))
        return
    cur.execute('SELECT pg_try_advisory_xact_lock(%s)', (lock_key,))
    locked = cur.fetchone()
    if not (locked and locked[0]):
        raise modes.ConcurrentSnapshotReplaceError(
            f'Concurrent snapshot replace already running on {schema_name}.{table_name}'
        )


def _pg_preflight_target(
    cur: Any,  # noqa: ANN401
    req: _WriteRequest,
) -> tuple[Identifier, bool, dict[str, str], SchemaSpec | None]:
    from airsql.backends.postgres import (  # noqa: PLC0415
        _ensure_temp_schema,
        _ident,
        is_session_temp,
    )

    _ensure_temp_schema(cur, req.target)
    exists = bool(req.dst_backend._exists(cur, req.target))
    if isinstance(req.mode, modes.FailIfExists) and exists:
        raise ValueError(f'Table {req.target} already exists')
    if _is_reader_safe(req.mode):
        if not exists:
            raise ValueError(
                f'Target table {req.target} must exist for reader_safe replace'
            )
        _acquire_pg_snapshot_lock(
            req.dst_backend, cur, req.target, cast('modes.Replace', req.mode)
        )
    if isinstance(req.mode, modes.Merge) and not exists:
        raise ValueError(f'Target table {req.target} does not exist for Merge')
    tid = (
        req.dst_backend._resolve_existing_ident(cur, req.target)
        if exists and is_session_temp(req.target)
        else _ident(req.target)
    )
    existing_schema = dict(req.dst_backend._schema(cur, req.target)) if exists else {}
    target_spec = req.dst_backend._schema_spec(cur, req.target) if exists else None
    if isinstance(req.mode, modes.Merge) and _RESERVED_SEQ_COL in {
        col.lower() for col in existing_schema
    }:
        raise ValueError(
            f'Reserved column {_RESERVED_SEQ_COL!r} collides with target table '
            f'{req.target}'
        )
    return cast('Identifier', tid), exists, existing_schema, target_spec


def _pg_arrow_target_cols(
    pa: ModuleType,
    arrow_schema: pa.Schema,
    contract: SchemaContract | None,
    ts_col: str | None,
) -> tuple[tuple[tuple[str, str], ...], dict[str, pa.DataType]]:
    overrides = contract.type_overrides if contract is not None else {}
    cols: list[tuple[str, str]] = []
    arrow_types: dict[str, pa.DataType] = {}
    seen_lower: set[str] = set()
    for field in arrow_schema:
        name = str(field.name)
        pg_type = overrides.get(name, _arrow_to_pg_type(pa, field.type))
        cols.append((name, pg_type))
        arrow_types[name] = field.type
        seen_lower.add(name.lower())
    if ts_col is not None and ts_col.lower() not in seen_lower:
        cols.append((ts_col, 'TIMESTAMPTZ'))
        arrow_types[ts_col] = pa.timestamp('us', tz='UTC')
    return tuple(cols), arrow_types


def _pg_validate_types_without_contract(
    pa: ModuleType,
    target_cols: Sequence[tuple[str, str]],
    arrow_types: Mapping[str, pa.DataType],
    existing_schema: Mapping[str, str],
    ts_col: str | None,
) -> None:
    existing_lower = {name.lower(): (name, dt) for name, dt in existing_schema.items()}
    for col_name, src_pg_type in target_cols:
        match = existing_lower.get(col_name.lower())
        if match is None:
            continue
        existing_name, existing_pg_type = match
        if ts_col is not None and existing_name.lower() == ts_col.lower():
            if existing_pg_type.strip().lower() not in _PG_TS_TYPES:
                raise ValueError(
                    f'Timestamp column {existing_name!r} has non-timestamp type '
                    f'{existing_pg_type}'
                )
            continue
        if not _pg_types_compatible(
            pa, arrow_types[col_name], src_pg_type, existing_pg_type
        ):
            raise ValueError(
                f'Incompatible type for column {col_name!r}: source {src_pg_type} '
                f'vs existing PostgreSQL {existing_pg_type}'
            )


def _pg_evaluate_contract(
    arrow_schema: pa.Schema,
    target_spec: SchemaSpec | None,
    req: _WriteRequest,
    *,
    exists: bool,
) -> tuple[SchemaDiff | None, tuple[str, ...]]:
    if req.contract is None or not exists or target_spec is None:
        return None, ()
    src_spec = schema_from_arrow(
        arrow_schema, type_overrides=req.contract.type_overrides
    )
    diff = evaluate_schema_contract(
        src_spec,
        target_spec,
        req.contract,
        allow_target_ddl=not _is_reader_safe(req.mode),
    )
    if not diff.is_compatible:
        raise SchemaContractError(diff, str(req.target))
    return diff, diff.warnings


def _pg_resolve_load_cols(
    source_cols: list[str],
    existing_schema: Mapping[str, str],
    diff: SchemaDiff | None,
    ts_col: str | None,
) -> list[str]:
    existing_list = list(existing_schema)
    if not existing_list:
        return list(source_cols)
    if diff is not None:
        allowed_src = set(diff.matched_columns)
        cols = [col for col in existing_list if col in allowed_src]
        for added in diff.columns_to_add:
            if added.name not in cols:
                cols.append(added.name)
    else:
        tgt_set = set(existing_list)
        cols = [col for col in source_cols if col in tgt_set]
    if ts_col is not None and ts_col in existing_schema and ts_col not in cols:
        cols.append(ts_col)
    return cols


def _merge_target_cols(
    existing_schema: Mapping[str, str],
    diff: SchemaDiff | None,
) -> list[str]:
    cols = list(existing_schema)
    if diff is None:
        return cols
    seen = set(cols)
    for col in diff.columns_to_add:
        if col.name not in seen:
            cols.append(col.name)
            seen.add(col.name)
    return cols


def _build_pg_plan(
    pa: ModuleType,
    arrow_schema: pa.Schema,
    first_batch: pa.RecordBatch | None,
    preflight: tuple[Identifier, bool, dict[str, str], SchemaSpec | None],
    req: _WriteRequest,
) -> _PgPlan:
    from airsql.backends.postgres import _pg_sql  # noqa: PLC0415

    tid, exists, existing_schema, target_spec = preflight
    full_replace = _is_full_replace(req.mode)
    reader_safe = _is_reader_safe(req.mode)
    ts_cols_pool = () if full_replace or not exists else list(existing_schema)
    ts_col = _resolve_ts_column(
        ts_cols_pool, req.options.timestamp_column, has_load_ts=req.load_ts is not None
    )
    target_cols, arrow_types = _pg_arrow_target_cols(
        pa, arrow_schema, req.contract, ts_col
    )
    source_cols = [name for name, _ in target_cols]
    if isinstance(req.mode, modes.Merge) and _RESERVED_SEQ_COL in {
        c.lower() for c in source_cols
    }:
        raise ValueError(
            f'Reserved column {_RESERVED_SEQ_COL!r} collides with source query columns'
        )
    diff, warnings = _pg_evaluate_contract(
        arrow_schema, target_spec, req, exists=exists
    )
    if diff is None and exists and not full_replace:
        _pg_validate_types_without_contract(
            pa, target_cols, arrow_types, existing_schema, ts_col
        )
    is_empty = first_batch is None or first_batch.num_rows == 0
    merge_upd: list[str] = []
    if isinstance(req.mode, modes.Merge):
        if (
            diff is not None
            and diff.columns_to_add
            and existing_schema
            and (
                miss_conf := [
                    c for c in req.mode.conflict_columns if c not in existing_schema
                ]
            )
        ):
            raise ValueError(f'Conflict columns not found in target table: {miss_conf}')
        _, merge_upd = validate_merge_columns(
            source_cols,
            _merge_target_cols(existing_schema, diff),
            req.mode.conflict_columns,
            req.mode.update_columns,
            is_empty=is_empty,
            target_label=req.target,
        )
    elif exists and not full_replace:
        validate_matched_columns(
            source_cols,
            list(existing_schema),
            is_empty=is_empty,
            target_label=req.target,
        )
    load_cols = (
        source_cols
        if full_replace or not exists
        else _pg_resolve_load_cols(source_cols, existing_schema, diff, ts_col)
    )
    if source_cols and not load_cols:
        raise ValueError(f'No source columns match target table {req.target}')
    stage_ident = _pg_sql().Identifier(f'_airsql_xstg_{uuid4().hex[:12]}')
    return _PgPlan(
        tid=tid,
        stage_ident=stage_ident,
        exists=exists,
        is_reader_safe=reader_safe,
        is_full_replace=full_replace,
        target_cols=target_cols,
        arrow_types=arrow_types,
        copy_cols=list(load_cols),
        load_cols=load_cols,
        merge_upd=merge_upd,
        diff=diff,
        ts_col=ts_col,
        warnings=warnings,
    )


def _create_pg_stage_table(cur: Any, plan: _PgPlan, mode: modes.WriteMode) -> None:  # noqa: ANN401
    from airsql.backends.postgres import _cdef, _jc, _pg_sql  # noqa: PLC0415

    pg_sql = _pg_sql()
    type_map = dict(plan.target_cols)
    has_cast = plan.diff is not None and bool(plan.diff.cast_columns)
    has_add = plan.diff is not None and bool(plan.diff.columns_to_add)
    if plan.is_reader_safe:
        use_select = not has_cast
    elif isinstance(mode, modes.Merge):
        use_select = not (has_add or has_cast)
    else:
        use_select = (
            plan.exists and not plan.is_full_replace and not (has_add or has_cast)
        )
    if use_select:
        cur.execute(
            pg_sql.SQL(
                'CREATE TEMP TABLE {} ON COMMIT DROP AS SELECT {} FROM {} WITH NO DATA'
            ).format(plan.stage_ident, _jc('{c}', plan.copy_cols), plan.tid)
        )
    else:
        defs = pg_sql.SQL(', ').join(
            _cdef(col, type_map[col]) for col in plan.copy_cols
        )
        cur.execute(
            pg_sql.SQL('CREATE TEMP TABLE {} ({}) ON COMMIT DROP').format(
                plan.stage_ident, defs
            )
        )
    if isinstance(mode, modes.Merge):
        cur.execute(
            pg_sql.SQL('ALTER TABLE {} ADD COLUMN {} BIGSERIAL').format(
                plan.stage_ident, pg_sql.Identifier(_RESERVED_SEQ_COL)
            )
        )


def _write_pg_csv_batch(
    pa: ModuleType,
    pacsv: ModuleType,
    copy_handle: Any,  # noqa: ANN401
    batch: pa.RecordBatch,
    plan: _PgPlan,
    load_ts_iso: str,
) -> int:
    table = _batch_to_pg_csv_table(
        pa,
        batch,
        plan.copy_cols,
        plan.arrow_types,
        ts_col=plan.ts_col,
        load_ts_iso=load_ts_iso,
    )
    buf = io.BytesIO()
    try:
        pacsv.write_csv(
            table, buf, write_options=pacsv.WriteOptions(include_header=False)
        )
        copy_handle.write(buf.getvalue())
    finally:
        buf.close()
    return int(batch.num_rows)


def _stage_pg_batches(
    pa: ModuleType,
    cur: Any,  # noqa: ANN401
    plan: _PgPlan,
    first_batch: pa.RecordBatch | None,
    batches: Iterator[tuple[pa.Schema, pa.RecordBatch | None]],
    req: _WriteRequest,
) -> int:
    """Stage batches into the temp table using one COPY statement per batch.

    For reader_safe replaces, the advisory xact lock stays held across the
    source read and final swap inside the caller's single transaction.
    """
    from airsql.backends.postgres import _jc, _pg_sql  # noqa: PLC0415

    if first_batch is None or first_batch.num_rows == 0:
        return 0
    _create_pg_stage_table(cur, plan, req.mode)
    pacsv = _pacsv('cross_connection_write')
    pg_sql = _pg_sql()
    load_ts_iso = req.load_ts.isoformat() if req.load_ts is not None else ''
    copy_sql = pg_sql.SQL('COPY {} ({}) FROM STDIN (FORMAT CSV, HEADER false)').format(
        plan.stage_ident, _jc('{c}', plan.copy_cols)
    )
    staged_rows = 0
    with cur.copy(copy_sql) as cp:
        staged_rows += _write_pg_csv_batch(
            pa, pacsv, cp, first_batch, plan, load_ts_iso
        )
    del first_batch
    for _schema, batch in batches:
        if batch is None or batch.num_rows == 0:
            continue
        with cur.copy(copy_sql) as cp:
            staged_rows += _write_pg_csv_batch(pa, pacsv, cp, batch, plan, load_ts_iso)
        del batch
    return staged_rows


def _pg_select_exprs(plan: _PgPlan) -> Composed:
    from airsql.backends.postgres import _lit, _pg_sql  # noqa: PLC0415

    pg_sql = _pg_sql()
    cast_cols = plan.diff.cast_columns if plan.diff is not None else {}
    exprs: list[Composable] = []
    for col in plan.load_cols:
        cast_spec = cast_cols.get(col)
        if cast_spec is None:
            exprs.append(pg_sql.Identifier(col))
            continue
        pg_type = cast_spec.raw_type.strip() or column_spec_to_postgres_ddl(cast_spec)
        exprs.append(
            pg_sql.SQL('CAST({c} AS {t}) AS {c}').format(
                c=pg_sql.Identifier(col), t=pg_sql.SQL(_lit(pg_type))
            )
        )
    return pg_sql.SQL(', ').join(exprs)


def _create_pg_target(cur: Any, plan: _PgPlan, req: _WriteRequest) -> None:  # noqa: ANN401
    from airsql.backends.postgres import _cdef, _pg_sql  # noqa: PLC0415

    pg_sql = _pg_sql()
    defs = pg_sql.SQL(', ').join(_cdef(name, pg_t) for name, pg_t in plan.target_cols)
    req.dst_backend._create_tbl(cur, plan.tid, defs, req.target)


def _evolve_pg_columns(cur: Any, plan: _PgPlan, req: _WriteRequest) -> None:  # noqa: ANN401
    from airsql.backends.postgres import _cdef, _pg_sql  # noqa: PLC0415

    if (
        plan.diff is None
        or not plan.diff.columns_to_add
        or plan.is_full_replace
        or plan.is_reader_safe
    ):
        return
    pg_sql = _pg_sql()
    overrides = req.contract.type_overrides if req.contract is not None else None
    for col in plan.diff.columns_to_add:
        pg_type = column_spec_to_postgres_ddl(col, type_overrides=overrides)
        cur.execute(
            pg_sql.SQL('ALTER TABLE {} ADD COLUMN IF NOT EXISTS {}').format(
                plan.tid, _cdef(col.name, pg_type)
            )
        )


def _insert_from_pg_stage(cur: Any, plan: _PgPlan, staged_rows: int) -> int:  # noqa: ANN401
    from airsql.backends.postgres import _jc, _pg_sql  # noqa: PLC0415

    if staged_rows == 0:
        return 0
    pg_sql = _pg_sql()
    cur.execute(
        pg_sql.SQL('INSERT INTO {} ({}) SELECT {} FROM {}').format(
            plan.tid,
            _jc('{c}', plan.load_cols),
            _pg_select_exprs(plan),
            plan.stage_ident,
        )
    )
    return _safe_rowcount(cur, staged_rows)


def _publish_pg_merge(
    cur: Any,  # noqa: ANN401
    plan: _PgPlan,
    mode: modes.Merge,
    staged_rows: int,
) -> int:
    from airsql.backends.postgres import _jc, _pg_sql, _upsert  # noqa: PLC0415

    if staged_rows == 0:
        if mode.pre_truncate:
            raise ValueError('Refusing to pre_truncate target with 0 rows in source')
        return 0
    pg_sql = _pg_sql()
    if mode.pre_truncate:
        cur.execute(pg_sql.SQL('TRUNCATE TABLE {} RESTART IDENTITY').format(plan.tid))
    conf_sql = _jc('{c}', mode.conflict_columns)
    dedup = pg_sql.SQL(
        'WITH _src AS (SELECT DISTINCT ON ({conf}) {sel}, {seq} '
        'FROM {stg} ORDER BY {conf}, {seq} DESC) '
    ).format(
        conf=conf_sql,
        sel=_pg_select_exprs(plan),
        seq=pg_sql.Identifier(_RESERVED_SEQ_COL),
        stg=plan.stage_ident,
    )
    up_sql = _upsert(
        plan.tid,
        pg_sql.Identifier('_src'),
        plan.load_cols,
        mode.conflict_columns,
        plan.merge_upd,
        mode.update_where,
    )
    cur.execute(dedup + up_sql)
    return _safe_rowcount(cur, staged_rows)


def _publish_pg_reader_safe(
    cur: Any,  # noqa: ANN401
    plan: _PgPlan,
    mode: modes.Replace,
    staged_rows: int,
) -> int:
    from airsql.backends.postgres import _jc, _pg_sql  # noqa: PLC0415

    if staged_rows == 0 and not mode.allow_empty_snapshot:
        raise ValueError(
            'Empty snapshot rejected by Replace(reader_safe=True, '
            'allow_empty_snapshot=False)'
        )
    pg_sql = _pg_sql()
    cur.execute(pg_sql.SQL('DELETE FROM {}').format(plan.tid))
    if staged_rows == 0:
        return 0
    cur.execute(
        pg_sql.SQL('INSERT INTO {} ({}) SELECT {} FROM {}').format(
            plan.tid,
            _jc('{c}', plan.load_cols),
            _pg_select_exprs(plan),
            plan.stage_ident,
        )
    )
    inserted = _safe_rowcount(cur, staged_rows)
    if staged_rows > 0 and inserted == 0:
        raise ValueError(
            'Staged rows were non-empty, but 0 rows were inserted into target; '
            'aborting reader_safe replace'
        )
    return inserted


def _publish_pg_stage(
    cur: Any,  # noqa: ANN401
    plan: _PgPlan,
    req: _WriteRequest,
    staged_rows: int,
) -> tuple[int, bool]:
    from airsql.backends.postgres import _lit, _pg_sql  # noqa: PLC0415

    pg_sql = _pg_sql()
    mode = req.mode
    if plan.is_reader_safe:
        return (
            _publish_pg_reader_safe(
                cur, plan, cast('modes.Replace', mode), staged_rows
            ),
            False,
        )
    if isinstance(mode, modes.Merge):
        if staged_rows > 0:
            _evolve_pg_columns(cur, plan, req)
        return _publish_pg_merge(cur, plan, mode, staged_rows), False
    if plan.is_full_replace:
        cur.execute(pg_sql.SQL('DROP TABLE IF EXISTS {}').format(plan.tid))
        _create_pg_target(cur, plan, req)
        return _insert_from_pg_stage(cur, plan, staged_rows), True
    if not plan.exists:
        _create_pg_target(cur, plan, req)
        return _insert_from_pg_stage(cur, plan, staged_rows), True
    _evolve_pg_columns(cur, plan, req)
    if isinstance(mode, modes.Replace) and mode.truncate:
        cur.execute(pg_sql.SQL('TRUNCATE TABLE {} RESTART IDENTITY').format(plan.tid))
    elif isinstance(mode, modes.DeleteInsert):
        cur.execute(
            pg_sql.SQL('DELETE FROM {} WHERE {}').format(
                plan.tid, pg_sql.SQL(_lit(mode.where))
            )
        )
    return _insert_from_pg_stage(cur, plan, staged_rows), False


def _execute_pg_target(req: _WriteRequest) -> modes.OperationSummary:
    pa = _pa('cross_connection_write')
    stats: dict[str, int | None] = {'bytes_processed': None}
    created = False
    warnings: tuple[str, ...] = ()
    staged_rows = 0
    loaded_rows = 0
    with req.dst_backend._cur(commit=True) as cur:
        preflight = _pg_preflight_target(cur, req)
        batches = _iter_source_batches(
            req.src_backend,
            req.sql,
            batch_size=req.options.batch_size,
            params=req.params,
            stats=stats,
        )
        with contextlib.closing(batches):
            arrow_schema, first_batch = next(batches)
            plan = _build_pg_plan(pa, arrow_schema, first_batch, preflight, req)
            warnings = plan.warnings
            staged_rows = _stage_pg_batches(pa, cur, plan, first_batch, batches, req)
            first_batch = None
        loaded_rows, created = _publish_pg_stage(cur, plan, req, staged_rows)
    if created and req.on_table_created is not None:
        if getattr(req.dst_backend, '_session_conn', None) is not None:
            req.dst_backend._notify_created(req.on_table_created)
        else:
            req.on_table_created()
    return modes.OperationSummary(
        operation_type=_op_name(req.mode),
        rows_extracted=staged_rows,
        rows_loaded=loaded_rows,
        rows_skipped=0,
        duration_seconds=time.monotonic() - req.t0,
        file_size_mb=None,
        format_used='arrow',
        validation_warnings=warnings,
        bytes_processed=stats['bytes_processed'],
    )


# ---------------------------------------------------------------------------
# BigQuery target (unique Parquet staging table + single logical publish)
# ---------------------------------------------------------------------------


def _bq_target_schema(
    cl: Any,  # noqa: ANN401
    tid: str,
) -> tuple[bool, list[Any], dict[str, str]]:
    from airsql.backends.bigquery import _bq_exceptions  # noqa: PLC0415

    _, not_found = _bq_exceptions()
    try:
        tbl = cl.get_table(tid)
    except not_found:
        return False, [], {}
    fields = list(getattr(tbl, 'schema', None) or ())
    return True, fields, {str(f.name): str(f.field_type).upper() for f in fields}


def _bq_declared_types(
    existing_schema: Mapping[str, str],
    target: Table,
) -> dict[str, str]:
    mapping = {name.lower(): dtype.upper() for name, dtype in existing_schema.items()}
    if not mapping and target.schema_fields:
        for field in target.schema_fields:
            name = str(field.get('name', ''))
            ftype = str(field.get('type', '')).upper()
            if name and ftype:
                mapping[name.lower()] = ftype
    return mapping


def _coerce_bq_timestamp_array(
    pa: ModuleType,
    arr: pa.Array,
    target_bq_type: str | None,
) -> pa.Array:
    t = arr.type
    if not pa.types.is_timestamp(t):
        return arr
    if target_bq_type == 'DATETIME':
        if t.tz is not None or t.unit == 'ns':
            return arr.cast(pa.timestamp('us'), safe=False)
        return arr
    if t.tz is None or t.unit == 'ns':
        return arr.cast(pa.timestamp('us', tz='UTC'), safe=False)
    return arr


def _prepare_bq_batch_table(
    pa: ModuleType,
    batch: pa.RecordBatch,
    plan: _BqPlan,
    req: _WriteRequest,
    start_seq: int,
) -> pa.Table:
    arrays: list[pa.Array] = []
    names: list[str] = []
    seen_lower: set[str] = set()
    for field in batch.schema:
        col_name = str(field.name)
        seen_lower.add(col_name.lower())
        if (
            plan.ts_col is not None
            and col_name.lower() == plan.ts_col.lower()
            and req.load_ts is not None
        ):
            arrays.append(_make_bq_ts_array(pa, batch.num_rows, plan, req.load_ts))
            names.append(col_name)
            continue
        col_arr = _coerce_bq_timestamp_array(
            pa, batch.column(col_name), plan.target_cols_upper.get(col_name.lower())
        )
        arrays.append(col_arr)
        names.append(col_name)
    if (
        plan.ts_col is not None
        and plan.ts_col.lower() not in seen_lower
        and req.load_ts is not None
    ):
        arrays.append(_make_bq_ts_array(pa, batch.num_rows, plan, req.load_ts))
        names.append(plan.ts_col)
    if isinstance(req.mode, modes.Merge):
        seq_vals = range(start_seq, start_seq + batch.num_rows)
        arrays.append(pa.array(seq_vals, type=pa.int64()))
        names.append(_RESERVED_SEQ_COL)
    return pa.Table.from_arrays(arrays, names=names)


def _make_bq_ts_array(
    pa: ModuleType,
    num_rows: int,
    plan: _BqPlan,
    load_ts: datetime,
) -> pa.Array:
    assert plan.ts_col is not None  # noqa: S101
    target_type = plan.target_cols_upper.get(plan.ts_col.lower())
    if target_type == 'DATETIME':
        naive = load_ts.replace(tzinfo=None)
        return pa.array([naive] * num_rows, type=pa.timestamp('us'))
    return pa.array([load_ts] * num_rows, type=pa.timestamp('us', tz='UTC'))


def _build_bq_empty_table(
    pa: ModuleType,
    plan: _BqPlan,
    req: _WriteRequest,
) -> pa.Table:
    fields: list[pa.Field] = []
    seen_lower: set[str] = set()
    for field in plan.source_schema:
        col_name = str(field.name)
        seen_lower.add(col_name.lower())
        ftype = field.type
        if pa.types.is_timestamp(ftype):
            target_t = plan.target_cols_upper.get(col_name.lower())
            ftype = (
                pa.timestamp('us')
                if target_t == 'DATETIME'
                else pa.timestamp('us', tz='UTC')
            )
        fields.append(pa.field(col_name, ftype))
    if plan.ts_col is not None and plan.ts_col.lower() not in seen_lower:
        ts_type = (
            pa.timestamp('us')
            if plan.target_cols_upper.get(plan.ts_col.lower()) == 'DATETIME'
            else pa.timestamp('us', tz='UTC')
        )
        fields.append(pa.field(plan.ts_col, ts_type))
    if isinstance(req.mode, modes.Merge):
        fields.append(pa.field(_RESERVED_SEQ_COL, pa.int64()))
    return pa.Table.from_batches([], schema=pa.schema(fields))


def _set_bq_stage_expiration(plan: _BqPlan) -> None:
    if not (
        callable(getattr(plan.cl, 'get_table', None))
        and callable(getattr(plan.cl, 'update_table', None))
    ):
        return
    with contextlib.suppress(Exception):
        stage_tbl = plan.cl.get_table(plan.stage_tid)
        stage_tbl.expires = datetime.now(UTC) + timedelta(days=1)
        plan.cl.update_table(stage_tbl, ['expires'])


def _delete_bq_stage_quietly(cl: Any, stage_tid: str, log: object) -> None:  # noqa: ANN401
    try:
        cl.delete_table(stage_tid, not_found_ok=True)
    except Exception as exc:  # noqa: BLE001
        warning = getattr(log, 'warning', None)
        if callable(warning):
            warning('Failed to delete BigQuery staging table %s: %s', stage_tid, exc)


def _upload_bq_parquet_table(
    pq: ModuleType,
    bq_mod: ModuleType,
    plan: _BqPlan,
    table: pa.Table,
    req: _WriteRequest,
    *,
    batch_idx: int,
    attach_layout: bool,
) -> None:
    from airsql.backends.bigquery import _load_jkw  # noqa: PLC0415

    disp = 'WRITE_TRUNCATE' if batch_idx == 0 else 'WRITE_APPEND'
    jkw: dict[str, Any] = (
        _load_jkw(req.target, disp, schema_update=False)
        if attach_layout and batch_idx == 0
        else {'write_disposition': disp, 'create_disposition': 'CREATE_IF_NEEDED'}
    )
    cfg = bq_mod.LoadJobConfig(source_format=bq_mod.SourceFormat.PARQUET, **jkw)
    buf = io.BytesIO()
    try:
        pq.write_table(table, buf, compression='snappy')

        def _do_load() -> Any:  # noqa: ANN401
            buf.seek(0)
            return plan.cl.load_table_from_file(
                buf, plan.stage_tid, job_config=cfg, location=plan.loc
            )

        job = req.dst_backend._with_ds(plan.cl, plan.tid, plan.loc, _do_load)
        job.result(timeout=plan.timeout)
    finally:
        buf.close()
    if batch_idx == 0:
        _set_bq_stage_expiration(plan)


def _build_bq_plan(
    req: _WriteRequest,
    cl: Any,  # noqa: ANN401
    tid: str,
    loc: str,
    source_schema: pa.Schema,
    first_batch: pa.RecordBatch | None,
    preflight: tuple[bool, list[Any], dict[str, str]],
) -> _BqPlan:
    existed, existing_fields, existing_schema = preflight
    full_replace = _is_full_replace(req.mode)
    ts_pool = () if full_replace or not existed else list(existing_schema)
    ts_col = _resolve_ts_column(
        ts_pool, req.options.timestamp_column, has_load_ts=req.load_ts is not None
    )
    source_cols = list(source_schema.names)
    if ts_col is not None and ts_col.lower() not in {c.lower() for c in source_cols}:
        source_cols.append(ts_col)
    if isinstance(req.mode, modes.Merge) and _RESERVED_SEQ_COL in {
        c.lower() for c in source_cols
    }:
        raise ValueError(
            f'Reserved column {_RESERVED_SEQ_COL!r} collides with source query columns'
        )
    diff: SchemaDiff | None = None
    warnings: tuple[str, ...] = ()
    if req.contract is not None and existed and existing_fields:
        src_spec = schema_from_arrow(
            source_schema, type_overrides=req.contract.type_overrides
        )
        tgt_spec = schema_from_bigquery_fields(existing_fields)
        diff = evaluate_schema_contract(
            src_spec, tgt_spec, req.contract, allow_target_ddl=True
        )
        if not diff.is_compatible:
            raise SchemaContractError(diff, str(req.target))
        warnings = diff.warnings
    is_empty = first_batch is None or first_batch.num_rows == 0
    if isinstance(req.mode, modes.Merge) and existed:
        if (
            diff is not None
            and diff.columns_to_add
            and existing_schema
            and (
                miss_conf := [
                    c for c in req.mode.conflict_columns if c not in existing_schema
                ]
            )
        ):
            raise ValueError(f'Conflict columns not found in target table: {miss_conf}')
        validate_merge_columns(
            source_cols,
            _merge_target_cols(existing_schema, diff),
            req.mode.conflict_columns,
            req.mode.update_columns,
            is_empty=is_empty,
            target_label=req.target,
        )
    elif existed and not full_replace:
        validate_matched_columns(
            source_cols,
            list(existing_schema),
            is_empty=is_empty,
            target_label=req.target,
        )
    ins_cols = (
        source_cols
        if full_replace or not existed
        else _pg_resolve_load_cols(source_cols, existing_schema, diff, ts_col)
    )
    if source_cols and not ins_cols:
        raise ValueError(f'No source columns match target table {req.target}')
    tmo_ms = getattr(req.dst_backend, 'job_timeout_ms', None)
    timeout = (tmo_ms / 1000.0) if tmo_ms is not None else _DEFAULT_BQ_TIMEOUT_S
    return _BqPlan(
        cl=cl,
        tid=tid,
        stage_tid=f'{tid}_airsql_stg_{uuid4().hex[:12]}',
        loc=loc,
        timeout=timeout,
        existed=existed,
        existing_schema=existing_schema,
        target_cols_upper=_bq_declared_types(existing_schema, req.target),
        source_schema=source_schema,
        ins_cols=ins_cols,
        diff=diff,
        ts_col=ts_col,
        warnings=warnings,
    )


def _needs_empty_bq_stage(plan: _BqPlan, mode: modes.WriteMode) -> bool:
    return (
        _is_full_replace(mode)
        or isinstance(mode, modes.FailIfExists)
        or (not plan.existed and not isinstance(mode, modes.Merge))
    )


def _stage_bq_batches(
    pa: ModuleType,
    plan: _BqPlan,
    first_batch: pa.RecordBatch | None,
    batches: Iterator[tuple[pa.Schema, pa.RecordBatch | None]],
    req: _WriteRequest,
) -> tuple[int, bool]:
    pq = _pq('cross_connection_write')
    bq_mod = _bq('cross_connection_write')
    attach_layout = _needs_empty_bq_stage(plan, req.mode)
    if first_batch is None or first_batch.num_rows == 0:
        if not attach_layout:
            return 0, False
        empty_tbl = _build_bq_empty_table(pa, plan, req)
        _upload_bq_parquet_table(
            pq, bq_mod, plan, empty_tbl, req, batch_idx=0, attach_layout=True
        )
        return 0, True
    total_rows = 0
    for batch_idx, batch in enumerate(_chain_first_batch(first_batch, batches)):
        tbl = _prepare_bq_batch_table(pa, batch, plan, req, total_rows)
        _upload_bq_parquet_table(
            pq,
            bq_mod,
            plan,
            tbl,
            req,
            batch_idx=batch_idx,
            attach_layout=attach_layout,
        )
        total_rows += int(batch.num_rows)
        del tbl, batch
    return total_rows, True


def _chain_first_batch(
    first_batch: pa.RecordBatch,
    batches: Iterator[tuple[pa.Schema, pa.RecordBatch | None]],
) -> Generator[pa.RecordBatch]:
    yield first_batch
    for _schema, batch in batches:
        if batch is not None and batch.num_rows > 0:
            yield batch


def _copy_bq_stage_to_target(
    bq_mod: ModuleType,
    plan: _BqPlan,
    *,
    write_disposition: str,
) -> int | None:
    from airsql.backends.bigquery import _job_metrics  # noqa: PLC0415

    cfg = bq_mod.CopyJobConfig(
        write_disposition=write_disposition,
        create_disposition='CREATE_IF_NEEDED',
    )
    job = plan.cl.copy_table(
        plan.stage_tid, plan.tid, job_config=cfg, location=plan.loc
    )
    job.result(timeout=plan.timeout)
    nb, _ = _job_metrics(job)
    return nb


def _run_bq_sql(
    dst_backend: Any,  # noqa: ANN401
    plan: _BqPlan,
    sql: str,
) -> int | None:
    from airsql.backends.bigquery import _job_metrics  # noqa: PLC0415

    job = plan.cl.query(sql, job_config=dst_backend._qcfg([]), location=plan.loc)
    job.result(timeout=plan.timeout)
    nb, _ = _job_metrics(job)
    return nb


def _publish_bq_merge(
    plan: _BqPlan,
    req: _WriteRequest,
    mode: modes.Merge,
    total_rows: int,
) -> tuple[int, int | None]:
    from airsql.backends.bigquery import _bq_col_list, _bq_projection, _q  # noqa: PLC0415

    if total_rows == 0:
        if mode.pre_truncate:
            raise ValueError('Refusing to pre_truncate target with 0 rows in source')
        return 0, None
    if not plan.existed:
        raise ValueError(f'Target table {req.target} does not exist for Merge')
    cast_cols = plan.diff.cast_columns if plan.diff is not None else {}
    src_subquery = (
        f'(SELECT {_bq_projection(plan.ins_cols, cast_cols)} FROM {_q(plan.stage_tid)} '  # noqa: S608
        f'QUALIFY ROW_NUMBER() OVER ('
        f'PARTITION BY {_bq_col_list(mode.conflict_columns)} '
        f'ORDER BY {_q(_RESERVED_SEQ_COL)} DESC) = 1)'
    )
    nb, _ = req.dst_backend._merge(
        plan.cl, req.target, plan.tid, mode, plan.loc, src_subquery, plan.ins_cols
    )
    return total_rows, nb


def _publish_bq_stage(
    plan: _BqPlan,
    req: _WriteRequest,
    total_rows: int,
    *,
    stage_created: bool,
) -> tuple[int, bool, int | None]:
    from airsql.backends.bigquery import (  # noqa: PLC0415
        _add_bq_columns,
        _bq_named_insert_source,
        _q,
    )

    bq_mod = _bq('cross_connection_write')
    mode = req.mode
    if (
        plan.existed
        and plan.diff is not None
        and plan.diff.columns_to_add
        and not _is_full_replace(mode)
        and (not isinstance(mode, modes.Merge) or total_rows > 0)
    ):
        overrides = req.contract.type_overrides if req.contract is not None else None
        _add_bq_columns(plan.cl, plan.tid, plan.diff.columns_to_add, overrides)
    if isinstance(mode, modes.Merge):
        loaded, nb = _publish_bq_merge(plan, req, mode, total_rows)
        return loaded, False, nb
    if _is_full_replace(mode):
        nb = _copy_bq_stage_to_target(bq_mod, plan, write_disposition='WRITE_TRUNCATE')
        return total_rows, not plan.existed, nb
    if isinstance(mode, modes.FailIfExists):
        nb = _copy_bq_stage_to_target(bq_mod, plan, write_disposition='WRITE_EMPTY')
        return total_rows, True, nb
    if not plan.existed:
        if not stage_created:
            return 0, False, None
        nb = _copy_bq_stage_to_target(bq_mod, plan, write_disposition='WRITE_EMPTY')
        return total_rows, True, nb
    return _publish_bq_existing(plan, req, total_rows, _bq_named_insert_source, _q)


def _publish_bq_existing(
    plan: _BqPlan,
    req: _WriteRequest,
    total_rows: int,
    named_insert_fn: Callable[..., str],
    q_fn: Callable[[str], str],
) -> tuple[int, bool, int | None]:
    mode = req.mode
    cast_cols = plan.diff.cast_columns if plan.diff is not None else {}
    if isinstance(mode, modes.Replace) and mode.truncate:
        if total_rows == 0:
            nb = _run_bq_sql(req.dst_backend, plan, f'TRUNCATE TABLE {q_fn(plan.tid)}')
            return 0, False, nb
        ins_src = named_insert_fn(q_fn(plan.stage_tid), plan.ins_cols, cast_cols)
        tx = (
            f'BEGIN TRANSACTION;\n'
            f'DELETE FROM {q_fn(plan.tid)} WHERE TRUE;\n'
            f'INSERT INTO {q_fn(plan.tid)} {ins_src};\n'
            f'COMMIT TRANSACTION;'
        )
        nb = _run_bq_sql(req.dst_backend, plan, tx)
        return total_rows, False, nb
    if isinstance(mode, modes.DeleteInsert):
        if total_rows == 0:
            stmt = f'DELETE FROM {q_fn(plan.tid)} WHERE {mode.where}'  # noqa: S608
            return 0, False, _run_bq_sql(req.dst_backend, plan, stmt)
        ins_src = named_insert_fn(q_fn(plan.stage_tid), plan.ins_cols, cast_cols)
        nb, _ = req.dst_backend._delete_insert_tx(
            plan.cl, plan.tid, mode.where, ins_src, plan.loc
        )
        return total_rows, False, nb
    if total_rows == 0:
        return 0, False, None
    ins_src = named_insert_fn(q_fn(plan.stage_tid), plan.ins_cols, cast_cols)
    nb = _run_bq_sql(req.dst_backend, plan, f'INSERT INTO {q_fn(plan.tid)} {ins_src}')
    return total_rows, False, nb


def _execute_bq_target(req: _WriteRequest) -> modes.OperationSummary:
    if _is_reader_safe(req.mode):
        raise ValueError('reader_safe replace is not supported for BigQuery targets')
    pa = _pa('cross_connection_write')
    cl, tid, loc = req.dst_backend._ctx(req.target)
    preflight = _bq_target_schema(cl, tid)
    existed, _, existing_schema = preflight
    if isinstance(req.mode, modes.FailIfExists) and existed:
        raise ValueError(f'Table {req.target} already exists')
    if isinstance(req.mode, modes.Merge) and not existed:
        raise ValueError(f'Target table {req.target} does not exist for Merge')
    if isinstance(req.mode, modes.Merge) and _RESERVED_SEQ_COL in {
        c.lower() for c in existing_schema
    }:
        raise ValueError(
            f'Reserved column {_RESERVED_SEQ_COL!r} collides with target table '
            f'{req.target}'
        )
    stats: dict[str, int | None] = {'bytes_processed': None}
    batches = _iter_source_batches(
        req.src_backend,
        req.sql,
        batch_size=req.options.batch_size,
        params=req.params,
        stats=stats,
    )
    with contextlib.closing(batches):
        arrow_schema, first_batch = next(batches)
        plan = _build_bq_plan(req, cl, tid, loc, arrow_schema, first_batch, preflight)
        try:
            total_rows, stage_created = _stage_bq_batches(
                pa, plan, first_batch, batches, req
            )
            first_batch = None
            loaded_rows, created, publish_bytes = _publish_bq_stage(
                plan, req, total_rows, stage_created=stage_created
            )
        finally:
            _delete_bq_stage_quietly(cl, plan.stage_tid, req.log)
    if created and req.on_table_created is not None:
        req.on_table_created()
    bytes_total = _sum_bytes(stats['bytes_processed'], publish_bytes)
    return modes.OperationSummary(
        operation_type=_op_name(req.mode),
        rows_extracted=total_rows,
        rows_loaded=loaded_rows,
        rows_skipped=0,
        duration_seconds=time.monotonic() - req.t0,
        file_size_mb=None,
        format_used='arrow',
        validation_warnings=plan.warnings,
        bytes_processed=bytes_total,
    )


def _sum_bytes(a: int | None, b: int | None) -> int | None:
    if a is None and b is None:
        return None
    return (a or 0) + (b or 0)


# ---------------------------------------------------------------------------
# Entry point
# ---------------------------------------------------------------------------


def execute_cross_connection_write(  # noqa: PLR0913
    src_backend: Backend,
    dst_backend: Backend,
    sql: str,
    target: Table,
    mode: modes.WriteMode,
    *,
    options: CrossConnWriteOptions,
    params: Mapping[str, Any] | None = None,
    on_table_created: Callable[[], None] | None = None,
    log: object = None,
) -> modes.OperationSummary:
    """Execute a bounded, staged cross-connection streaming write."""
    t0 = time.monotonic()
    _check_supported_mode(mode)
    if options.dry_run:
        return modes.OperationSummary(
            _op_name(mode),
            0,
            0,
            0,
            time.monotonic() - t0,
            None,
            'arrow',
            dry_run=True,
        )
    contract = (
        options.schema_contract
        if options.schema_contract is not None
        else target.schema_contract
    )
    req = _WriteRequest(
        src_backend=src_backend,
        dst_backend=dst_backend,
        sql=sql,
        target=target,
        mode=mode,
        options=options,
        params=params,
        on_table_created=on_table_created,
        log=log,
        t0=t0,
        contract=contract,
        load_ts=_resolve_load_ts(options.timestamp_column),
    )
    dst_dialect = getattr(dst_backend, 'dialect', None)
    if dst_dialect == 'postgres':
        return _execute_pg_target(req)
    if dst_dialect == 'bigquery':
        return _execute_bq_target(req)
    raise ValueError(f'Unsupported target backend dialect: {dst_dialect!r}')
