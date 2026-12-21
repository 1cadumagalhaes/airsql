"""Backend protocol, resolution, and shared DataFrame utilities."""

from collections.abc import Callable, Mapping, Sequence
from importlib import import_module
from typing import TYPE_CHECKING, Any, Literal, Protocol

from airflow.sdk import get_current_context
from airflow.sdk.bases.hook import BaseHook

from airsql._extras import require_module
from airsql.modes import DEFAULT_AUDIT_EXCLUDE_COLS, OperationSummary, WriteMode

if TYPE_CHECKING:
    import pandas as pd

    from airsql.table import Table

try:
    from airflow.sdk.exceptions import AirflowException
except ImportError:
    _ERR: tuple[type[Exception], ...] = (RuntimeError, OSError, LookupError)
else:
    _ERR = (AirflowException, RuntimeError, OSError, LookupError)

type _P = Mapping[str, Any] | None
type _S = OperationSummary
type _DF = 'pd.DataFrame'
type _T = 'Table'
_BQ = frozenset({'google_cloud_platform', 'gcpbigquery', 'bigquery'})
_PG = frozenset({'postgres', 'postgresql'})
_TRINO = frozenset({'trino'})
_DUCKDB = frozenset({'duckdb'})
_TS = ('updated_at', 'atualizado_em')


class Backend(Protocol):
    """Protocol implemented by SQL execution and storage backends."""

    dialect: Literal['postgres', 'bigquery', 'trino', 'duckdb']

    def read_dataframe(self, sql: str, *, params: _P = None) -> _DF: ...
    def read_records(
        self, sql: str, *, params: _P = None, as_dict: bool = True
    ) -> list[dict[str, Any]] | list[tuple[Any, ...]]: ...
    def read_scalar(self, sql: str, *, params: _P = None) -> object: ...
    def execute_ddl(
        self, sql: str, *, dry_run: bool = False, params: _P = None
    ) -> _S: ...
    def execute_sql_to_table(
        self,
        sql: str,
        target: _T,
        mode: WriteMode,
        *,
        dry_run: bool = False,
        timestamp_column: str | None = None,
        params: _P = None,
        on_table_created: Callable[[], None] | None = None,
    ) -> _S: ...
    def write_dataframe(
        self,
        df: _DF,
        target: _T,
        mode: WriteMode,
        *,
        dry_run: bool = False,
        timestamp_column: str | None = None,
        on_table_created: Callable[[], None] | None = None,
    ) -> _S: ...
    def drop_table(self, target: _T) -> None: ...
    def table_exists(self, table: _T) -> bool: ...
    def get_table_schema(self, target: _T) -> dict[str, str]: ...


def resolve_backend(  # noqa: PLR0913
    conn_id: str,
    *,
    location: str | None = None,
    lock_timeout: int | str | None = None,
    statement_timeout: int | str | None = None,
    job_timeout_ms: int | None = None,
    priority: Literal['INTERACTIVE', 'BATCH'] | None = None,
    maximum_bytes_billed: int | None = None,
    catalog: str | None = None,
    schema: str | None = None,
    duckdb_policy: Any = None,  # noqa: ANN401
    local_file_sources: Sequence[Any] = (),
) -> Backend:
    """Resolve the appropriate backend instance for an Airflow connection ID."""
    try:
        ct = (BaseHook.get_connection(conn_id).conn_type or '').lower()
    except _ERR as exc:
        raise ValueError(f"Failed to get connection '{conn_id}': {exc}.") from exc
    if ct in _BQ:
        require_module(
            'airflow.providers.google.cloud.hooks.bigquery',
            extra='bigquery',
            package='apache-airflow-providers-google',
            feature='BigQuery backend',
        )
        require_module(
            'google.cloud.bigquery',
            extra='bigquery',
            package='google-cloud-bigquery',
            feature='BigQuery backend',
        )
        mod = import_module('airsql.backends.bigquery')
        return mod.BigQueryBackend(
            conn_id,
            location=location,
            job_timeout_ms=job_timeout_ms,
            priority=priority,
            maximum_bytes_billed=maximum_bytes_billed,
        )
    if ct in _PG:
        require_module(
            'airflow.providers.postgres.hooks.postgres',
            extra='postgres',
            package='apache-airflow-providers-postgres',
            feature='PostgreSQL backend',
        )
        require_module(
            'psycopg',
            extra='postgres',
            package='psycopg',
            feature='PostgreSQL backend',
        )
        mod = import_module('airsql.backends.postgres')
        return mod.PostgresBackend(
            conn_id, lock_timeout=lock_timeout, statement_timeout=statement_timeout
        )
    if ct in _TRINO:
        require_module(
            'airflow.providers.trino.hooks.trino',
            extra='trino',
            package='apache-airflow-providers-trino',
            feature='Trino backend',
        )
        require_module(
            'trino',
            extra='trino',
            package='trino',
            feature='Trino backend',
        )
        mod = import_module('airsql.backends.trino')
        return mod.TrinoBackend(conn_id, catalog=catalog, schema=schema)
    if ct in _DUCKDB:
        require_module(
            'duckdb',
            extra='duckdb',
            package='duckdb',
            feature='DuckDB backend',
        )
        mod = import_module('airsql.backends.duckdb')
        return mod.DuckDBBackend(
            conn_id, policy=duckdb_policy, file_sources=local_file_sources
        )
    raise ValueError(
        f"Unsupported connection type '{ct or 'unknown'}' for '{conn_id}'."
    )


def normalize_dataframe_dtypes(df: _DF) -> _DF:
    """Convert Arrow/dbdate/dbtime column dtypes into standard pandas/NumPy dtypes."""
    pd = require_module(
        'pandas', extra='dataframe', feature='normalize_dataframe_dtypes'
    )
    pa = require_module(
        'pyarrow', extra='dataframe', feature='normalize_dataframe_dtypes'
    )

    t = pa.types
    dmap: tuple[tuple[Callable[[pa.DataType], bool], str], ...] = (
        (t.is_timestamp, 'datetime64[ns]'),
        (t.is_integer, 'Int64'),
        (t.is_floating, 'Float64'),
        (t.is_boolean, 'boolean'),
        (t.is_string, 'string'),
    )
    for col in df.columns:
        dt = df[col].dtype
        if str(dt) in {'dbdate', 'dbtime'}:
            df[col] = df[col].astype('object')
        elif isinstance(dt, pd.ArrowDtype):
            at = dt.pyarrow_dtype
            if t.is_date(at):
                df[col] = df[col].astype('datetime64[ns]').dt.date.astype('object')
            else:
                df[col] = df[col].astype(
                    next((k for p, k in dmap if p(at)), dt.numpy_dtype)
                )
    return df


def _resolve_ts_col(
    schema: Mapping[str, str], df: _DF, ts_col: str | None
) -> str | None:
    cands = ([ts_col] if ts_col else []) + list(_TS)
    smap = {c.lower(): c for c in schema}
    for cand in cands:
        if (hit := smap.get(cand.lower())) is not None:
            return hit
    if ts_col and not schema and ts_col not in df.columns:
        return ts_col
    return None


def apply_automatic_timestamps(
    backend: Backend,
    df: _DF,
    target: _T,
    timestamp_column: str | None = None,
    *,
    schema: Mapping[str, str] | None = None,
) -> _DF:
    """Populate automatic timestamp column when inside a task or explicitly set."""
    pd = require_module(
        'pandas', extra='dataframe', feature='apply_automatic_timestamps'
    )

    if timestamp_column is None:
        try:
            get_current_context()
        except (RuntimeError, ImportError):
            return df
    if schema is None:
        try:
            schema = backend.get_table_schema(target)
        except (*_ERR, ValueError):
            return df
    if (col := _resolve_ts_col(schema, df, timestamp_column)) is None:
        return df
    out = df.copy()
    out[col] = pd.Timestamp.now()
    return out


def _missing_cols(cols: tuple[str, ...], pool: list[str], label: str) -> None:
    pool_set = set(pool)
    if miss := [c for c in cols if c not in pool_set]:
        raise ValueError(f'Update columns not found in {label}: {miss}')


def resolve_update_columns(
    source_cols: list[str],
    target_cols: list[str],
    conflict_columns: tuple[str, ...],
    update_columns: tuple[str, ...] | None,
) -> list[str]:
    """Resolve and validate merge update columns."""
    if update_columns is None:
        excl = set(conflict_columns) | DEFAULT_AUDIT_EXCLUDE_COLS
        tgt_set = set(target_cols)
        return [c for c in source_cols if c in tgt_set and c not in excl]
    _missing_cols(update_columns, source_cols, 'source')
    if target_cols:
        _missing_cols(update_columns, target_cols, 'target table')
    return list(update_columns)


def validate_matched_columns(
    source_cols: list[str],
    target_cols: list[str],
    *,
    is_empty: bool = False,
    target_label: object = '',
) -> list[str]:
    """Return matched projection and fail when source has no common target columns."""
    if not target_cols:
        return list(source_cols)
    tgt_set = set(target_cols)
    common = [c for c in source_cols if c in tgt_set]
    if (not is_empty or source_cols) and not common:
        raise ValueError(
            f'No incoming columns match target table {target_label}'.rstrip()
        )
    return common


def validate_merge_columns(
    source_cols: list[str],
    target_cols: list[str],
    conflict_columns: tuple[str, ...],
    update_columns: tuple[str, ...] | None,
    *,
    is_empty: bool = False,
    target_label: object = '',
) -> tuple[list[str], list[str]]:
    """Validate common, conflict, and update columns before destructive DML."""
    if not conflict_columns:
        raise ValueError('conflict_columns must not be empty')
    common = validate_matched_columns(
        source_cols, target_cols, is_empty=is_empty, target_label=target_label
    )
    src_set = set(source_cols)
    if miss_src := [c for c in conflict_columns if c not in src_set]:
        raise ValueError(f'Conflict columns not found in source DataFrame: {miss_src}')
    if target_cols:
        tgt_set = set(target_cols)
        if miss_tgt := [c for c in conflict_columns if c not in tgt_set]:
            raise ValueError(f'Conflict columns not found in target table: {miss_tgt}')
    upd = resolve_update_columns(
        common if target_cols else source_cols,
        target_cols,
        conflict_columns,
        update_columns,
    )
    return common, upd
