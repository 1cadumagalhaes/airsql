"""Airflow operators for the AirSQL framework."""

import inspect
import logging
import os
import time
from collections.abc import Callable, Collection, Iterable, Mapping, Sequence
from dataclasses import replace
from pathlib import Path
from typing import TYPE_CHECKING, Any, ClassVar, Literal, Protocol, cast
from uuid import uuid4

from airflow.providers.common.sql.operators.sql import (
    SQLCheckOperator as BaseSQLCheckOperator,
)
from airflow.sdk import Asset, BaseOperator
from airflow.sdk.bases.hook import BaseHook
from airflow.sdk.definitions._internal.types import SET_DURING_EXECUTION

from airsql import modes
from airsql._extras import require_module
from airsql._lineage import build_openlineage_facets
from airsql.backends import Backend, resolve_backend
from airsql.definition import (
    CallableSQL,
    ExecutionPolicy,
    OperationKind,
    SQLFileSource,
    SQLProvider,
    SQLTransformationDefinition,
    StaticSQL,
    StaticSQLInspection,
    collect_table_inputs,
    extract_parameter_names,
    resolve_file_sql,
)
from airsql.file import File, render_sql_template
from airsql.table import Table

if TYPE_CHECKING:
    import pandas as pd
    from airflow.sdk import Context

try:
    from airflow.sdk.exceptions import AirflowException
except ImportError:
    _CONN_ERRORS: tuple[type[Exception], ...] = (RuntimeError, OSError, LookupError)
else:
    _ERR_CLS = AirflowException
    _CONN_ERRORS = (_ERR_CLS, RuntimeError, OSError, LookupError)

_BQ_CONN_TYPES = frozenset({'google_cloud_platform', 'gcpbigquery', 'bigquery'})
_PG_CONN_TYPES = frozenset({'postgres', 'postgresql'})
_logger = logging.getLogger(__name__)

AIRFLOW_OPERATOR_KWARGS: frozenset[str] = frozenset(
    inspect.signature(BaseOperator.__init__).parameters
) - {'self', 'args', 'kwargs'}
_IF_EXISTS_MODES: dict[str, modes.WriteMode] = {
    'append': modes.Append(),
    'replace': modes.Replace(truncate=False),
    'truncate': modes.Replace(truncate=True),
    'fail': modes.FailIfExists(),
}


class _RenderedTemplate(Protocol):
    def render(self, context: dict[str, Any], /) -> str: ...


class _WarnLogger(Protocol):
    def warning(self, msg: str, /, *args: object, exc_info: bool = False) -> None: ...


def split_operator_kwargs(
    extra: Mapping[str, Any],
) -> tuple[dict[str, Any], dict[str, Any]]:
    """Split Airflow BaseOperator kwargs from AirSQL dynamic_params."""
    op_kw, dyn = {}, {}
    for k, v in extra.items():
        (op_kw if k in AIRFLOW_OPERATOR_KWARGS else dyn)[k] = v
    return op_kw, dyn


def _sanitize_template_values(value: object) -> object:
    if isinstance(value, dict):
        return {k: _sanitize_template_values(v) for k, v in value.items()}
    if isinstance(value, list):
        return [_sanitize_template_values(i) for i in value]
    return None if isinstance(value, str) and value in {'None', 'null', ''} else value


def _make_renderer(
    op: object,
    ctx: Mapping[str, Any],
    jenv: object,
) -> Callable[[str], str]:
    target_env = jenv
    if target_env is None:
        has_dag = getattr(op, 'has_dag', None)
        get_env = getattr(op, 'get_template_env', None)
        if callable(has_dag) and has_dag() and callable(get_env):
            target_env = get_env()
    if target_env is not None:
        from_string = getattr(target_env, 'from_string', None)
        if callable(from_string):
            raw_ctx = dict(ctx)
            return lambda val: cast('_RenderedTemplate', from_string(val)).render(
                raw_ctx
            )
    return lambda val: render_sql_template(val, ctx)


def _rv(val: object, render_fn: Callable[[str], str]) -> object:
    if isinstance(val, str):
        return render_fn(val)
    if isinstance(val, dict):
        return {k: _rv(v, render_fn) for k, v in val.items()}
    if isinstance(val, list):
        return [_rv(i, render_fn) for i in val]
    return tuple(_rv(i, render_fn) for i in val) if isinstance(val, tuple) else val


def _sync_delete_where(
    op: 'SQLDeleteInsertOperator', render_fn: Callable[[str], str]
) -> None:
    op.delete_where = cast('str', _rv(op.delete_where, render_fn))
    if isinstance(op.mode, modes.DeleteInsert):
        op.mode = replace(op.mode, where=op.delete_where)


def _sync_merge_where(
    op: 'SQLMergeOperator | DataFrameMergeOperator', render_fn: Callable[[str], str]
) -> None:
    if op.update_where is not None:
        op.update_where = cast('str', _rv(op.update_where, render_fn))
    if isinstance(op.mode, modes.Merge) and op.mode.update_where is not None:
        uw = (
            op.update_where
            if op.update_where is not None
            else cast('str', _rv(op.mode.update_where, render_fn))
        )
        op.mode = replace(op.mode, update_where=uw)


def _render_where_and_mode(op: object, render_fn: Callable[[str], str]) -> None:
    if isinstance(op, SQLDeleteInsertOperator):
        _sync_delete_where(op, render_fn)
    elif isinstance(op, (SQLMergeOperator, DataFrameMergeOperator)):
        _sync_merge_where(op, render_fn)
    elif isinstance(op, SQLToTableOperator):
        if isinstance(op.mode, modes.DeleteInsert):
            op.mode = replace(op.mode, where=cast('str', _rv(op.mode.where, render_fn)))
        elif isinstance(op.mode, modes.Merge) and op.mode.update_where is not None:
            op.mode = replace(
                op.mode,
                update_where=cast('str', _rv(op.mode.update_where, render_fn)),
            )


def _render_check_fields(
    op: 'SQLCheckOperator', render_fn: Callable[[str], str]
) -> None:
    if op.conn_id is not None:
        op.conn_id = cast('str', _rv(op.conn_id, render_fn))
    if op.database is not None:
        op.database = cast('str', _rv(op.database, render_fn))
    if op.hook_params is not None:
        op.hook_params = cast('dict[str, Any]', _rv(op.hook_params, render_fn))
    if op.query_params is not None:
        op.parameters = op.query_params
    elif op.parameters is not None:
        op.parameters = cast(
            'Iterable[Any] | Mapping[str, Any] | None', _rv(op.parameters, render_fn)
        )


def _resolve_exec_sql(
    op: 'BaseSQLOperator | SQLCheckOperator', context: 'Context'
) -> None:
    if op.sql is SET_DURING_EXECUTION:
        op.render_template_fields(cast('Mapping[str, Any]', context))
    if op.sql is SET_DURING_EXECUTION:
        raise ValueError(
            f'SQL definition could not be resolved for {type(op).__name__}.'
        )


def _render_sql(
    op: 'BaseSQLOperator | SQLCheckOperator',
    ctx: Mapping[str, Any],
    jenv: object = None,
    *,
    extra_vars: Mapping[str, Any] | None = None,
    skip_sql: bool = False,
) -> None:
    base_render_fn = _make_renderer(op, ctx, jenv)
    rv = _rv(getattr(op, 'template_vars', {}) or {}, base_render_fn)
    svars = cast('dict[str, Any]', _sanitize_template_values(rv))
    op.template_vars = svars
    rctx = dict(ctx)
    if 'params' in rctx:
        rctx['params'] = _sanitize_template_values(rctx['params'])
    rctx.update(svars)
    if extra_vars:
        rctx.update(extra_vars)
    render_fn = _make_renderer(op, rctx, jenv)
    if not skip_sql:
        provider = op.definition.provider
        if op.sql is SET_DURING_EXECUTION and isinstance(provider, SQLFileSource):
            raw_sql = resolve_file_sql(provider, render_fn=render_fn if ctx else None)
            op.sql = cast('str', _rv(raw_sql, render_fn))
        elif op.sql is not SET_DURING_EXECUTION:
            op.sql = cast('str', _rv(op.sql, render_fn))
    if op.query_params is not None:
        op.query_params = cast('dict[str, Any]', _rv(op.query_params, render_fn))
    _render_where_and_mode(op, render_fn)
    if isinstance(op, SQLCheckOperator):
        _render_check_fields(op, render_fn)


def _resolve_exec_temp(
    backend: Backend, target: Table, *, dry_run: bool
) -> tuple[Table, bool, bool]:
    is_temp = target.temporary and not dry_run and target.temporary_mode != 'session'
    if not is_temp:
        return target, False, False
    is_bq = (
        getattr(backend, 'dialect', None) == 'bigquery'
        or target.resolve_dialect() == 'bigquery'
    )
    exec_target = (
        target.model_copy(
            update={'table_name': f'{target.table_name}__airsql_tmp_{uuid4().hex[:12]}'}
        )
        if is_bq
        else target
    )
    return exec_target, True, backend.table_exists(exec_target)


def _safe_drop_temp(
    log: _WarnLogger,
    backend: Backend,
    target: Table,
    *,
    dry_run: bool,
    created_by_us: bool,
    existed_before: bool = False,
) -> None:
    if not (
        created_by_us
        and not existed_before
        and target.temporary
        and not dry_run
        and target.temporary_mode != 'session'
    ):
        return
    try:
        backend.drop_table(target)
    except Exception as exc:
        log.warning('Failed to drop temporary table %s: %s', target, exc, exc_info=True)


def _resolve_xcom(val: object, context: 'Context') -> Any:  # noqa: ANN401
    if not isinstance(val, os.PathLike) and callable(
        resolve := getattr(val, 'resolve', None)
    ):
        return resolve(context)
    if isinstance(val, tuple):
        return tuple(_resolve_xcom(v, context) for v in val)
    if isinstance(val, list):
        return [_resolve_xcom(v, context) for v in val]
    if isinstance(val, dict):
        return {k: _resolve_xcom(v, context) for k, v in val.items()}
    return val


def _attach_dyn(
    inst: object, extra: Mapping[str, Any], dyn: Mapping[str, Any] | None
) -> dict[str, Any]:
    merged = {**extra, **(dyn or {})}
    for k, v in merged.items():
        if not hasattr(inst, k):
            setattr(inst, k, v)
    return merged


def _walk_tables(val: object, out: list[Table]) -> None:
    if isinstance(val, Table):
        out.append(val)
    elif isinstance(val, Mapping):
        for k, v in val.items():
            if k != 'output_table':
                _walk_tables(v, out)
    elif isinstance(val, (list, tuple, set)):
        for item in val:
            _walk_tables(item, out)


def _detect_sql_caller_dir() -> str | None:
    frame = inspect.currentframe()
    caller = frame
    try:
        while caller is not None:
            caller = caller.f_back
            if caller is not None:
                path = Path(caller.f_code.co_filename)
                if path.name not in {'operators.py', 'definition.py'}:
                    return str(path.resolve().parent)
    finally:
        del frame, caller
    return None


def _init_sql_source(
    sql: 'str | File | Any | None',  # noqa: ANN401
    sql_file: str | Path | None,
    sql_search_dirs: Sequence[str | Path],
    sql_caller_dir: str | Path | None,
    provider: SQLProvider | None,
    template_vars: Mapping[str, Any] | None,
) -> tuple[Any, SQLProvider, dict[str, Any]]:
    tv_copy = dict(template_vars) if template_vars else {}
    if provider is not None:
        return SET_DURING_EXECUTION, provider, tv_copy
    if sql is not None and sql_file is not None:
        raise ValueError('Provide either sql or sql_file, not both.')
    if sql is None and sql_file is None:
        raise ValueError('Either sql or sql_file must be provided.')
    if isinstance(sql, File):
        merged_tv = {**sql.variables, **tv_copy}
        base_path = str(sql.base_path) if sql.base_path is not None else None
        caller_dir = str(sql._caller_dir) if sql._caller_dir is not None else None
        source = SQLFileSource(
            file_path=str(sql.file_path),
            base_path=base_path,
            caller_dir=caller_dir,
            append_sql_suffix=False,
        )
        return SET_DURING_EXECUTION, source, merged_tv
    if sql_file is not None:
        cdir = (
            str(sql_caller_dir)
            if sql_caller_dir is not None
            else _detect_sql_caller_dir()
        )
        source = SQLFileSource(
            file_path=str(sql_file),
            caller_dir=cdir,
            search_dirs=tuple(str(entry) for entry in sql_search_dirs),
            append_sql_suffix=True,
        )
        return SET_DURING_EXECUTION, source, tv_copy
    if sql is SET_DURING_EXECUTION:
        return SET_DURING_EXECUTION, CallableSQL(callable_name='unknown'), tv_copy
    return sql, StaticSQL(sql=cast('str', sql)), tv_copy


def _resolve_inputs(
    value: object,
    context: Mapping[str, Any],
    render_fn: Callable[[str], str] | None,
) -> Any:  # noqa: ANN401
    if not isinstance(value, os.PathLike) and callable(
        resolve := getattr(value, 'resolve', None)
    ):
        return resolve(context)
    if isinstance(value, str):
        return render_fn(value) if render_fn is not None else value
    if isinstance(value, dict):
        return {
            key: _resolve_inputs(item, context, render_fn)
            for key, item in value.items()
        }
    if isinstance(value, list):
        return [_resolve_inputs(item, context, render_fn) for item in value]
    if isinstance(value, tuple):
        return tuple(_resolve_inputs(item, context, render_fn) for item in value)
    return value


def _build_transformation_definition(
    *,
    operation: OperationKind,
    provider: SQLProvider,
    source_conn: str | None,
    source_table: Table | Sequence[Table] | None,
    template_vars: Mapping[str, Any],
    dynamic_params: Mapping[str, Any],
    extra_input_containers: tuple[object, ...],
    query_params: Mapping[str, Any] | None,
    parameters: object = None,
    output: Table | None = None,
    write_mode: modes.WriteMode | None = None,
    policy: ExecutionPolicy,
    timestamp_column: str | None = None,
    as_dict: bool = True,
) -> SQLTransformationDefinition:
    inputs = collect_table_inputs(
        source_table,
        template_vars,
        dynamic_params,
        *extra_input_containers,
    )
    return SQLTransformationDefinition(
        operation=operation,
        provider=provider,
        source_conn=source_conn,
        inputs=inputs,
        output=output,
        write_mode=write_mode,
        policy=policy,
        timestamp_column=timestamp_column,
        as_dict=as_dict,
        parameter_names=extract_parameter_names(query_params, parameters),
    )


def collect_inlet_assets(
    source_table: Table | Sequence[Table] | None = None,
    *containers: object,
) -> list[Asset]:
    """Collect unique Asset inlets from source_table and template/dynamic args."""
    tables: list[Table] = []
    _walk_tables(source_table, tables)
    for container in containers:
        _walk_tables(container, tables)
    seen: set[str] = set()
    assets: list[Asset] = []
    for tbl in tables:
        asset = tbl.as_asset()
        if asset.uri not in seen:
            seen.add(asset.uri)
            assets.append(asset)
    return assets


def _source_table_location(
    source_table: Table | Sequence[Table] | None,
) -> str | None:
    if source_table is None:
        return None
    if isinstance(source_table, Table):
        return source_table.location
    locs = {t.location for t in source_table if t.location is not None}
    if len(locs) > 1:
        _logger.warning(
            'Conflicting source_table locations %s; falling back to connection/default location',
            sorted(locs),
        )
        return None
    return next(iter(locs)) if len(locs) == 1 else None


def _check_conn_dialect(
    conn_id: str | None,
) -> Literal['bigquery', 'postgres'] | None:
    if not conn_id:
        return None
    try:
        ct = (BaseHook.get_connection(conn_id).conn_type or '').lower()
    except _CONN_ERRORS:
        return None
    if ct in _BQ_CONN_TYPES:
        return 'bigquery'
    if ct in _PG_CONN_TYPES:
        return 'postgres'
    return None


def _merge_attrs(
    inst: 'SQLMergeOperator | DataFrameMergeOperator',
    cols: Sequence[str],
    upd: Sequence[str] | None,
    pre: bool,
    where: str | None,
) -> modes.Merge:
    inst.conflict_columns = list(cols)
    inst.update_columns = list(upd) if upd is not None else None
    inst.pre_truncate = pre
    inst.update_where = where
    return modes.Merge(tuple(cols), tuple(upd) if upd is not None else None, pre, where)


class BaseSQLOperator(BaseOperator):
    """Base Airflow operator for SQL execution and Jinja template rendering."""

    template_fields: Collection[str] = ('sql', 'template_vars', 'query_params')
    template_ext: Sequence[str] = ('.sql',)
    template_fields_renderers: ClassVar[dict[str, str]] = {'sql': 'sql'}
    _operation_kind: ClassVar[OperationKind] = 'write'

    def __init__(
        self,
        sql: 'str | File | Any | None' = None,  # noqa: ANN401
        source_conn: str | None = None,
        source_table: Table | Sequence[Table] | None = None,
        template_vars: dict[str, Any] | None = None,
        dynamic_params: dict[str, Any] | None = None,
        query_params: Mapping[str, Any] | None = None,
        location: str | None = None,
        lock_timeout: int | str | None = None,
        statement_timeout: int | str | None = None,
        job_timeout_ms: int | None = None,
        priority: Literal['INTERACTIVE', 'BATCH'] | str | None = None,
        maximum_bytes_billed: int | None = None,
        *,
        sql_file: str | Path | None = None,
        sql_search_dirs: Sequence[str | Path] = (),
        sql_caller_dir: str | Path | None = None,
        _sql_provider: SQLProvider | None = None,
        _extra_input_containers: tuple[object, ...] = (),
        **kwargs: Any,  # noqa: ANN401
    ) -> None:
        resolved_sql, provider, tv_copy = _init_sql_source(
            sql,
            sql_file,
            tuple(sql_search_dirs),
            sql_caller_dir,
            _sql_provider,
            template_vars,
        )
        dry_leg = bool(kwargs.pop('dry_run', False))
        op_kw, extra = split_operator_kwargs(kwargs)
        extra_containers = tuple(_extra_input_containers)
        inlets = collect_inlet_assets(
            source_table, tv_copy, extra, dynamic_params, *extra_containers
        )
        if inlets:
            op_kw.setdefault('inlets', inlets)
        super().__init__(**op_kw)
        self.sql, self.source_conn, self.is_dry_run = (
            resolved_sql,
            source_conn,
            dry_leg,
        )
        self.source_table = source_table
        self.template_vars: dict[str, Any] = tv_copy
        self.query_params: dict[str, Any] | None = (
            dict(query_params) if query_params is not None else None
        )
        self.location = location
        self.lock_timeout = lock_timeout
        self.statement_timeout = statement_timeout
        self.job_timeout_ms = job_timeout_ms
        self.priority = priority
        self.maximum_bytes_billed = maximum_bytes_billed
        self.dynamic_params = _attach_dyn(self, extra, dynamic_params)
        self._sql_provider: SQLProvider = provider
        self._extra_input_containers: tuple[object, ...] = extra_containers
        self.definition = self._build_definition()

    def _build_definition(
        self,
        *,
        operation: OperationKind | None = None,
        output: Table | None = None,
        write_mode: modes.WriteMode | None = None,
        timestamp_column: str | None = None,
        as_dict: bool = True,
    ) -> SQLTransformationDefinition:
        policy = ExecutionPolicy(
            dry_run=self.is_dry_run,
            location=self.location,
            lock_timeout=self.lock_timeout,
            statement_timeout=self.statement_timeout,
            job_timeout_ms=self.job_timeout_ms,
            priority=self.priority,
            maximum_bytes_billed=self.maximum_bytes_billed,
        )
        return _build_transformation_definition(
            operation=operation if operation is not None else self._operation_kind,
            provider=self._sql_provider,
            source_conn=self.source_conn,
            source_table=self.source_table,
            template_vars=self.template_vars,
            dynamic_params=self.dynamic_params,
            extra_input_containers=self._extra_input_containers,
            query_params=self.query_params,
            output=output,
            write_mode=write_mode,
            policy=policy,
            timestamp_column=timestamp_column,
            as_dict=as_dict,
        )

    def inspect_static(self) -> StaticSQLInspection:
        """Return static inspection metadata for this operator's SQL source."""
        return self.definition.inspect_static()

    def _effective_location(self) -> str | None:
        return self.definition.effective_location()

    def _resolve_conn_backend(self, conn_id: str) -> Backend:
        eff_loc = self._effective_location()
        if (
            eff_loc is None
            and self.lock_timeout is None
            and self.statement_timeout is None
            and self.job_timeout_ms is None
            and self.priority is None
            and self.maximum_bytes_billed is None
        ):
            return resolve_backend(conn_id)
        prio = (
            cast("Literal['INTERACTIVE', 'BATCH']", self.priority)
            if self.priority is not None
            else None
        )
        return resolve_backend(
            conn_id,
            location=eff_loc,
            lock_timeout=self.lock_timeout,
            statement_timeout=self.statement_timeout,
            job_timeout_ms=self.job_timeout_ms,
            priority=prio,
            maximum_bytes_billed=self.maximum_bytes_billed,
        )

    def render_template_fields(
        self, context: Mapping[str, Any], jinja_env: object = None
    ) -> None:
        _render_sql(self, context, jinja_env)

    def get_openlineage_facets_on_start(self) -> object:
        """Return OpenLineage facets from operator inlets and outlets."""
        return build_openlineage_facets(self.inlets or [], self.outlets or [])

    def get_openlineage_facets_on_complete(
        self, task_instance: object = None
    ) -> object:
        """Return OpenLineage facets on task completion."""
        _ = task_instance
        return build_openlineage_facets(self.inlets or [], self.outlets or [])


class SQLToTableOperator(BaseSQLOperator):
    """Unified operator executing SQL server-side or across databases into a table."""

    _operation_kind: ClassVar[OperationKind] = 'write'

    def __init__(
        self,
        sql: 'str | File | Any | None' = None,  # noqa: ANN401
        output_table: 'Table | None' = None,
        source_conn: str | None = None,
        mode: modes.WriteMode | None = None,
        dry_run_flag: bool = False,
        timestamp_column: str | None = None,
        source_table: Table | Sequence[Table] | None = None,
        template_vars: dict[str, Any] | None = None,
        dynamic_params: dict[str, Any] | None = None,
        ddl_output_table: 'Table | None' = None,
        **kwargs: Any,  # noqa: ANN401
    ) -> None:
        mode_value: modes.WriteMode = mode if mode is not None else modes.Append()
        is_ddl = isinstance(mode_value, modes.ExecuteDDL)
        operation: OperationKind
        def_output: Table | None
        if is_ddl:
            operation, def_output = 'ddl', ddl_output_table or output_table
        else:
            operation, def_output = 'write', output_table
        if def_output is not None and 'outlets' not in kwargs:
            kwargs['outlets'] = [def_output.as_asset()]
        if (
            is_ddl
            and ddl_output_table is not None
            and ddl_output_table.location is not None
            and kwargs.get('location') is None
        ):
            kwargs['location'] = ddl_output_table.location
        super().__init__(
            sql=sql,
            source_conn=source_conn,
            source_table=source_table,
            template_vars=template_vars,
            dynamic_params=dynamic_params,
            **kwargs,
        )
        stored_output = (
            None if is_ddl and ddl_output_table is not None else output_table
        )
        self.output_table, self.timestamp_column = stored_output, timestamp_column
        self.mode: modes.WriteMode = mode_value
        self.is_dry_run = dry_run_flag or self.is_dry_run
        self.ddl_output_table = ddl_output_table
        self.definition = self._build_definition(
            operation=operation,
            output=def_output,
            write_mode=self.mode,
            timestamp_column=timestamp_column,
        )

    def execute(self, context: 'Context') -> str:
        _resolve_exec_sql(self, context)
        if not self.source_conn:
            raise ValueError(f'source_conn is required for {self.__class__.__name__}.')
        src, m, dry = (
            self._resolve_conn_backend(self.source_conn),
            self.mode,
            self.is_dry_run,
        )
        if isinstance(m, modes.ExecuteDDL) and self.output_table is None:
            self.log.info(
                src.execute_ddl(
                    self.sql, dry_run=dry, params=self.query_params
                ).to_log_summary()
            )
            return 'ddl'
        if self.output_table is None:
            raise ValueError(f'output_table is required for {self.__class__.__name__}.')
        dst, ts = self.output_table, self.timestamp_column
        dst_bk = (
            src
            if self.source_conn == dst.conn_id
            else self._resolve_conn_backend(dst.conn_id)
        )
        exec_dst, is_temp, existed_before = _resolve_exec_temp(dst_bk, dst, dry_run=dry)
        created_by_us = False

        def _mark_created() -> None:
            nonlocal created_by_us
            created_by_us = True

        on_created = _mark_created if is_temp else None
        try:
            if isinstance(m, modes.ExecuteDDL) or self.source_conn == dst.conn_id:
                s = src.execute_sql_to_table(
                    self.sql,
                    exec_dst,
                    m,
                    dry_run=dry,
                    timestamp_column=ts,
                    params=self.query_params,
                    on_table_created=on_created,
                )
            elif dry:
                self.log.info('[DRY RUN] Skipping cross-DB write to %s', dst)
                return str(dst)
            else:
                df = src.read_dataframe(self.sql, params=self.query_params)
                s = dst_bk.write_dataframe(
                    df,
                    exec_dst,
                    m,
                    dry_run=False,
                    timestamp_column=ts,
                    on_table_created=on_created,
                )
            self.log.info(s.to_log_summary())
            return str(dst)
        finally:
            _safe_drop_temp(
                self.log,
                dst_bk,
                exec_dst,
                dry_run=dry,
                created_by_us=created_by_us,
                existed_before=existed_before,
            )


class SQLDataFrameOperator(BaseSQLOperator):
    """Operator executing SQL and returning a pandas DataFrame."""

    _operation_kind: ClassVar[OperationKind] = 'dataframe'

    def execute(self, context: 'Context') -> 'pd.DataFrame':
        _resolve_exec_sql(self, context)
        if not self.source_conn:
            raise ValueError(f'source_conn is required for {self.__class__.__name__}.')
        t0 = time.monotonic()
        df = self._resolve_conn_backend(self.source_conn).read_dataframe(
            self.sql, params=self.query_params
        )
        dur = time.monotonic() - t0
        s = modes.OperationSummary(
            'dataframe', len(df), duration_seconds=dur, format_used='dataframe'
        )
        self.log.info(s.to_log_summary())
        return df


class SQLRecordsOperator(BaseSQLOperator):
    """Operator executing SQL and returning list records without pandas."""

    _operation_kind: ClassVar[OperationKind] = 'records'

    def __init__(
        self,
        sql: 'str | File | Any | None' = None,  # noqa: ANN401
        source_conn: str | None = None,
        *,
        as_dict: bool = True,
        source_table: Table | Sequence[Table] | None = None,
        template_vars: dict[str, Any] | None = None,
        dynamic_params: dict[str, Any] | None = None,
        **kwargs: Any,  # noqa: ANN401
    ) -> None:
        super().__init__(
            sql=sql,
            source_conn=source_conn,
            source_table=source_table,
            template_vars=template_vars,
            dynamic_params=dynamic_params,
            **kwargs,
        )
        self.as_dict = as_dict
        self.definition = self._build_definition(as_dict=as_dict)

    def execute(
        self, context: 'Context'
    ) -> list[dict[str, Any]] | list[tuple[Any, ...]]:
        _resolve_exec_sql(self, context)
        if not self.source_conn:
            raise ValueError(f'source_conn is required for {self.__class__.__name__}.')
        t0 = time.monotonic()
        recs = self._resolve_conn_backend(self.source_conn).read_records(
            self.sql, params=self.query_params, as_dict=self.as_dict
        )
        dur = time.monotonic() - t0
        s = modes.OperationSummary(
            'records', len(recs), duration_seconds=dur, format_used='records'
        )
        self.log.info(s.to_log_summary())
        return recs


class SQLScalarOperator(BaseSQLOperator):
    """Operator executing SQL and returning a single scalar value without pandas."""

    _operation_kind: ClassVar[OperationKind] = 'scalar'

    def execute(self, context: 'Context') -> object:
        _resolve_exec_sql(self, context)
        if not self.source_conn:
            raise ValueError(f'source_conn is required for {self.__class__.__name__}.')
        t0 = time.monotonic()
        val = self._resolve_conn_backend(self.source_conn).read_scalar(
            self.sql, params=self.query_params
        )
        dur = time.monotonic() - t0
        s = modes.OperationSummary(
            'scalar',
            1 if val is not None else 0,
            duration_seconds=dur,
            format_used='scalar',
        )
        self.log.info(s.to_log_summary())
        return val


class DataFrameToTableOperator(BaseOperator):
    """Unified operator writing a pandas DataFrame to a destination table."""

    template_fields: Collection[str] = ('dataframe', 'op_args', 'op_kwargs')

    def __init__(
        self,
        dataframe: Any,  # noqa: ANN401
        output_table: 'Table',
        mode: modes.WriteMode | None = None,
        timestamp_column: str | None = None,
        dry_run_flag: bool = False,
        dynamic_params: dict[str, Any] | None = None,
        dataframe_callable: Callable[..., Any] | None = None,
        op_args: Sequence[Any] | None = None,
        op_kwargs: Mapping[str, Any] | None = None,
        **kwargs: Any,  # noqa: ANN401
    ) -> None:
        if dataframe is None and dataframe_callable is None:
            raise ValueError('Either dataframe or dataframe_callable must be provided.')
        op_kw, extra = split_operator_kwargs(kwargs)
        super().__init__(**op_kw)
        self.dataframe, self.output_table = dataframe, output_table
        self.dataframe_callable = dataframe_callable
        self.op_args: tuple[Any, ...] = tuple(op_args) if op_args is not None else ()
        self.op_kwargs: dict[str, Any] = (
            dict(op_kwargs) if op_kwargs is not None else {}
        )
        self.mode: modes.WriteMode = mode if mode is not None else modes.Append()
        self.timestamp_column, self.is_dry_run = timestamp_column, dry_run_flag
        self.dynamic_params = _attach_dyn(self, extra, dynamic_params)

    def _resolve_dataframe(self, context: 'Context') -> 'pd.DataFrame':
        pd = require_module('pandas', extra='dataframe', feature=type(self).__name__)

        if self.dataframe is not None:
            df = _resolve_xcom(self.dataframe, context)
            label = type(self).__name__
        else:
            fn = self.dataframe_callable
            if fn is None:
                raise ValueError(
                    'Either dataframe or dataframe_callable must be provided.'
                )
            args = _resolve_xcom(self.op_args, context)
            kwargs = _resolve_xcom(self.op_kwargs, context)
            df = fn(*args, **kwargs)
            label = getattr(fn, '__name__', type(self).__name__)
        if not isinstance(df, pd.DataFrame):
            raise TypeError(
                f'{label} must return a pandas DataFrame or provide dataframe='
            )
        return df

    def execute(self, context: 'Context') -> str:
        df = self._resolve_dataframe(context)
        out, bk = self.output_table, resolve_backend(self.output_table.conn_id)
        ts, dry = self.timestamp_column, self.is_dry_run
        exec_out, is_temp, existed_before = _resolve_exec_temp(bk, out, dry_run=dry)
        created_by_us = False

        def _mark_created() -> None:
            nonlocal created_by_us
            created_by_us = True

        on_created = _mark_created if is_temp else None
        try:
            s = bk.write_dataframe(
                df,
                exec_out,
                self.mode,
                dry_run=dry,
                timestamp_column=ts,
                on_table_created=on_created,
            )
            self.log.info(s.to_log_summary())
            return str(out)
        finally:
            _safe_drop_temp(
                self.log,
                bk,
                exec_out,
                dry_run=dry,
                created_by_us=created_by_us,
                existed_before=existed_before,
            )


class SQLCheckOperator(BaseSQLCheckOperator):
    """Wrapper around Airflow SQLCheckOperator with AirSQL Jinja rendering."""

    template_fields: Sequence[str] = (
        'sql',
        'conn_id',
        'database',
        'hook_params',
        'parameters',
        'template_vars',
        'query_params',
    )
    _operation_kind: ClassVar[OperationKind] = 'check'

    def __init__(
        self,
        sql: 'str | File | Any | None' = None,  # noqa: ANN401
        source_conn: str | None = None,
        source_table: Table | Sequence[Table] | None = None,
        template_vars: dict[str, Any] | None = None,
        dynamic_params: dict[str, Any] | None = None,
        query_params: Mapping[str, Any] | None = None,
        retries: int = 1,
        location: str | None = None,
        lock_timeout: int | str | None = None,
        statement_timeout: int | str | None = None,
        job_timeout_ms: int | None = None,
        priority: Literal['INTERACTIVE', 'BATCH'] | str | None = None,
        maximum_bytes_billed: int | None = None,
        *,
        sql_file: str | Path | None = None,
        sql_search_dirs: Sequence[str | Path] = (),
        sql_caller_dir: str | Path | None = None,
        _sql_provider: SQLProvider | None = None,
        _extra_input_containers: tuple[object, ...] = (),
        **kwargs: Any,  # noqa: ANN401
    ) -> None:
        resolved_sql, provider, tv_copy = _init_sql_source(
            sql,
            sql_file,
            tuple(sql_search_dirs),
            sql_caller_dir,
            _sql_provider,
            template_vars,
        )
        if source_conn and 'conn_id' not in kwargs:
            kwargs['conn_id'] = source_conn
        if query_params is not None and 'parameters' not in kwargs:
            kwargs['parameters'] = dict(query_params)
        kwargs.setdefault('retries', retries)
        pkw = {
            k: kwargs.pop(k)
            for k in ('conn_id', 'database', 'hook_params', 'parameters')
            if k in kwargs
        }
        op_kw, extra = split_operator_kwargs(kwargs)
        extra_containers = tuple(_extra_input_containers)
        inlets = collect_inlet_assets(
            source_table, tv_copy, extra, dynamic_params, *extra_containers
        )
        if inlets:
            op_kw.setdefault('inlets', inlets)
        super().__init__(sql=resolved_sql, **op_kw, **pkw)
        self.source_conn = source_conn or cast('str | None', pkw.get('conn_id'))
        self.source_table = source_table
        self.template_vars: dict[str, Any] = tv_copy
        self.query_params: dict[str, Any] | None = (
            dict(query_params) if query_params is not None else None
        )
        self.location = location
        self.lock_timeout = lock_timeout
        self.statement_timeout = statement_timeout
        self.job_timeout_ms = job_timeout_ms
        self.priority = priority
        self.maximum_bytes_billed = maximum_bytes_billed
        self.dynamic_params = _attach_dyn(self, extra, dynamic_params)
        self._sql_provider: SQLProvider = provider
        self._extra_input_containers: tuple[object, ...] = extra_containers
        self.definition = self._build_definition()

    def _build_definition(self) -> SQLTransformationDefinition:
        policy = ExecutionPolicy(
            dry_run=False,
            location=self.location,
            lock_timeout=self.lock_timeout,
            statement_timeout=self.statement_timeout,
            job_timeout_ms=self.job_timeout_ms,
            priority=self.priority,
            maximum_bytes_billed=self.maximum_bytes_billed,
        )
        return _build_transformation_definition(
            operation=self._operation_kind,
            provider=self._sql_provider,
            source_conn=self.source_conn,
            source_table=self.source_table,
            template_vars=self.template_vars,
            dynamic_params=self.dynamic_params,
            extra_input_containers=self._extra_input_containers,
            query_params=self.query_params,
            parameters=self.parameters,
            policy=policy,
        )

    def inspect_static(self) -> StaticSQLInspection:
        """Return static inspection metadata for this operator's SQL source."""
        return self.definition.inspect_static()

    def render_template_fields(
        self, context: Mapping[str, Any], jinja_env: object = None
    ) -> None:
        _render_sql(self, context, jinja_env)

    def _execute_via_backend(self) -> None:
        if not self.conn_id:
            raise ValueError(f'conn_id is required for {self.__class__.__name__}.')
        hook_loc = (
            self.hook_params.get('location')
            if isinstance(self.hook_params, Mapping)
            else None
        )
        eff_loc = (
            self.location
            or (hook_loc if isinstance(hook_loc, str) else None)
            or self.definition.effective_location()
        )
        prio = (
            cast("Literal['INTERACTIVE', 'BATCH']", self.priority)
            if self.priority is not None
            else None
        )
        backend = resolve_backend(
            self.conn_id,
            location=eff_loc,
            lock_timeout=self.lock_timeout,
            statement_timeout=self.statement_timeout,
            job_timeout_ms=self.job_timeout_ms,
            priority=prio,
            maximum_bytes_billed=self.maximum_bytes_billed,
        )
        if (
            self.query_params is None
            and self.parameters is not None
            and not isinstance(self.parameters, Mapping)
        ):
            raise TypeError(
                f'{self.__class__.__name__} backend execution requires mapping '
                'parameters (dict); positional parameters are not supported.'
            )
        params = (
            self.query_params
            if self.query_params is not None
            else (self.parameters if isinstance(self.parameters, Mapping) else None)
        )
        rows = cast(
            'list[tuple[Any, ...]]',
            backend.read_records(self.sql, params=params, as_dict=False),
        )
        records = rows[0] if rows else None
        self.check_results = self._build_check_results(records)
        if not records:
            self._raise_exception(f'The following query returned zero rows: {self.sql}')
        if not all(records):
            self._raise_exception(
                f'Test failed.\nQuery:\n{self.sql}\nResults:\n{records!s}'
            )
        self.log.info('Success.')

    def execute(self, context: 'Context') -> None:
        _resolve_exec_sql(self, context)
        self.log.info('Executing SQL data quality check')
        dialect = _check_conn_dialect(self.conn_id)
        if dialect == 'bigquery' or (
            dialect == 'postgres'
            and (self.lock_timeout is not None or self.statement_timeout is not None)
        ):
            self._execute_via_backend()
            return
        super().execute(context)

    def get_openlineage_facets_on_start(self) -> object:
        """Return OpenLineage facets from operator inlets and outlets."""
        return build_openlineage_facets(self.inlets or [], self.outlets or [])

    def get_openlineage_facets_on_complete(
        self, task_instance: object = None
    ) -> object:
        """Return OpenLineage facets on task completion."""
        _ = task_instance
        return build_openlineage_facets(self.inlets or [], self.outlets or [])


class _FixedSQLModeOperator(SQLToTableOperator):
    _default_mode: ClassVar[modes.WriteMode]

    def __init__(
        self,
        sql: 'str | File | Any | None' = None,  # noqa: ANN401
        output_table: 'Table | None' = None,
        source_conn: str | None = None,
        dry_run_flag: bool = False,
        **kwargs: Any,  # noqa: ANN401
    ) -> None:
        super().__init__(
            sql=sql,
            output_table=output_table,
            source_conn=source_conn,
            mode=self._default_mode,
            dry_run_flag=dry_run_flag,
            **kwargs,
        )


class SQLQueryOperator(SQLToTableOperator):
    """Compatibility SQL query operator."""

    def __init__(
        self,
        sql: 'str | File | Any | None' = None,  # noqa: ANN401
        output_table: 'Table | None' = None,
        source_conn: str | None = None,
        dry_run_flag: bool = False,
        pre_truncate: bool = False,
        **kwargs: Any,  # noqa: ANN401
    ) -> None:
        m: modes.WriteMode = (
            modes.Replace(truncate=True) if pre_truncate else modes.Append()
        )
        super().__init__(
            sql=sql,
            output_table=output_table,
            source_conn=source_conn,
            mode=m,
            dry_run_flag=dry_run_flag,
            **kwargs,
        )
        self.pre_truncate = pre_truncate


class SQLAppendOperator(_FixedSQLModeOperator):
    _default_mode = modes.Append()


class SQLReplaceOperator(_FixedSQLModeOperator):
    _default_mode = modes.Replace(truncate=False)


class SQLTruncateOperator(_FixedSQLModeOperator):
    _default_mode = modes.Replace(truncate=True)


class SQLMergeOperator(SQLToTableOperator):
    """Compatibility SQL merge operator."""

    template_fields: Collection[str] = (
        *BaseSQLOperator.template_fields,
        'update_where',
    )
    conflict_columns: list[str]
    update_columns: list[str] | None
    pre_truncate: bool
    update_where: str | None

    def __init__(
        self,
        sql: 'str | File | Any | None' = None,  # noqa: ANN401
        output_table: 'Table | None' = None,
        conflict_columns: Sequence[str] = (),
        update_columns: Sequence[str] | None = None,
        source_conn: str | None = None,
        pre_truncate: bool = False,
        dry_run_flag: bool = False,
        update_where: str | None = None,
        **kwargs: Any,  # noqa: ANN401
    ) -> None:
        c, u, p, w = conflict_columns, update_columns, pre_truncate, update_where
        super().__init__(
            sql=sql,
            output_table=output_table,
            source_conn=source_conn,
            mode=_merge_attrs(self, c, u, p, w),
            dry_run_flag=dry_run_flag,
            **kwargs,
        )


class SQLDeleteInsertOperator(SQLToTableOperator):
    """SQL operator deleting matching rows before inserting query results."""

    template_fields: Collection[str] = (
        *BaseSQLOperator.template_fields,
        'delete_where',
    )

    def __init__(
        self,
        sql: 'str | File | Any | None' = None,  # noqa: ANN401
        output_table: 'Table | None' = None,
        delete_where: str = '',
        source_conn: str | None = None,
        dry_run_flag: bool = False,
        **kwargs: Any,  # noqa: ANN401
    ) -> None:
        self.delete_where = delete_where
        super().__init__(
            sql=sql,
            output_table=output_table,
            source_conn=source_conn,
            mode=modes.DeleteInsert(where=delete_where),
            dry_run_flag=dry_run_flag,
            **kwargs,
        )


class DataFrameLoadOperator(DataFrameToTableOperator):
    """Compatibility DataFrame load operator."""

    def __init__(
        self,
        dataframe: Any,  # noqa: ANN401
        output_table: 'Table',
        timestamp_column: str | None = None,
        if_exists: str = 'append',
        dry_run_flag: bool = False,
        **kwargs: Any,  # noqa: ANN401
    ) -> None:
        if (m := _IF_EXISTS_MODES.get(if_exists)) is None:
            raise ValueError(
                f"Invalid if_exists '{if_exists}': expected one of {list(_IF_EXISTS_MODES)}"
            )
        super().__init__(
            dataframe=dataframe,
            output_table=output_table,
            mode=m,
            timestamp_column=timestamp_column,
            dry_run_flag=dry_run_flag,
            **kwargs,
        )
        self.if_exists = if_exists


class DataFrameMergeOperator(DataFrameToTableOperator):
    """Compatibility DataFrame merge operator."""

    template_fields: Collection[str] = (
        *DataFrameToTableOperator.template_fields,
        'update_where',
    )
    conflict_columns: list[str]
    update_columns: list[str] | None
    pre_truncate: bool
    update_where: str | None

    def __init__(
        self,
        dataframe: Any,  # noqa: ANN401
        output_table: 'Table',
        conflict_columns: Sequence[str],
        update_columns: Sequence[str] | None = None,
        timestamp_column: str | None = None,
        pre_truncate: bool = False,
        dry_run_flag: bool = False,
        update_where: str | None = None,
        **kwargs: Any,  # noqa: ANN401
    ) -> None:
        c, u, p, w = conflict_columns, update_columns, pre_truncate, update_where
        super().__init__(
            dataframe=dataframe,
            output_table=output_table,
            mode=_merge_attrs(self, c, u, p, w),
            timestamp_column=timestamp_column,
            dry_run_flag=dry_run_flag,
            **kwargs,
        )

    def render_template_fields(
        self, context: Mapping[str, Any], jinja_env: object = None
    ) -> None:
        super().render_template_fields(cast('Context', context), cast('Any', jinja_env))
        _render_where_and_mode(self, _make_renderer(self, context, jinja_env))
