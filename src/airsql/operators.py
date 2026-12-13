"""Airflow operators for the AirSQL framework."""

import inspect
import time
from collections.abc import Collection, Mapping, Sequence
from typing import TYPE_CHECKING, Any, ClassVar, cast

from airflow.providers.common.sql.operators.sql import (
    SQLCheckOperator as BaseSQLCheckOperator,
)
from airflow.sdk import BaseOperator
from jinja2 import Environment, select_autoescape

from airsql import modes
from airsql.backends import resolve_backend

if TYPE_CHECKING:
    import pandas as pd
    from airflow.sdk import Context

    from airsql.table import Table

AIRFLOW_OPERATOR_KWARGS: frozenset[str] = frozenset(
    inspect.signature(BaseOperator.__init__).parameters
) - {'self', 'args', 'kwargs'}
_IF_EXISTS_MODES: dict[str, modes.WriteMode] = {
    'append': modes.Append(),
    'replace': modes.Replace(truncate=False),
    'truncate': modes.Replace(truncate=True),
    'fail': modes.FailIfExists(),
}
_JINJA_ENV = Environment(
    autoescape=select_autoescape(
        enabled_extensions=(), default_for_string=False, default=False
    )
)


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


def _rv(val: object, ctx: Mapping[str, Any], env: Environment) -> object:
    if isinstance(val, str):
        return env.from_string(val).render(dict(ctx))
    if isinstance(val, dict):
        return {k: _rv(v, ctx, env) for k, v in val.items()}
    if isinstance(val, list):
        return [_rv(i, ctx, env) for i in val]
    return tuple(_rv(i, ctx, env) for i in val) if isinstance(val, tuple) else val


def _render_sql(
    op: 'BaseSQLOperator | SQLCheckOperator',
    ctx: Mapping[str, Any],
    jenv: Environment | None,
) -> None:
    ge = getattr(op, 'get_template_env', None)
    env = jenv or (ge() if callable(ge) else _JINJA_ENV)
    rv = _rv(getattr(op, 'template_vars', {}) or {}, ctx, env)
    svars = cast('dict[str, Any]', _sanitize_template_values(rv))
    op.template_vars = svars
    rctx = dict(ctx)
    if 'params' in rctx:
        rctx['params'] = _sanitize_template_values(rctx['params'])
    rctx.update(svars)
    op.sql = cast('str', _rv(op.sql, rctx, env))


def _attach_dyn(
    inst: object, extra: Mapping[str, Any], dyn: Mapping[str, Any] | None
) -> dict[str, Any]:
    merged = {**extra, **(dyn or {})}
    for k, v in merged.items():
        if not hasattr(inst, k):
            setattr(inst, k, v)
    return merged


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
    return modes.Merge(tuple(cols), tuple(upd) if upd is not None else None, pre, where)


class BaseSQLOperator(BaseOperator):
    """Base Airflow operator for SQL execution and Jinja template rendering."""

    template_fields: Collection[str] = ('sql', 'template_vars')
    template_ext: Sequence[str] = ('.sql',)
    template_fields_renderers: ClassVar[dict[str, str]] = {'sql': 'sql'}

    def __init__(
        self,
        sql: str,
        source_conn: str | None = None,
        template_vars: dict[str, Any] | None = None,
        dynamic_params: dict[str, Any] | None = None,
        **kwargs: Any,  # noqa: ANN401
    ) -> None:
        dry_leg = bool(kwargs.pop('dry_run', False))
        op_kw, extra = split_operator_kwargs(kwargs)
        super().__init__(**op_kw)
        self.sql, self.source_conn, self.is_dry_run = sql, source_conn, dry_leg
        self.template_vars: dict[str, Any] = (
            dict(template_vars) if template_vars else {}
        )
        self.dynamic_params = _attach_dyn(self, extra, dynamic_params)

    def render_template_fields(
        self, context: Mapping[str, Any], jinja_env: Environment | None = None
    ) -> None:
        _render_sql(self, context, jinja_env)


class SQLToTableOperator(BaseSQLOperator):
    """Unified operator executing SQL server-side or across databases into a table."""

    def __init__(
        self,
        sql: str,
        output_table: 'Table | None' = None,
        source_conn: str | None = None,
        mode: modes.WriteMode | None = None,
        dry_run_flag: bool = False,
        timestamp_column: str | None = None,
        template_vars: dict[str, Any] | None = None,
        dynamic_params: dict[str, Any] | None = None,
        **kwargs: Any,  # noqa: ANN401
    ) -> None:
        super().__init__(
            sql=sql,
            source_conn=source_conn,
            template_vars=template_vars,
            dynamic_params=dynamic_params,
            **kwargs,
        )
        self.output_table, self.timestamp_column = output_table, timestamp_column
        self.mode: modes.WriteMode = mode if mode is not None else modes.Append()
        self.is_dry_run = dry_run_flag or self.is_dry_run

    def execute(self, context: 'Context') -> str:
        _ = context
        if not self.source_conn:
            raise ValueError(f'source_conn is required for {self.__class__.__name__}.')
        src, m, dry = resolve_backend(self.source_conn), self.mode, self.is_dry_run
        if isinstance(m, modes.ExecuteDDL) and self.output_table is None:
            self.log.info(src.execute_ddl(self.sql, dry_run=dry).to_log_summary())
            return 'ddl'
        if self.output_table is None:
            raise ValueError(f'output_table is required for {self.__class__.__name__}.')
        dst, ts = self.output_table, self.timestamp_column
        dst_bk = (
            src if self.source_conn == dst.conn_id else resolve_backend(dst.conn_id)
        )
        try:
            if isinstance(m, modes.ExecuteDDL) or self.source_conn == dst.conn_id:
                s = src.execute_sql_to_table(
                    self.sql, dst, m, dry_run=dry, timestamp_column=ts
                )
            elif dry:
                self.log.info('[DRY RUN] Skipping cross-DB write to %s', dst)
                return str(dst)
            else:
                df = src.read_dataframe(self.sql)
                s = dst_bk.write_dataframe(
                    df, dst, m, dry_run=False, timestamp_column=ts
                )
            self.log.info(s.to_log_summary())
            return str(dst)
        finally:
            if dst.temporary and not dry:
                dst_bk.drop_table(dst)


class SQLDataFrameOperator(BaseSQLOperator):
    """Operator executing SQL and returning a pandas DataFrame."""

    def execute(self, context: 'Context') -> 'pd.DataFrame':
        _ = context
        if not self.source_conn:
            raise ValueError(f'source_conn is required for {self.__class__.__name__}.')
        t0 = time.monotonic()
        df = resolve_backend(self.source_conn).read_dataframe(self.sql)
        dur = time.monotonic() - t0
        s = modes.OperationSummary(
            'dataframe', len(df), duration_seconds=dur, format_used='dataframe'
        )
        self.log.info(s.to_log_summary())
        return df


class DataFrameToTableOperator(BaseOperator):
    """Unified operator writing a pandas DataFrame to a destination table."""

    def __init__(
        self,
        dataframe: 'pd.DataFrame',
        output_table: 'Table',
        mode: modes.WriteMode | None = None,
        timestamp_column: str | None = None,
        dry_run_flag: bool = False,
        dynamic_params: dict[str, Any] | None = None,
        **kwargs: Any,  # noqa: ANN401
    ) -> None:
        op_kw, extra = split_operator_kwargs(kwargs)
        super().__init__(**op_kw)
        self.dataframe, self.output_table = dataframe, output_table
        self.mode: modes.WriteMode = mode if mode is not None else modes.Append()
        self.timestamp_column, self.is_dry_run = timestamp_column, dry_run_flag
        self.dynamic_params = _attach_dyn(self, extra, dynamic_params)

    def execute(self, context: 'Context') -> str:
        _ = context
        out, bk = self.output_table, resolve_backend(self.output_table.conn_id)
        ts, dry, df = self.timestamp_column, self.is_dry_run, self.dataframe
        try:
            s = bk.write_dataframe(df, out, self.mode, dry_run=dry, timestamp_column=ts)
            self.log.info(s.to_log_summary())
            return str(out)
        finally:
            if out.temporary and not dry:
                bk.drop_table(out)


class SQLCheckOperator(BaseSQLCheckOperator):
    """Wrapper around Airflow SQLCheckOperator with AirSQL Jinja rendering."""

    template_fields: Sequence[str] = (
        'sql',
        'conn_id',
        'database',
        'hook_params',
        'template_vars',
    )

    def __init__(
        self,
        sql: str,
        source_conn: str | None = None,
        template_vars: dict[str, Any] | None = None,
        dynamic_params: dict[str, Any] | None = None,
        retries: int = 1,
        **kwargs: Any,  # noqa: ANN401
    ) -> None:
        if source_conn and 'conn_id' not in kwargs:
            kwargs['conn_id'] = source_conn
        kwargs.setdefault('retries', retries)
        pkw = {
            k: kwargs.pop(k)
            for k in ('conn_id', 'database', 'hook_params')
            if k in kwargs
        }
        op_kw, extra = split_operator_kwargs(kwargs)
        super().__init__(sql=sql, **op_kw, **pkw)
        self.template_vars: dict[str, Any] = (
            dict(template_vars) if template_vars else {}
        )
        self.dynamic_params = _attach_dyn(self, extra, dynamic_params)

    def render_template_fields(
        self, context: Mapping[str, Any], jinja_env: Environment | None = None
    ) -> None:
        _render_sql(self, context, jinja_env)

    def execute(self, context: 'Context') -> None:
        self.log.info('Executing SQL data quality check')
        super().execute(context)


class _FixedSQLModeOperator(SQLToTableOperator):
    _default_mode: ClassVar[modes.WriteMode]

    def __init__(
        self,
        sql: str,
        output_table: 'Table',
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
        sql: str,
        output_table: 'Table | None',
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

    conflict_columns: list[str]
    update_columns: list[str] | None
    pre_truncate: bool

    def __init__(
        self,
        sql: str,
        output_table: 'Table',
        conflict_columns: Sequence[str],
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


class DataFrameLoadOperator(DataFrameToTableOperator):
    """Compatibility DataFrame load operator."""

    def __init__(
        self,
        dataframe: 'pd.DataFrame',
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

    conflict_columns: list[str]
    update_columns: list[str] | None
    pre_truncate: bool

    def __init__(
        self,
        dataframe: 'pd.DataFrame',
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
