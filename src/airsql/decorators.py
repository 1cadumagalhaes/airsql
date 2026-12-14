"""SQL decorators for the AirSQL framework."""

import inspect
from collections.abc import Callable, Mapping, Sequence
from functools import wraps
from pathlib import Path
from typing import TYPE_CHECKING, Any

from airflow.sdk import get_current_context, task

from airsql import modes
from airsql import operators as _ops
from airsql.file import File, resolve_sql_path

if TYPE_CHECKING:
    from airsql.table import Table

type _Fn = Callable[..., Any]
type _Dec = Callable[[_Fn], _Fn]


def _fname(fn: _Fn) -> str:
    return getattr(fn, '__name__', 'unknown')


def _sanitize_airflow_params(params: Mapping[str, Any]) -> dict[str, Any]:
    """Sanitize Airflow params dict, converting UI null-like strings to None."""
    res = _ops._sanitize_template_values(dict(params))
    return res if isinstance(res, dict) else {}


def _caller_dir() -> Path | None:
    frame = caller = inspect.currentframe()
    try:
        while caller is not None:
            caller = caller.f_back
            if caller is not None and caller.f_code.co_filename != __file__:
                return Path(caller.f_code.co_filename).resolve().parent
    finally:
        del frame, caller
    return None


_OP_EXEC_KEYS = (
    'query_params',
    'lock_timeout',
    'statement_timeout',
    'job_timeout_ms',
    'priority',
    'maximum_bytes_billed',
)


def _pop_exec_opts(
    clean: dict[str, Any],
    source_table: 'Table | Sequence[Table] | None',
) -> dict[str, Any]:
    opts: dict[str, Any] = {}
    if source_table is not None:
        opts['source_table'] = source_table
    for key in _OP_EXEC_KEYS:
        if key in clean:
            opts[key] = clean.pop(key)
    if 'location' in clean:
        opts['location'] = clean['location']
    return opts


def _prep_op(
    tv: dict[str, Any],
    out: 'Table | None',
    dry: bool,
    source_table: 'Table | Sequence[Table] | None' = None,
) -> tuple[dict[str, Any], dict[str, Any], bool]:
    op_kw, clean = _ops.split_operator_kwargs(tv)
    if out is not None:
        op_kw.setdefault('outlets', [out.as_asset()])
    inlets = _ops.collect_inlet_assets(source_table, clean)
    if inlets:
        op_kw.setdefault('inlets', inlets)
    return op_kw, clean, bool(clean.pop('dry_run', dry))


class SQLDecorators:
    """Collection of SQL operation decorators."""

    def __init__(self, sql_files_path: str | None = None) -> None:
        self.sql_files_path = sql_files_path or str(Path.cwd() / 'dags' / 'git_sql')

    def _sql_in(
        self,
        fn: _Fn,
        args: tuple[Any, ...],
        kw: dict[str, Any],
        sf: str | None,
        tv: dict[str, Any],
    ) -> tuple[str, dict[str, Any]]:
        merged = dict(tv)
        bound = inspect.signature(fn).bind_partial(*args, **kw)
        bound.apply_defaults()
        merged.update(bound.arguments)
        if sf:
            tgt = sf if sf.endswith('.sql') else f'{sf}.sql'
            dirs = [Path.cwd(), Path.cwd() / 'dags', Path(self.sql_files_path)]
            return resolve_sql_path(
                tgt, caller_dir=_caller_dir(), extra_search_dirs=dirs
            ).read_text(encoding='utf-8'), merged
        res = fn(*args, **kw)
        if isinstance(res, str):
            return res, merged
        if isinstance(res, File):
            return res.read_content(), {**res.variables, **merged}
        raise ValueError(
            f'Decorated function {_fname(fn)} must return a SQL string or airsql.File.'
        )

    def _s(
        self,
        cls: type[Any],
        tv: dict[str, Any],
        out: 'Table | None',
        src: str | None,
        sf: str | None = None,
        dry: bool = False,
        fx: dict[str, Any] | None = None,
        outlet: 'Table | None' = None,
        *,
        req: bool = False,
        no_out: bool = False,
        source_table: 'Table | Sequence[Table] | None' = None,
    ) -> _Dec:
        fixed = dict(fx or {})
        if not no_out and 'output_table' not in fixed:
            fixed['output_table'] = out
        if src is not None or 'source_conn' not in fixed:
            fixed['source_conn'] = src
        out_asset = outlet or out

        def dec(fn: _Fn) -> _Fn:
            @wraps(fn)
            def wrap(*args: object, **kw: object) -> object:
                if req and fixed.get('output_table') is None:
                    raise ValueError(
                        f'output_table is required for @sql.{cls.__name__}'
                    )
                op_kw, clean, eff_dry = _prep_op(tv, out_asset, dry, source_table)
                exec_opts = _pop_exec_opts(clean, source_table)
                sql_q, rvars = self._sql_in(fn, args, kw, sf, clean)
                if source_table is not None:
                    rvars.setdefault('source_table', source_table)
                ex = (
                    {'dry_run_flag': eff_dry}
                    if issubclass(cls, _ops.SQLToTableOperator)
                    else {}
                )
                op_kw.setdefault('task_id', _fname(fn))
                base = {
                    'sql': sql_q,
                    'template_vars': rvars,
                    'dynamic_params': clean,
                }
                return cls(**base, **fixed, **exec_opts, **ex, **op_kw)

            return wrap

        return dec

    @staticmethod
    def _d(
        op_cls: type[Any],
        out: 'Table',
        df: object,
        dry: bool,
        ekw: dict[str, Any],
        fx: dict[str, Any],
    ) -> _Dec:
        def dec(fn: _Fn) -> _Fn:
            @wraps(fn)
            def wrap(*args: object, **kw: object) -> object:
                op_kw, dyn, eff_dry = _prep_op(ekw, out, dry)
                op_kw.setdefault('task_id', _fname(fn))
                base: dict[str, Any] = {
                    'dataframe': df,
                    'output_table': out,
                    'dry_run_flag': eff_dry,
                    'dynamic_params': dyn,
                }
                if df is None:
                    base['dataframe_callable'] = fn
                    base['op_args'] = args
                    base['op_kwargs'] = kw
                return op_cls(**base, **fx, **op_kw)

            return wrap

        return dec

    def _t(
        self,
        cls: type[Any],
        tv: dict[str, Any],
        sf: str | None,
        out: 'Table | None' = None,
        dry: bool = False,
        mode: modes.WriteMode | None = None,
        src: str | None = None,
        ts: str | None = None,
        *,
        source_table: 'Table | Sequence[Table] | None' = None,
        extra_init: dict[str, Any] | None = None,
    ) -> _Dec:
        op_kw, clean, eff_dry = _prep_op(tv, out, dry, source_table)
        exec_opts = _pop_exec_opts(clean, source_table)

        def dec(fn: _Fn) -> _Fn:
            tkw = dict(op_kw)
            tid = tkw.pop('task_id', _fname(fn))

            @task(task_id=tid, **tkw)
            @wraps(fn)
            def wrap(*args: object, **kw: object) -> object:
                sql_q, rvars = self._sql_in(fn, args, kw, sf, clean)
                if source_table is not None:
                    rvars.setdefault('source_table', source_table)
                ctx = get_current_context()
                ex: dict[str, Any] = {'source_conn': src, **exec_opts}
                if extra_init:
                    ex.update(extra_init)
                if cls is _ops.SQLToTableOperator:
                    ex.update(
                        output_table=out,
                        mode=mode,
                        dry_run_flag=eff_dry,
                        timestamp_column=ts,
                    )
                op = cls(
                    task_id=f'{tid}_internal', sql=sql_q, template_vars=rvars, **ex
                )
                op.render_template_fields(ctx)
                return op.execute(ctx)

            return wrap

        return dec

    def query(
        self,
        output_table: 'Table | None' = None,
        source_conn: str | None = None,
        sql_file: str | None = None,
        dry_run: bool = False,
        pre_truncate: bool = False,
        source_table: 'Table | Sequence[Table] | None' = None,
        **template_vars: object,
    ) -> _Dec:
        o, s, f, d, v = output_table, source_conn, sql_file, dry_run, template_vars
        fx = {'pre_truncate': pre_truncate}
        return self._s(
            _ops.SQLQueryOperator,
            v,
            o,
            s,
            f,
            d,
            fx,
            req=True,
            source_table=source_table,
        )

    def append(
        self,
        output_table: 'Table',
        source_conn: str | None = None,
        sql_file: str | None = None,
        dry_run: bool = False,
        source_table: 'Table | Sequence[Table] | None' = None,
        **template_vars: object,
    ) -> _Dec:
        o, s, f, d, v = output_table, source_conn, sql_file, dry_run, template_vars
        return self._s(_ops.SQLAppendOperator, v, o, s, f, d, source_table=source_table)

    def replace(
        self,
        output_table: 'Table',
        source_conn: str | None = None,
        sql_file: str | None = None,
        method: str = 'replace',
        dry_run: bool = False,
        source_table: 'Table | Sequence[Table] | None' = None,
        **template_vars: object,
    ) -> _Dec:
        if method not in {'replace', 'truncate'}:
            raise ValueError(
                f"Invalid replace method '{method}': expected 'replace' or 'truncate'"
            )
        cls = (
            _ops.SQLTruncateOperator
            if method == 'truncate'
            else _ops.SQLReplaceOperator
        )
        o, s, f, d, v = output_table, source_conn, sql_file, dry_run, template_vars
        return self._s(cls, v, o, s, f, d, source_table=source_table)

    def truncate(
        self,
        output_table: 'Table',
        source_conn: str | None = None,
        sql_file: str | None = None,
        dry_run: bool = False,
        source_table: 'Table | Sequence[Table] | None' = None,
        **template_vars: object,
    ) -> _Dec:
        o, s, f, d, v = output_table, source_conn, sql_file, dry_run, template_vars
        return self._s(
            _ops.SQLTruncateOperator, v, o, s, f, d, source_table=source_table
        )

    def merge(
        self,
        output_table: 'Table',
        conflict_columns: list[str],
        update_columns: list[str] | None = None,
        source_conn: str | None = None,
        sql_file: str | None = None,
        pre_truncate: bool = False,
        dry_run: bool = False,
        update_where: str | None = None,
        source_table: 'Table | Sequence[Table] | None' = None,
        **template_vars: object,
    ) -> _Dec:
        o, s, f, d, v = output_table, source_conn, sql_file, dry_run, template_vars
        fx = {
            'conflict_columns': conflict_columns,
            'update_columns': update_columns,
            'pre_truncate': pre_truncate,
            'update_where': update_where,
        }
        return self._s(
            _ops.SQLMergeOperator, v, o, s, f, d, fx, source_table=source_table
        )

    def delete_insert(
        self,
        output_table: 'Table',
        delete_where: str,
        source_conn: str | None = None,
        sql_file: str | None = None,
        dry_run: bool = False,
        source_table: 'Table | Sequence[Table] | None' = None,
        **template_vars: object,
    ) -> _Dec:
        o, s, f, d, v = output_table, source_conn, sql_file, dry_run, template_vars
        fx = {'delete_where': delete_where}
        return self._s(
            _ops.SQLDeleteInsertOperator, v, o, s, f, d, fx, source_table=source_table
        )

    def ddl(
        self,
        output_table: 'Table | None' = None,
        source_conn: str | None = None,
        sql_file: str | None = None,
        dry_run: bool = False,
        source_table: 'Table | Sequence[Table] | None' = None,
        **template_vars: object,
    ) -> _Dec:
        o, s, f, d, v = output_table, source_conn, sql_file, dry_run, template_vars
        fx: dict[str, Any] = {'output_table': None, 'mode': modes.ExecuteDDL()}
        if o is not None and o.location and 'location' not in v:
            fx['location'] = o.location
        return self._s(
            _ops.SQLToTableOperator,
            v,
            None,
            s,
            f,
            d,
            fx=fx,
            outlet=o,
            source_table=source_table,
        )

    @staticmethod
    def load_dataframe(
        output_table: 'Table',
        timestamp_column: str | None = None,
        if_exists: str = 'append',
        dataframe: object = None,
        dry_run: bool = False,
        **extra_kwargs: object,
    ) -> _Dec:
        o, df, d, ekw = output_table, dataframe, dry_run, extra_kwargs
        fx = {'timestamp_column': timestamp_column, 'if_exists': if_exists}
        return SQLDecorators._d(_ops.DataFrameLoadOperator, o, df, d, ekw, fx)

    @staticmethod
    def merge_dataframe(
        output_table: 'Table',
        conflict_columns: list[str],
        update_columns: list[str] | None = None,
        timestamp_column: str | None = None,
        dataframe: object = None,
        dry_run: bool = False,
        update_where: str | None = None,
        pre_truncate: bool = False,
        **extra_kwargs: object,
    ) -> _Dec:
        o, df, d, ekw = output_table, dataframe, dry_run, extra_kwargs
        fx = {
            'conflict_columns': conflict_columns,
            'update_columns': update_columns,
            'timestamp_column': timestamp_column,
            'pre_truncate': pre_truncate,
            'update_where': update_where,
        }
        return SQLDecorators._d(_ops.DataFrameMergeOperator, o, df, d, ekw, fx)

    def dataframe(
        self,
        source_conn: str | None = None,
        sql_file: str | None = None,
        source_table: 'Table | Sequence[Table] | None' = None,
        **template_vars: object,
    ) -> _Dec:
        return self._t(
            _ops.SQLDataFrameOperator,
            template_vars,
            sql_file,
            src=source_conn,
            source_table=source_table,
        )

    def records(
        self,
        source_conn: str | None = None,
        sql_file: str | None = None,
        *,
        as_dict: bool = True,
        source_table: 'Table | Sequence[Table] | None' = None,
        **template_vars: object,
    ) -> _Dec:
        return self._t(
            _ops.SQLRecordsOperator,
            template_vars,
            sql_file,
            src=source_conn,
            source_table=source_table,
            extra_init={'as_dict': as_dict},
        )

    def scalar(
        self,
        source_conn: str | None = None,
        sql_file: str | None = None,
        source_table: 'Table | Sequence[Table] | None' = None,
        **template_vars: object,
    ) -> _Dec:
        return self._t(
            _ops.SQLScalarOperator,
            template_vars,
            sql_file,
            src=source_conn,
            source_table=source_table,
        )

    def check(
        self,
        conn_id: str | None = None,
        source_conn: str | None = None,
        sql_file: str | None = None,
        source_table: 'Table | Sequence[Table] | None' = None,
        **template_vars: object,
    ) -> _Dec:
        v, s, f = template_vars, conn_id or source_conn, sql_file
        return self._s(
            _ops.SQLCheckOperator,
            v,
            None,
            s,
            f,
            no_out=True,
            source_table=source_table,
        )

    def extract_and_merge(
        self,
        output_table: 'Table',
        conflict_columns: list[str],
        update_columns: list[str] | None = None,
        source_conn: str | None = None,
        timestamp_column: str | None = None,
        sql_file: str | None = None,
        dry_run: bool = False,
        update_where: str | None = None,
        source_table: 'Table | Sequence[Table] | None' = None,
        **template_vars: object,
    ) -> _Dec:
        c, u, ts = conflict_columns, update_columns, timestamp_column
        m = modes.Merge(
            tuple(c), tuple(u) if u is not None else None, update_where=update_where
        )
        o, s, f, d, v = output_table, source_conn, sql_file, dry_run, template_vars
        return self._t(
            _ops.SQLToTableOperator, v, f, o, d, m, s, ts, source_table=source_table
        )

    def extract_and_load(
        self,
        output_table: 'Table',
        source_conn: str | None = None,
        timestamp_column: str | None = None,
        if_exists: str = 'append',
        sql_file: str | None = None,
        dry_run: bool = False,
        source_table: 'Table | Sequence[Table] | None' = None,
        **template_vars: object,
    ) -> _Dec:
        if (m := _ops._IF_EXISTS_MODES.get(if_exists)) is None:
            raise ValueError(
                f"Invalid if_exists '{if_exists}': expected one of {list(_ops._IF_EXISTS_MODES)}"
            )
        o, s, f, d = output_table, source_conn, sql_file, dry_run
        v, ts = template_vars, timestamp_column
        return self._t(
            _ops.SQLToTableOperator, v, f, o, d, m, s, ts, source_table=source_table
        )


sql = SQLDecorators()

__all__ = ['SQLDecorators', '_sanitize_airflow_params', 'sql']
