"""SQL decorators for the AirSQL framework."""

import inspect
from collections.abc import Callable, Mapping, Sequence
from datetime import datetime, timedelta
from functools import wraps
from pathlib import Path
from typing import TYPE_CHECKING, Any, ClassVar, cast

from airflow.sdk.bases.decorator import (
    DecoratedOperator,
    determine_kwargs,
    task_decorator_factory,
)
from airflow.sdk.definitions._internal.types import SET_DURING_EXECUTION
from airflow.sdk.definitions.context import context_merge

from airsql import _file_io, modes
from airsql import operators as _ops
from airsql._assets import AssetPartitionKeyInput, render_asset_partition_key
from airsql._dataframe import DataFrameType, validate_df_type
from airsql._file_checks import FileCheckPolicy
from airsql.bundles import (
    BundleLookupOptions,
    resolve_active_bundle,
    resolve_paired_bundle_artifacts,
)
from airsql.checks import (
    CheckDialect,
    FreshnessRule,
    NotNullRule,
    QualityRule,
    UniqueRule,
    _normalize_columns,
    _validate_column_name,
    _validate_columns_tuple,
    _validate_reference_time,
    _validate_table_arg,
    _validate_timezone,
    _validate_where,
    resolve_check_dialect,
)
from airsql.definition import (
    CallableSQL,
    SQLFileSource,
    resolve_file_artifact,
)
from airsql.file import File

if TYPE_CHECKING:
    from airflow.sdk import Asset, Context
    from airflow.sdk.bases.decorator import TaskDecorator

    from airsql.bundles import ActiveBundle, PairedBundleArtifact
    from airsql.definition import SQLProvider, SQLTransformationDefinition
    from airsql.planner.capabilities import ConnectorCapabilities
    from airsql.staging import (
        ApprovalTokenInput,
        CheckInput,
        StagedValidationConfig,
    )
    from airsql.storage import StoragePathLike
    from airsql.table import Table

type _Fn = Callable[..., Any]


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


def _bound_args(
    fn: _Fn, args: Sequence[Any], kwargs: Mapping[str, Any]
) -> dict[str, Any]:
    """Bind call arguments (plus declared defaults) without invoking ``fn``."""
    bound = inspect.signature(fn).bind_partial(*args, **kwargs)
    bound.apply_defaults()
    return dict(bound.arguments)


def _render_context(
    context: Mapping[str, Any],
    file_vars: Mapping[str, Any],
    template_vars: Mapping[str, Any],
    bound_args: Mapping[str, Any],
    source_table: object,
) -> dict[str, Any]:
    """Build the single-pass render context, lowest precedence first."""
    rctx = dict(context)
    if 'params' in rctx:
        rctx['params'] = _ops._sanitize_template_values(rctx['params'])
    rctx.update(_sanitize_airflow_params(file_vars))
    rctx.update(template_vars)
    rctx.update(bound_args)
    if source_table is not None:
        rctx.setdefault('source_table', source_table)
    return rctx


_OP_EXEC_KEYS = (
    'query_params',
    'lock_timeout',
    'statement_timeout',
    'job_timeout_ms',
    'priority',
    'maximum_bytes_billed',
    'deferrable',
    'durable',
    'poll_interval',
    'cancel_on_kill',
)


_TABLE_WRITE_POP_KEYS = (
    'staging_routes',
    'staging_path',
    'asset_partition_key',
    'planner_policy',
    'source_capabilities',
    'target_capabilities',
    'schema_contract',
    'checks',
    'post_publish_checks',
    'publication_strategy',
    'staging_schema',
    'staging_dataset',
    'validation_timeout',
    'approval_token',
    'approval_secret_key',
    'staged_validation',
    'cursor',
    'cursor_store',
)


_PLANNING_METADATA_POP_KEYS = (
    'planner_policy',
    'source_schemas',
    'source_stats',
    'endpoint_capabilities',
    'federation_mappings',
)


_BUNDLE_POP_KEYS = (
    'bundle_manifest',
    'require_manifest_version',
    'prefer_compiled_sql',
)


_TABLE_WRITE_COPY_KEYS = (
    'batch_size',
    'estimated_rows',
    'estimated_bytes',
)


_LOAD_EXEC_KEYS = (
    'location',
    'lock_timeout',
    'statement_timeout',
    'job_timeout_ms',
    'priority',
    'maximum_bytes_billed',
)


def _with_exec_opts(
    fixed: dict[str, Any] | None = None,
    *,
    deferrable: bool,
    durable: bool,
    poll_interval: float,
    cancel_on_kill: bool,
) -> dict[str, Any]:
    out = dict(fixed or {})
    out.update({
        'deferrable': deferrable,
        'durable': durable,
        'poll_interval': poll_interval,
        'cancel_on_kill': cancel_on_kill,
    })
    return out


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


def _staged_replace_kwargs(
    *,
    checks: 'CheckInput | Sequence[CheckInput] | None',
    post_publish_checks: 'CheckInput | Sequence[CheckInput] | None',
    publication_strategy: modes.PublicationStrategy,
    staging_schema: str | None,
    staging_dataset: str | None,
    validation_timeout: float | None,
    approval_token: 'ApprovalTokenInput',
    approval_secret_key: bytes | None,
    staged_validation: 'StagedValidationConfig | None',
) -> dict[str, Any]:
    """Collect non-default staged-validation options for ``@sql.replace``."""
    opts: dict[str, Any] = {
        key: value
        for key, value in (
            ('checks', checks),
            ('post_publish_checks', post_publish_checks),
            ('staging_schema', staging_schema),
            ('staging_dataset', staging_dataset),
            ('validation_timeout', validation_timeout),
            ('approval_token', approval_token),
            ('approval_secret_key', approval_secret_key),
            ('staged_validation', staged_validation),
        )
        if value is not None
    }
    if publication_strategy != 'auto':
        opts['publication_strategy'] = publication_strategy
    return opts


def _planning_kwargs(
    sources: 'Mapping[str, Table] | None',
    execution_engine: 'str | ConnectorCapabilities | Table | None',
    authored_dialect: str | None,
    execution_dialect: str | None,
) -> dict[str, Any]:
    """Validate and collect static planning metadata supplied at decoration time."""
    _ops.validate_named_sources(sources)
    declared: dict[str, Any] = {
        'sources': sources,
        'execution_engine': execution_engine,
        'authored_dialect': authored_dialect,
        'execution_dialect': execution_dialect,
    }
    return {key: value for key, value in declared.items() if value is not None}


def _prep_op(
    tv: dict[str, Any],
    out: 'Table | None',
    dry: bool,
    source_table: 'Table | Sequence[Table] | None' = None,
    sources: 'Mapping[str, Table] | None' = None,
) -> tuple[dict[str, Any], dict[str, Any], bool, tuple['Asset', ...]]:
    op_kw, clean = _ops.split_operator_kwargs(tv)
    user_supplied_outlets = 'outlets' in op_kw
    auto_outlets: tuple[Asset, ...] = (
        () if (user_supplied_outlets or out is None) else (out.as_asset(),)
    )
    if out is not None:
        op_kw.setdefault('outlets', [out.as_asset()])
    inlets = _ops.collect_inlet_assets(source_table, clean, sources)
    if inlets:
        op_kw.setdefault('inlets', inlets)
    return op_kw, clean, bool(clean.pop('dry_run', dry)), auto_outlets


class _SQLCallableMixin(DecoratedOperator):
    """TaskFlow glue that resolves SQL from a callable or file at execution time."""

    overwrite_rtif_after_execution: bool = True

    definition: 'SQLTransformationDefinition'
    template_vars: dict[str, Any]
    source_table: object
    bundle_manifest: str | None
    require_manifest_version: bool
    prefer_compiled_sql: bool
    last_active_bundle: 'ActiveBundle | None'
    last_bundle_artifact: 'PairedBundleArtifact | None'

    def __init__(
        self,
        *,
        python_callable: _Fn,
        op_args: Sequence[Any] | None = None,
        op_kwargs: Mapping[str, Any] | None = None,
        sql_file: str | None = None,
        sql_search_dirs: Sequence[str] = (),
        sql_caller_dir: str | None = None,
        bundle_manifest: str | Path | None = None,
        require_manifest_version: bool = False,
        prefer_compiled_sql: bool = False,
        **kwargs: Any,  # noqa: ANN401
    ) -> None:
        args = tuple(op_args or ())
        call_kwargs = dict(op_kwargs or {})
        provider: SQLProvider = CallableSQL.from_callable(python_callable)
        if sql_file is not None:
            provider = SQLFileSource(
                file_path=str(sql_file),
                caller_dir=None if sql_caller_dir is None else str(sql_caller_dir),
                search_dirs=tuple(str(entry) for entry in sql_search_dirs),
                append_sql_suffix=True,
                manifest_path=(
                    str(bundle_manifest) if bundle_manifest is not None else None
                ),
                require_manifest_version=require_manifest_version,
                prefer_compiled=prefer_compiled_sql,
            )
        super().__init__(
            python_callable=python_callable,
            op_args=args,
            op_kwargs=call_kwargs,
            sql=SET_DURING_EXECUTION,
            _sql_provider=provider,
            _extra_input_containers=(args, call_kwargs),
            bundle_manifest=bundle_manifest,
            require_manifest_version=require_manifest_version,
            prefer_compiled_sql=prefer_compiled_sql,
            **kwargs,
        )
        self._fields_rendered: bool = False
        self._jinja_env: object = None

    @property
    def xcom_push(self) -> bool:
        """TaskFlow alias for ``do_xcom_push``."""
        return self.do_xcom_push

    @xcom_push.setter
    def xcom_push(self, value: bool) -> None:
        self.do_xcom_push = value

    def render_template_fields(
        self, context: Mapping[str, Any], jinja_env: object = None
    ) -> None:
        """Resolve inputs and render declarative fields; SQL stays lazy."""
        self._jinja_env = jinja_env
        input_render_fn = (
            _ops._make_renderer(self, context, jinja_env) if context else None
        )
        self.op_args = _ops._resolve_inputs(self.op_args, context, input_render_fn)
        self.op_kwargs = _ops._resolve_inputs(self.op_kwargs, context, input_render_fn)
        bound_args = _bound_args(self.python_callable, self.op_args, self.op_kwargs)
        if getattr(self, 'cursor', None) is not None:
            _ops._render_cursor_deferred_fields(
                cast('Any', self), context, jinja_env, extra_vars=bound_args
            )
            self._fields_rendered = True
            return
        _ops._render_sql(
            cast('Any', self),
            context,
            jinja_env,
            extra_vars=bound_args,
            skip_sql=True,
        )
        staging_path = getattr(self, 'staging_path', None)
        asset_partition_key = getattr(
            self,
            '_asset_partition_key_template',
            getattr(self, 'asset_partition_key', None),
        )
        if staging_path is not None or asset_partition_key is not None:
            rctx = _render_context(
                context, {}, self.template_vars, bound_args, self.source_table
            )
            render_fn = _ops._make_renderer(self, rctx, jinja_env)
            if staging_path is not None:
                cast('Any', self).staging_path = _ops._render_storage_path(
                    staging_path, render_fn
                )
            if asset_partition_key is not None:
                cast('Any', self).asset_partition_key = render_asset_partition_key(
                    asset_partition_key, render_fn
                )
        self._fields_rendered = True

    def execute(self, context: 'Context') -> Any:  # noqa: ANN401
        """Materialize the SQL for this attempt, then run the concrete operator."""
        ctx = cast('Mapping[str, Any]', context)
        if getattr(self, 'cursor', None) is None:
            if not self._fields_rendered:
                self.render_template_fields(ctx)
            raw_sql, file_vars, bound_args = self._materialize_sql(ctx)
            rctx = _render_context(
                ctx, file_vars, self.template_vars, bound_args, self.source_table
            )
            render_fn = _ops._make_renderer(self, rctx, self._jinja_env)
            self.sql = cast('str', _ops._rv(raw_sql, render_fn))
            return super().execute(context)  # type: ignore[misc]
        op = cast('Any', self)
        try:
            if not self._fields_rendered:
                self.render_template_fields(ctx)
            cursor_vars = op._prepare_cursor_for_execution(ctx)
            if op._is_duplicate_noop_cursor():
                return op._finish_duplicate_noop_retry()
            raw_sql, file_vars, bound_args = self._materialize_sql(
                ctx, extra_context=cursor_vars
            )
            merged_args = {**bound_args, **cursor_vars}
            rctx = _render_context(
                ctx, file_vars, self.template_vars, merged_args, self.source_table
            )
            render_fn = _ops._make_renderer(self, rctx, self._jinja_env)
            self.sql = cast('str', _ops._rv(raw_sql, render_fn))
            op._cursor_sql_rendered = True
            if op.query_params is not None:
                op.query_params = cast(
                    'dict[str, Any]', _ops._rv(op.query_params, render_fn)
                )
            _ops._render_where_and_mode(self, render_fn)
            if op.cursor is not None and op.cursor.watermark_sql is not None:
                op._cursor_rendered_watermark_sql = op._render_cursor_watermark_sql(
                    rctx, cursor_vars
                )
            return super().execute(context)  # type: ignore[misc]
        except _ops._DEFERRED_CLS:
            raise
        except BaseException as exc:
            op._abort_active_cursor(type(exc).__name__)
            raise

    def _materialize_sql(
        self,
        context: Mapping[str, Any],
        *,
        extra_context: Mapping[str, Any] | None = None,
    ) -> tuple[str, dict[str, Any], dict[str, Any]]:
        args = tuple(self.op_args or ())
        op_kwargs = dict(self.op_kwargs or {})
        provider = self.definition.provider
        if isinstance(provider, SQLFileSource):
            bound = _bound_args(self.python_callable, args, op_kwargs)
            return (
                self._read_sql_file(provider, context, bound, extra_vars=extra_context),
                {},
                bound,
            )
        # Seed with the call kwargs: ``context_merge`` swaps an empty context
        # for a new dict, so an empty runtime context would drop them.
        call_context: dict[str, Any] = {**op_kwargs, **dict(context)}
        if extra_context:
            call_context.update(extra_context)
        context_merge(cast('Context', call_context), op_kwargs)
        call_kwargs = determine_kwargs(self.python_callable, args, call_context)
        bound = _bound_args(self.python_callable, args, call_kwargs)
        result = self.python_callable(*args, **call_kwargs)
        raw_sql, file_vars = self._materialize_callable_result(
            result, context, bound, extra_vars=extra_context
        )
        return raw_sql, file_vars, bound

    def _path_renderer(
        self,
        context: Mapping[str, Any],
        bound: Mapping[str, Any],
        *,
        extra_vars: Mapping[str, Any] | None = None,
    ) -> Callable[[str], str]:
        path_rctx: dict[str, Any] = {**dict(context), **self.template_vars, **bound}
        if extra_vars:
            path_rctx.update(extra_vars)
        if 'params' in path_rctx:
            path_rctx['params'] = _ops._sanitize_template_values(path_rctx['params'])
        return _ops._make_renderer(self, path_rctx, self._jinja_env)

    def _materialize_callable_result(
        self,
        result: object,
        context: Mapping[str, Any],
        bound: Mapping[str, Any],
        *,
        extra_vars: Mapping[str, Any] | None = None,
    ) -> tuple[str, dict[str, Any]]:
        render_fn = self._path_renderer(context, bound, extra_vars=extra_vars)
        if isinstance(result, str):
            self.last_active_bundle = None
            self.last_bundle_artifact = None
            _ops._validate_inline_bundle_manifest(self, context, render_fn)
            return result, {}
        if isinstance(result, QualityRule):
            fallback = _ops._check_conn_dialect(
                getattr(self, 'conn_id', None) or getattr(self, 'source_conn', None)
            )
            eff_dialect = resolve_check_dialect(
                result.dialect, result.table, fallback_dialect=fallback
            )
            sql_text = result.to_sql(dialect=eff_dialect)
            self.last_active_bundle = None
            self.last_bundle_artifact = None
            _ops._validate_inline_bundle_manifest(self, context, render_fn)
            return sql_text, {}
        if isinstance(result, File):
            return self._read_returned_file(result, context, render_fn)
        raise ValueError(
            f'Decorated function {getattr(self.python_callable, "__name__", "unknown")} '
            'must return a SQL string or airsql.File.'
        )

    def _read_returned_file(
        self,
        sql_file: File,
        context: Mapping[str, Any],
        render_fn: Callable[[str], str] | None,
    ) -> tuple[str, dict[str, Any]]:
        merged_manifest = _ops._merge_manifest_opt(
            sql_file.manifest_path, self.bundle_manifest
        )
        effective_manifest = (
            render_fn(merged_manifest)
            if merged_manifest is not None and render_fn is not None
            else merged_manifest
        )
        req_version = sql_file.require_manifest_version or self.require_manifest_version
        prefer_compiled = sql_file.prefer_compiled or self.prefer_compiled_sql
        if effective_manifest is not None:
            paired = resolve_paired_bundle_artifacts(
                sql_file.file_path,
                context=context,
                manifest_path=effective_manifest,
                options=BundleLookupOptions(
                    base_path=sql_file.base_path,
                    caller_dir=sql_file._caller_dir,
                    require_manifest_version=req_version,
                    prefer_compiled=prefer_compiled,
                ),
            )
            sql_file._last_bundle_artifact = paired
            self.last_active_bundle = paired.bundle
            self.last_bundle_artifact = paired
            return paired.select_sql(prefer_compiled=prefer_compiled), dict(
                sql_file.variables
            )
        active = resolve_active_bundle(context) if context else None
        raw_sql = sql_file.read_content(context=context, bundle=active)
        self.last_active_bundle = active
        self.last_bundle_artifact = None
        return raw_sql, dict(sql_file.variables)

    def _read_sql_file(
        self,
        provider: SQLFileSource,
        context: Mapping[str, Any],
        bound: Mapping[str, Any],
        *,
        extra_vars: Mapping[str, Any] | None = None,
    ) -> str:
        render_fn = self._path_renderer(context, bound, extra_vars=extra_vars)
        raw_sql, active_bundle, paired_artifact = resolve_file_artifact(
            provider,
            render_fn=render_fn,
            context=context,
        )
        self.last_active_bundle = active_bundle
        self.last_bundle_artifact = paired_artifact
        return raw_sql


class _SQLQueryDecoratedOperator(_SQLCallableMixin, _ops.SQLQueryOperator):
    """``@sql.query`` TaskFlow operator."""

    # ``Any``: the MRO declares ``Sequence[str]`` (DecoratedOperator) and
    # ``Collection[str]`` (BaseSQLOperator); only a permissive annotation
    # satisfies both without a type ignore.
    template_fields: Any = (
        *DecoratedOperator.template_fields,
        *_ops.SQLQueryOperator.template_fields,
    )
    template_fields_renderers: ClassVar[dict[str, str]] = {
        **DecoratedOperator.template_fields_renderers,
        **_ops.SQLQueryOperator.template_fields_renderers,
    }
    custom_operator_name = '@sql.query'


class _SQLAppendDecoratedOperator(_SQLCallableMixin, _ops.SQLAppendOperator):
    """``@sql.append`` TaskFlow operator."""

    template_fields: Any = (
        *DecoratedOperator.template_fields,
        *_ops.SQLAppendOperator.template_fields,
    )
    template_fields_renderers: ClassVar[dict[str, str]] = {
        **DecoratedOperator.template_fields_renderers,
        **_ops.SQLAppendOperator.template_fields_renderers,
    }
    custom_operator_name = '@sql.append'


class _SQLReplaceDecoratedOperator(_SQLCallableMixin, _ops.SQLReplaceOperator):
    """``@sql.replace`` TaskFlow operator."""

    template_fields: Any = (
        *DecoratedOperator.template_fields,
        *_ops.SQLReplaceOperator.template_fields,
    )
    template_fields_renderers: ClassVar[dict[str, str]] = {
        **DecoratedOperator.template_fields_renderers,
        **_ops.SQLReplaceOperator.template_fields_renderers,
    }
    custom_operator_name = '@sql.replace'


class _SQLTruncateDecoratedOperator(_SQLCallableMixin, _ops.SQLTruncateOperator):
    """``@sql.truncate`` TaskFlow operator."""

    template_fields: Any = (
        *DecoratedOperator.template_fields,
        *_ops.SQLTruncateOperator.template_fields,
    )
    template_fields_renderers: ClassVar[dict[str, str]] = {
        **DecoratedOperator.template_fields_renderers,
        **_ops.SQLTruncateOperator.template_fields_renderers,
    }
    custom_operator_name = '@sql.truncate'


class _SQLMergeDecoratedOperator(_SQLCallableMixin, _ops.SQLMergeOperator):
    """``@sql.merge`` TaskFlow operator."""

    template_fields: Any = (
        *DecoratedOperator.template_fields,
        *_ops.SQLMergeOperator.template_fields,
    )
    template_fields_renderers: ClassVar[dict[str, str]] = {
        **DecoratedOperator.template_fields_renderers,
        **_ops.SQLMergeOperator.template_fields_renderers,
    }
    custom_operator_name = '@sql.merge'


class _SQLDeleteInsertDecoratedOperator(
    _SQLCallableMixin, _ops.SQLDeleteInsertOperator
):
    """``@sql.delete_insert`` TaskFlow operator."""

    template_fields: Any = (
        *DecoratedOperator.template_fields,
        *_ops.SQLDeleteInsertOperator.template_fields,
    )
    template_fields_renderers: ClassVar[dict[str, str]] = {
        **DecoratedOperator.template_fields_renderers,
        **_ops.SQLDeleteInsertOperator.template_fields_renderers,
    }
    custom_operator_name = '@sql.delete_insert'


class _SQLDDLDecoratedOperator(_SQLCallableMixin, _ops.SQLToTableOperator):
    """``@sql.ddl`` TaskFlow operator."""

    template_fields: Any = (
        *DecoratedOperator.template_fields,
        *_ops.SQLToTableOperator.template_fields,
    )
    template_fields_renderers: ClassVar[dict[str, str]] = {
        **DecoratedOperator.template_fields_renderers,
        **_ops.SQLToTableOperator.template_fields_renderers,
    }
    custom_operator_name = '@sql.ddl'


class _SQLExtractAndLoadDecoratedOperator(_SQLCallableMixin, _ops.SQLToTableOperator):
    """``@sql.extract_and_load`` TaskFlow operator."""

    template_fields: Any = (
        *DecoratedOperator.template_fields,
        *_ops.SQLToTableOperator.template_fields,
    )
    template_fields_renderers: ClassVar[dict[str, str]] = {
        **DecoratedOperator.template_fields_renderers,
        **_ops.SQLToTableOperator.template_fields_renderers,
    }
    custom_operator_name = '@sql.extract_and_load'


class _SQLExtractAndMergeDecoratedOperator(_SQLCallableMixin, _ops.SQLToTableOperator):
    """``@sql.extract_and_merge`` TaskFlow operator."""

    template_fields: Any = (
        *DecoratedOperator.template_fields,
        *_ops.SQLToTableOperator.template_fields,
    )
    template_fields_renderers: ClassVar[dict[str, str]] = {
        **DecoratedOperator.template_fields_renderers,
        **_ops.SQLToTableOperator.template_fields_renderers,
    }
    custom_operator_name = '@sql.extract_and_merge'


class _SQLDataFrameDecoratedOperator(_SQLCallableMixin, _ops.SQLDataFrameOperator):
    """``@sql.dataframe`` TaskFlow operator."""

    template_fields: Any = (
        *DecoratedOperator.template_fields,
        *_ops.SQLDataFrameOperator.template_fields,
    )
    template_fields_renderers: ClassVar[dict[str, str]] = {
        **DecoratedOperator.template_fields_renderers,
        **_ops.SQLDataFrameOperator.template_fields_renderers,
    }
    custom_operator_name = '@sql.dataframe'


class _SQLRecordsDecoratedOperator(_SQLCallableMixin, _ops.SQLRecordsOperator):
    """``@sql.records`` TaskFlow operator."""

    template_fields: Any = (
        *DecoratedOperator.template_fields,
        *_ops.SQLRecordsOperator.template_fields,
    )
    template_fields_renderers: ClassVar[dict[str, str]] = {
        **DecoratedOperator.template_fields_renderers,
        **_ops.SQLRecordsOperator.template_fields_renderers,
    }
    custom_operator_name = '@sql.records'


class _SQLScalarDecoratedOperator(_SQLCallableMixin, _ops.SQLScalarOperator):
    """``@sql.scalar`` TaskFlow operator."""

    template_fields: Any = (
        *DecoratedOperator.template_fields,
        *_ops.SQLScalarOperator.template_fields,
    )
    template_fields_renderers: ClassVar[dict[str, str]] = {
        **DecoratedOperator.template_fields_renderers,
        **_ops.SQLScalarOperator.template_fields_renderers,
    }
    custom_operator_name = '@sql.scalar'


class _SQLCheckDecoratedOperator(_SQLCallableMixin, _ops.SQLCheckOperator):
    """``@sql.check`` TaskFlow operator."""

    template_fields: Any = (
        *DecoratedOperator.template_fields,
        *_ops.SQLCheckOperator.template_fields,
    )
    template_fields_renderers: ClassVar[dict[str, str]] = {
        **DecoratedOperator.template_fields_renderers,
        **_ops.SQLCheckOperator.template_fields_renderers,
    }
    custom_operator_name = '@sql.check'


class _SQLExportDecoratedOperator(_SQLCallableMixin, _ops._SQLExportOperator):
    """``@sql.export`` TaskFlow operator."""

    template_fields: Any = (
        *DecoratedOperator.template_fields,
        *_ops._SQLExportOperator.template_fields,
    )
    template_fields_renderers: ClassVar[dict[str, str]] = {
        **DecoratedOperator.template_fields_renderers,
        **_ops._SQLExportOperator.template_fields_renderers,
    }
    custom_operator_name = '@sql.export'

    def render_template_fields(
        self, context: Mapping[str, Any], jinja_env: object = None
    ) -> None:
        """Resolve inputs and render declarative fields including ``path``."""
        _SQLCallableMixin.render_template_fields(self, context, jinja_env)
        bound_args = _bound_args(
            self.python_callable, tuple(self.op_args or ()), dict(self.op_kwargs or {})
        )
        rctx = _render_context(
            context, {}, self.template_vars, bound_args, self.source_table
        )
        render_fn = _ops._make_renderer(self, rctx, jinja_env)
        self.path = _ops._render_storage_path(self.path, render_fn)

    def execute(self, context: 'Context') -> Any:  # noqa: ANN401
        """Materialize SQL, render ``sql`` and ``path``, then run export."""
        ctx = cast('Mapping[str, Any]', context)
        fields_rendered = self._fields_rendered
        if not fields_rendered:
            self.render_template_fields(ctx)
        raw_sql, file_vars, bound_args = self._materialize_sql(ctx)
        rctx = _render_context(
            ctx, file_vars, self.template_vars, bound_args, self.source_table
        )
        render_fn = _ops._make_renderer(self, rctx, self._jinja_env)
        self.sql = cast('str', _ops._rv(raw_sql, render_fn))
        if not fields_rendered or _ops._contains_jinja_template(self.path):
            self.path = _ops._render_storage_path(self.path, render_fn)
        raw_pk = getattr(
            self, '_asset_partition_key_template', self.asset_partition_key
        )
        if not fields_rendered and raw_pk is not None:
            self.asset_partition_key = render_asset_partition_key(raw_pk, render_fn)
        return _ops._SQLExportOperator.execute(self, context)


class _SQLLoadDecoratedOperator(DecoratedOperator, _ops._SQLLoadOperator):
    """``@sql.load`` TaskFlow operator."""

    overwrite_rtif_after_execution: bool = True
    template_fields: Any = (*_ops._SQLLoadOperator.template_fields,)
    custom_operator_name = '@sql.load'

    def __init__(
        self,
        *,
        python_callable: _Fn,
        op_args: Sequence[Any] | None = None,
        op_kwargs: Mapping[str, Any] | None = None,
        path: Any = None,  # noqa: ANN401
        **kwargs: Any,  # noqa: ANN401
    ) -> None:
        args = tuple(op_args or ())
        call_kwargs = dict(op_kwargs or {})
        kwargs_to_upstream: dict[str, Any] = {
            'op_args': args,
            'op_kwargs': call_kwargs,
        }
        if path is not None:
            kwargs_to_upstream['path'] = path
        super().__init__(
            python_callable=python_callable,
            op_args=args,
            op_kwargs=call_kwargs,
            kwargs_to_upstream=kwargs_to_upstream,
            _sql_provider=CallableSQL.from_callable(python_callable),
            **kwargs,
        )
        self._fields_rendered: bool = False
        self._jinja_env: object = None

    @property
    def xcom_push(self) -> bool:
        """TaskFlow alias for ``do_xcom_push``."""
        return self.do_xcom_push

    @xcom_push.setter
    def xcom_push(self, value: bool) -> None:
        self.do_xcom_push = value

    def render_template_fields(
        self, context: Mapping[str, Any], jinja_env: object = None
    ) -> None:
        """Resolve inputs and render declarative fields including ``path``."""
        self._jinja_env = jinja_env
        input_render_fn = (
            _ops._make_renderer(self, context, jinja_env) if context else None
        )
        self.op_args = tuple(
            _ops._resolve_inputs(self.op_args, context, input_render_fn)
        )
        self.op_kwargs = dict(
            _ops._resolve_inputs(self.op_kwargs, context, input_render_fn)
        )
        bound_args = _bound_args(self.python_callable, self.op_args, self.op_kwargs)
        self._render_load_fields(context, jinja_env, extra_vars=bound_args)
        self._fields_rendered = True

    def execute(self, context: 'Context') -> str:
        """Resolve the Parquet source path or export ref and load into table."""
        ctx = cast('Mapping[str, Any]', context)
        if not self._fields_rendered:
            self.render_template_fields(ctx)
        if self.path is not None:
            resolved_source = _ops._resolve_xcom(self.path, context)
        else:
            args = tuple(self.op_args or ())
            op_kwargs = dict(self.op_kwargs or {})
            call_context: dict[str, Any] = {**op_kwargs, **dict(ctx)}
            context_merge(cast('Context', call_context), op_kwargs)
            call_kwargs = determine_kwargs(self.python_callable, args, call_context)
            resolved_source = self.python_callable(*args, **call_kwargs)
            if not _file_io.is_export_ref(
                resolved_source
            ) and _ops._contains_jinja_template(resolved_source):
                bound = _bound_args(self.python_callable, args, call_kwargs)
                rctx = _render_context(ctx, {}, self.template_vars, bound, None)
                render_fn = _ops._make_renderer(self, rctx, self._jinja_env)
                resolved_source = _ops._render_storage_path(resolved_source, render_fn)
        return self._execute_resolved_load(resolved_source, context)


def _apply_operator_kwarg_splits(
    cls: type[Any],
    clean: dict[str, Any],
    init_kwargs: dict[str, Any],
    *,
    effective_dry_run: bool,
) -> None:
    """Move planning metadata and table-write options out of template vars."""
    if issubclass(cls, (_ops.BaseSQLOperator, _ops.SQLCheckOperator)):
        for key in (*_PLANNING_METADATA_POP_KEYS, *_BUNDLE_POP_KEYS):
            if key in clean:
                init_kwargs[key] = clean.pop(key)
    if issubclass(cls, _ops.SQLToTableOperator):
        for key in _TABLE_WRITE_POP_KEYS:
            if key in clean:
                init_kwargs[key] = clean.pop(key)
        for key in _TABLE_WRITE_COPY_KEYS:
            if key in clean:
                init_kwargs[key] = clean[key]
    if issubclass(cls, (_ops.SQLToTableOperator, _ops._SQLExportOperator)):
        init_kwargs['dry_run_flag'] = effective_dry_run


def _init_kwargs(
    cls: type[Any],
    template_vars: dict[str, Any],
    output_table: 'Table | None',
    *,
    source_conn: str | None,
    outlet: 'Table | None',
    source_table: 'Table | Sequence[Table] | None',
    dry_run: bool,
    fixed: dict[str, Any] | None,
    no_out: bool,
    planning: Mapping[str, Any] | None = None,
) -> tuple[dict[str, Any], bool]:
    plan = dict(planning or {})
    op_kw, clean, eff_dry, auto_outlets = _prep_op(
        template_vars,
        outlet or output_table,
        dry_run,
        source_table,
        plan.get('sources'),
    )
    multiple_outputs = bool(op_kw.pop('multiple_outputs', False))
    init_kwargs = dict(fixed or {})
    if not no_out and 'output_table' not in init_kwargs:
        init_kwargs['output_table'] = output_table
    init_kwargs['source_conn'] = source_conn
    init_kwargs.update(_pop_exec_opts(clean, source_table))
    _apply_operator_kwarg_splits(cls, clean, init_kwargs, effective_dry_run=eff_dry)
    init_kwargs.update(op_kw)
    init_kwargs.update(plan)
    if issubclass(cls, (_ops.SQLToTableOperator, _ops._SQLLoadOperator)):
        init_kwargs['_airsql_auto_outlets'] = auto_outlets
    init_kwargs['template_vars'] = dict(clean)
    init_kwargs['dynamic_params'] = dict(clean)
    return init_kwargs, multiple_outputs


def _validate_positive_max_age(max_age: object) -> None:
    if not isinstance(max_age, timedelta) or max_age <= timedelta(0):
        raise ValueError(f'max_age must be a positive timedelta, got {max_age!r}')


_PARTIAL_FIELD_VALIDATORS: tuple[tuple[str, Callable[[Any], Any]], ...] = (
    ('dialect', lambda v: resolve_check_dialect(v, None)),
    ('table', _validate_table_arg),
    ('columns', lambda v: _validate_columns_tuple(_normalize_columns(v))),
    ('timestamp_column', _validate_column_name),
    ('max_age', _validate_positive_max_age),
    ('where', _validate_where),
    ('reference_time', _validate_reference_time),
    ('column_timezone', _validate_timezone),
)


def _validate_partial_rule_args(
    defaults: Mapping[str, Any],
    *,
    required: Sequence[str],
    build_rule: Callable[[Mapping[str, Any]], QualityRule],
) -> None:
    """Validate rule arguments at decoration time without connection lookups."""
    if all(defaults.get(key) is not None for key in required):
        build_rule(defaults)
        return
    for key, validator in _PARTIAL_FIELD_VALIDATORS:
        value = defaults.get(key)
        if value is not None:
            validator(value)


def _build_not_null_rule(values: Mapping[str, Any]) -> NotNullRule:
    return NotNullRule(
        table=values['table'],
        columns=_normalize_columns(values['columns']),
        where=values.get('where'),
        allow_empty=bool(values.get('allow_empty', False)),
        dialect=values.get('dialect'),
    )


def _build_unique_rule(values: Mapping[str, Any]) -> UniqueRule:
    return UniqueRule(
        table=values['table'],
        columns=_normalize_columns(values['columns']),
        where=values.get('where'),
        allow_empty=bool(values.get('allow_empty', False)),
        allow_nulls=bool(values.get('allow_nulls', False)),
        dialect=values.get('dialect'),
    )


def _build_freshness_rule(values: Mapping[str, Any]) -> FreshnessRule:
    return FreshnessRule(
        table=values['table'],
        timestamp_column=values['timestamp_column'],
        max_age=values['max_age'],
        where=values.get('where'),
        reference_time=values.get('reference_time'),
        allow_empty=bool(values.get('allow_empty', False)),
        allow_nulls=bool(values.get('allow_nulls', False)),
        column_timezone=values.get('column_timezone'),
        dialect=values.get('dialect'),
    )


def _build_rule_wrapper_sig(
    fn: _Fn,
) -> tuple[inspect.Signature, inspect.Signature, bool]:
    orig_sig = inspect.signature(fn)
    has_var_kw = any(
        p.kind == inspect.Parameter.VAR_KEYWORD for p in orig_sig.parameters.values()
    )
    if 'table' not in orig_sig.parameters and not has_var_kw:
        wrapper_sig = orig_sig.replace(
            parameters=[
                *orig_sig.parameters.values(),
                inspect.Parameter(
                    'table', inspect.Parameter.KEYWORD_ONLY, default=None
                ),
            ]
        )
    else:
        wrapper_sig = orig_sig
    return orig_sig, wrapper_sig, has_var_kw


def _merge_rule_overrides(
    defaults: Mapping[str, Any],
    rule_fields: Sequence[str],
    bound_args: Mapping[str, Any],
    raw_kwargs: Mapping[str, Any],
    *,
    has_var_kw: bool,
) -> dict[str, Any]:
    merged = dict(defaults)
    for field_name in rule_fields:
        if field_name in bound_args:
            val = bound_args[field_name]
        elif has_var_kw and field_name in raw_kwargs:
            val = raw_kwargs[field_name]
        else:
            continue
        if val is not None:
            merged[field_name] = val
    return merged


def _resolve_rule_for_invocation(
    fn: _Fn,
    user_result: object,
    *,
    defaults: Mapping[str, Any],
    rule_fields: Sequence[str],
    build_rule: Callable[[Mapping[str, Any]], QualityRule],
    bound_args: Mapping[str, Any],
    raw_kwargs: Mapping[str, Any],
    has_var_kw: bool,
) -> QualityRule:
    if isinstance(user_result, QualityRule):
        return user_result
    if user_result is not None:
        raise TypeError(
            f'Rule-decorated check {_fname(fn)!r} must return None or a '
            f'QualityRule, got {type(user_result).__name__}. Use @sql.check '
            'for custom SQL strings.'
        )
    merged = _merge_rule_overrides(
        defaults, rule_fields, bound_args, raw_kwargs, has_var_kw=has_var_kw
    )
    return build_rule(merged)


def _make_rule_decorator(
    decorators: 'SQLDecorators',
    *,
    defaults: Mapping[str, Any],
    required: Sequence[str],
    rule_fields: Sequence[str],
    build_rule: Callable[[Mapping[str, Any]], QualityRule],
    conn_id: str | None,
    source_conn: str | None,
    query_params: Mapping[str, Any] | None,
    file_sources: Mapping[str, Any] | None,
    file_check_policy: FileCheckPolicy | None,
    allowed_directories: Sequence[str | Path] | None,
    storage_conn_id: str | None,
    timeout_seconds: float | None,
    template_vars: Mapping[str, object],
) -> Callable[[_Fn], Any]:
    if file_sources is not None and (conn_id or source_conn):
        raise ValueError(
            'Cannot combine file_sources with database conn_id or source_conn.'
        )
    _validate_partial_rule_args(defaults, required=required, build_rule=build_rule)

    from airsql.table import Table  # noqa: PLC0415

    table = defaults.get('table')
    eff_conn = (
        None
        if file_sources is not None
        else (
            conn_id
            or source_conn
            or (table.conn_id if isinstance(table, Table) else None)
        )
    )
    tv_copy = dict(template_vars)
    eff_source_table = cast(
        'Table | Sequence[Table] | None',
        tv_copy.pop('source_table', None)
        or (table if isinstance(table, Table) else None),
    )
    if query_params is not None:
        tv_copy['query_params'] = query_params

    def _decorate(fn: _Fn) -> Any:  # noqa: ANN401
        orig_sig, wrapper_sig, has_var_kw = _build_rule_wrapper_sig(fn)

        @wraps(fn)
        def _wrapper(*args: Any, **kwargs: Any) -> str:  # noqa: ANN401
            bound_all = wrapper_sig.bind_partial(*args, **kwargs)
            bound_all.apply_defaults()
            fn_kwargs = (
                kwargs
                if has_var_kw
                else {k: v for k, v in kwargs.items() if k in orig_sig.parameters}
            )
            user_result = fn(*args, **fn_kwargs)
            rule = _resolve_rule_for_invocation(
                fn,
                user_result,
                defaults=defaults,
                rule_fields=rule_fields,
                build_rule=build_rule,
                bound_args=bound_all.arguments,
                raw_kwargs=kwargs,
                has_var_kw=has_var_kw,
            )
            fallback = (
                _ops._check_conn_dialect(eff_conn)
                if file_sources is None and eff_conn
                else None
            )
            eff_dialect = resolve_check_dialect(
                rule.dialect, rule.table, fallback_dialect=fallback
            )
            return rule.to_sql(dialect=eff_dialect)

        cast('Any', _wrapper).__signature__ = wrapper_sig
        task_dec = SQLDecorators.check(
            decorators,
            conn_id=eff_conn,
            source_table=eff_source_table,
            file_sources=file_sources,
            file_check_policy=file_check_policy,
            allowed_directories=allowed_directories,
            storage_conn_id=storage_conn_id,
            timeout_seconds=timeout_seconds,
            **cast('dict[str, Any]', tv_copy),
        )
        return task_dec(_wrapper)

    return _decorate


class _CheckDecoratorNamespace:
    """Callable namespace exposing ``@sql.check`` and reusable rule helpers."""

    def __init__(self, decorators: 'SQLDecorators') -> None:
        self._decorators = decorators
        bound = SQLDecorators.check.__get__(decorators, type(decorators))
        self.__wrapped__ = bound
        self.__signature__ = inspect.signature(bound)
        self.__name__ = 'check'
        self.__doc__ = bound.__doc__

    def __call__(self, *args: Any, **kwargs: Any) -> 'TaskDecorator':  # noqa: ANN401
        return SQLDecorators.check(self._decorators, *args, **kwargs)

    def not_null(
        self,
        *,
        table: 'Table | str | None' = None,
        columns: str | Sequence[str] | None = None,
        conn_id: str | None = None,
        source_conn: str | None = None,
        where: str | None = None,
        allow_empty: bool = False,
        dialect: CheckDialect | None = None,
        query_params: Mapping[str, Any] | None = None,
        file_sources: Mapping[str, Any] | None = None,
        file_check_policy: FileCheckPolicy | None = None,
        allowed_directories: Sequence[str | Path] | None = None,
        storage_conn_id: str | None = None,
        timeout_seconds: float | None = None,
        **template_vars: object,
    ) -> Callable[[_Fn], Any]:
        """Define a reusable NOT NULL SQL quality check."""
        return _make_rule_decorator(
            self._decorators,
            defaults={
                'table': table,
                'columns': columns,
                'where': where,
                'allow_empty': allow_empty,
                'dialect': dialect,
            },
            required=('table', 'columns'),
            rule_fields=('table', 'columns', 'where', 'allow_empty', 'dialect'),
            build_rule=_build_not_null_rule,
            conn_id=conn_id,
            source_conn=source_conn,
            query_params=query_params,
            file_sources=file_sources,
            file_check_policy=file_check_policy,
            allowed_directories=allowed_directories,
            storage_conn_id=storage_conn_id,
            timeout_seconds=timeout_seconds,
            template_vars=template_vars,
        )

    def unique(
        self,
        *,
        table: 'Table | str | None' = None,
        columns: str | Sequence[str] | None = None,
        conn_id: str | None = None,
        source_conn: str | None = None,
        where: str | None = None,
        allow_empty: bool = False,
        allow_nulls: bool = False,
        dialect: CheckDialect | None = None,
        query_params: Mapping[str, Any] | None = None,
        file_sources: Mapping[str, Any] | None = None,
        file_check_policy: FileCheckPolicy | None = None,
        allowed_directories: Sequence[str | Path] | None = None,
        storage_conn_id: str | None = None,
        timeout_seconds: float | None = None,
        **template_vars: object,
    ) -> Callable[[_Fn], Any]:
        """Define a reusable uniqueness SQL quality check."""
        return _make_rule_decorator(
            self._decorators,
            defaults={
                'table': table,
                'columns': columns,
                'where': where,
                'allow_empty': allow_empty,
                'allow_nulls': allow_nulls,
                'dialect': dialect,
            },
            required=('table', 'columns'),
            rule_fields=(
                'table',
                'columns',
                'where',
                'allow_empty',
                'allow_nulls',
                'dialect',
            ),
            build_rule=_build_unique_rule,
            conn_id=conn_id,
            source_conn=source_conn,
            query_params=query_params,
            file_sources=file_sources,
            file_check_policy=file_check_policy,
            allowed_directories=allowed_directories,
            storage_conn_id=storage_conn_id,
            timeout_seconds=timeout_seconds,
            template_vars=template_vars,
        )

    def freshness(
        self,
        *,
        table: 'Table | str | None' = None,
        timestamp_column: str | None = None,
        max_age: timedelta | None = None,
        conn_id: str | None = None,
        source_conn: str | None = None,
        where: str | None = None,
        reference_time: datetime | None = None,
        allow_empty: bool = False,
        allow_nulls: bool = False,
        column_timezone: str | None = None,
        dialect: CheckDialect | None = None,
        query_params: Mapping[str, Any] | None = None,
        file_sources: Mapping[str, Any] | None = None,
        file_check_policy: FileCheckPolicy | None = None,
        allowed_directories: Sequence[str | Path] | None = None,
        storage_conn_id: str | None = None,
        timeout_seconds: float | None = None,
        **template_vars: object,
    ) -> Callable[[_Fn], Any]:
        """Define a reusable timestamp freshness SQL quality check."""
        return _make_rule_decorator(
            self._decorators,
            defaults={
                'table': table,
                'timestamp_column': timestamp_column,
                'max_age': max_age,
                'where': where,
                'reference_time': reference_time,
                'allow_empty': allow_empty,
                'allow_nulls': allow_nulls,
                'column_timezone': column_timezone,
                'dialect': dialect,
            },
            required=('table', 'timestamp_column', 'max_age'),
            rule_fields=(
                'table',
                'timestamp_column',
                'max_age',
                'where',
                'reference_time',
                'allow_empty',
                'allow_nulls',
                'column_timezone',
                'dialect',
            ),
            build_rule=_build_freshness_rule,
            conn_id=conn_id,
            source_conn=source_conn,
            query_params=query_params,
            file_sources=file_sources,
            file_check_policy=file_check_policy,
            allowed_directories=allowed_directories,
            storage_conn_id=storage_conn_id,
            timeout_seconds=timeout_seconds,
            template_vars=template_vars,
        )


class SQLDecorators:
    """Collection of SQL operation decorators."""

    def __init__(self, sql_files_path: str | None = None) -> None:
        self.sql_files_path = sql_files_path or str(Path.cwd() / 'dags' / 'git_sql')
        self.check = _CheckDecoratorNamespace(self)  # type: ignore[method-assign]

    def _sql_task(
        self,
        cls: type[Any],
        template_vars: dict[str, Any],
        output_table: 'Table | None',
        *,
        source_conn: str | None = None,
        sql_file: str | None = None,
        dry_run: bool = False,
        fixed: dict[str, Any] | None = None,
        outlet: 'Table | None' = None,
        source_table: 'Table | Sequence[Table] | None' = None,
        no_out: bool = False,
        planning: Mapping[str, Any] | None = None,
    ) -> 'TaskDecorator':
        init_kwargs, multiple_outputs = _init_kwargs(
            cls,
            template_vars,
            output_table,
            source_conn=source_conn,
            outlet=outlet,
            source_table=source_table,
            dry_run=dry_run,
            fixed=fixed,
            no_out=no_out,
            planning=planning,
        )
        if sql_file is not None:
            caller = _caller_dir()
            init_kwargs['sql_file'] = sql_file
            init_kwargs['sql_caller_dir'] = None if caller is None else str(caller)
            init_kwargs['sql_search_dirs'] = (
                str(Path.cwd()),
                str(Path.cwd() / 'dags'),
                self.sql_files_path,
            )
        return task_decorator_factory(
            decorated_operator_class=cls,
            multiple_outputs=multiple_outputs,
            **init_kwargs,
        )

    @staticmethod
    def _d(
        op_cls: type[Any],
        out: 'Table',
        df: object,
        dry: bool,
        ekw: dict[str, Any],
        fx: dict[str, Any],
    ) -> Callable[..., Any]:
        def dec(fn: _Fn) -> _Fn:
            @wraps(fn)
            def wrap(*args: object, **kw: object) -> object:
                op_kw, dyn, eff_dry, auto_outlets = _prep_op(ekw, out, dry)
                op_kw.setdefault('task_id', _fname(fn))
                base: dict[str, Any] = {
                    'dataframe': df,
                    'output_table': out,
                    'dry_run_flag': eff_dry,
                    'dynamic_params': dyn,
                    '_airsql_auto_outlets': auto_outlets,
                }
                if df is None:
                    base['dataframe_callable'] = fn
                    base['op_args'] = args
                    base['op_kwargs'] = kw
                return op_cls(**base, **fx, **op_kw)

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
        *,
        mode: 'modes.WriteMode | None' = None,
        deferrable: bool = False,
        durable: bool = True,
        poll_interval: float = 4.0,
        cancel_on_kill: bool = True,
        sources: 'Mapping[str, Table] | None' = None,
        execution_engine: 'str | ConnectorCapabilities | Table | None' = None,
        authored_dialect: str | None = None,
        execution_dialect: str | None = None,
        asset_partition_key: AssetPartitionKeyInput = None,
        **template_vars: object,
    ) -> 'TaskDecorator':
        if output_table is None:
            raise ValueError('output_table is required for @sql.query')
        _ops._resolve_query_mode(mode, pre_truncate=pre_truncate)
        return self._sql_task(
            _SQLQueryDecoratedOperator,
            template_vars,
            output_table,
            source_conn=source_conn,
            sql_file=sql_file,
            dry_run=dry_run,
            fixed=_with_exec_opts(
                {
                    'pre_truncate': pre_truncate,
                    'mode': mode,
                    'asset_partition_key': asset_partition_key,
                },
                deferrable=deferrable,
                durable=durable,
                poll_interval=poll_interval,
                cancel_on_kill=cancel_on_kill,
            ),
            source_table=source_table,
            planning=_planning_kwargs(
                sources, execution_engine, authored_dialect, execution_dialect
            ),
        )

    def append(
        self,
        output_table: 'Table',
        source_conn: str | None = None,
        sql_file: str | None = None,
        dry_run: bool = False,
        source_table: 'Table | Sequence[Table] | None' = None,
        *,
        deferrable: bool = False,
        durable: bool = True,
        poll_interval: float = 4.0,
        cancel_on_kill: bool = True,
        sources: 'Mapping[str, Table] | None' = None,
        execution_engine: 'str | ConnectorCapabilities | Table | None' = None,
        authored_dialect: str | None = None,
        execution_dialect: str | None = None,
        asset_partition_key: AssetPartitionKeyInput = None,
        **template_vars: object,
    ) -> 'TaskDecorator':
        return self._sql_task(
            _SQLAppendDecoratedOperator,
            template_vars,
            output_table,
            source_conn=source_conn,
            sql_file=sql_file,
            dry_run=dry_run,
            fixed=_with_exec_opts(
                {'asset_partition_key': asset_partition_key},
                deferrable=deferrable,
                durable=durable,
                poll_interval=poll_interval,
                cancel_on_kill=cancel_on_kill,
            ),
            source_table=source_table,
            planning=_planning_kwargs(
                sources, execution_engine, authored_dialect, execution_dialect
            ),
        )

    def replace(
        self,
        output_table: 'Table',
        source_conn: str | None = None,
        sql_file: str | None = None,
        method: str = 'replace',
        dry_run: bool = False,
        source_table: 'Table | Sequence[Table] | None' = None,
        *,
        writer_lock: modes.WriterLockMode = 'serialize',
        allow_empty_snapshot: bool = True,
        deferrable: bool = False,
        durable: bool = True,
        poll_interval: float = 4.0,
        cancel_on_kill: bool = True,
        sources: 'Mapping[str, Table] | None' = None,
        execution_engine: 'str | ConnectorCapabilities | Table | None' = None,
        authored_dialect: str | None = None,
        execution_dialect: str | None = None,
        asset_partition_key: AssetPartitionKeyInput = None,
        checks: 'CheckInput | Sequence[CheckInput] | None' = None,
        post_publish_checks: 'CheckInput | Sequence[CheckInput] | None' = None,
        publication_strategy: modes.PublicationStrategy = 'auto',
        staging_schema: str | None = None,
        staging_dataset: str | None = None,
        validation_timeout: float | None = None,
        approval_token: 'ApprovalTokenInput' = None,
        approval_secret_key: bytes | None = None,
        staged_validation: 'StagedValidationConfig | None' = None,
        **template_vars: object,
    ) -> 'TaskDecorator':
        if method not in {'replace', 'truncate', 'reader_safe'}:
            raise ValueError(
                f"Invalid replace method '{method}': "
                "expected 'replace', 'truncate', or 'reader_safe'"
            )
        if method != 'reader_safe' and (
            writer_lock != 'serialize' or allow_empty_snapshot is not True
        ):
            raise ValueError(
                'writer_lock and allow_empty_snapshot are only valid '
                "when method='reader_safe'"
            )
        cls = (
            _SQLTruncateDecoratedOperator
            if method == 'truncate'
            else _SQLReplaceDecoratedOperator
        )
        base_fixed: dict[str, Any] = {'asset_partition_key': asset_partition_key}
        if method == 'reader_safe':
            base_fixed.update({
                'replace_mode': 'reader_safe',
                'replace_writer_lock': writer_lock,
                'allow_empty_snapshot': allow_empty_snapshot,
            })
        base_fixed.update(
            _staged_replace_kwargs(
                checks=checks,
                post_publish_checks=post_publish_checks,
                publication_strategy=publication_strategy,
                staging_schema=staging_schema,
                staging_dataset=staging_dataset,
                validation_timeout=validation_timeout,
                approval_token=approval_token,
                approval_secret_key=approval_secret_key,
                staged_validation=staged_validation,
            )
        )
        return self._sql_task(
            cls,
            template_vars,
            output_table,
            source_conn=source_conn,
            sql_file=sql_file,
            dry_run=dry_run,
            fixed=_with_exec_opts(
                base_fixed,
                deferrable=deferrable,
                durable=durable,
                poll_interval=poll_interval,
                cancel_on_kill=cancel_on_kill,
            ),
            source_table=source_table,
            planning=_planning_kwargs(
                sources, execution_engine, authored_dialect, execution_dialect
            ),
        )

    def truncate(
        self,
        output_table: 'Table',
        source_conn: str | None = None,
        sql_file: str | None = None,
        dry_run: bool = False,
        source_table: 'Table | Sequence[Table] | None' = None,
        *,
        deferrable: bool = False,
        durable: bool = True,
        poll_interval: float = 4.0,
        cancel_on_kill: bool = True,
        sources: 'Mapping[str, Table] | None' = None,
        execution_engine: 'str | ConnectorCapabilities | Table | None' = None,
        authored_dialect: str | None = None,
        execution_dialect: str | None = None,
        asset_partition_key: AssetPartitionKeyInput = None,
        **template_vars: object,
    ) -> 'TaskDecorator':
        return self._sql_task(
            _SQLTruncateDecoratedOperator,
            template_vars,
            output_table,
            source_conn=source_conn,
            sql_file=sql_file,
            dry_run=dry_run,
            fixed=_with_exec_opts(
                {'asset_partition_key': asset_partition_key},
                deferrable=deferrable,
                durable=durable,
                poll_interval=poll_interval,
                cancel_on_kill=cancel_on_kill,
            ),
            source_table=source_table,
            planning=_planning_kwargs(
                sources, execution_engine, authored_dialect, execution_dialect
            ),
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
        *,
        deferrable: bool = False,
        durable: bool = True,
        poll_interval: float = 4.0,
        cancel_on_kill: bool = True,
        sources: 'Mapping[str, Table] | None' = None,
        execution_engine: 'str | ConnectorCapabilities | Table | None' = None,
        authored_dialect: str | None = None,
        execution_dialect: str | None = None,
        asset_partition_key: AssetPartitionKeyInput = None,
        **template_vars: object,
    ) -> 'TaskDecorator':
        fixed = _with_exec_opts(
            {
                'conflict_columns': conflict_columns,
                'update_columns': update_columns,
                'pre_truncate': pre_truncate,
                'update_where': update_where,
                'asset_partition_key': asset_partition_key,
            },
            deferrable=deferrable,
            durable=durable,
            poll_interval=poll_interval,
            cancel_on_kill=cancel_on_kill,
        )
        return self._sql_task(
            _SQLMergeDecoratedOperator,
            template_vars,
            output_table,
            source_conn=source_conn,
            sql_file=sql_file,
            dry_run=dry_run,
            fixed=fixed,
            source_table=source_table,
            planning=_planning_kwargs(
                sources, execution_engine, authored_dialect, execution_dialect
            ),
        )

    def delete_insert(
        self,
        output_table: 'Table',
        delete_where: str,
        source_conn: str | None = None,
        sql_file: str | None = None,
        dry_run: bool = False,
        source_table: 'Table | Sequence[Table] | None' = None,
        *,
        deferrable: bool = False,
        durable: bool = True,
        poll_interval: float = 4.0,
        cancel_on_kill: bool = True,
        sources: 'Mapping[str, Table] | None' = None,
        execution_engine: 'str | ConnectorCapabilities | Table | None' = None,
        authored_dialect: str | None = None,
        execution_dialect: str | None = None,
        asset_partition_key: AssetPartitionKeyInput = None,
        **template_vars: object,
    ) -> 'TaskDecorator':
        return self._sql_task(
            _SQLDeleteInsertDecoratedOperator,
            template_vars,
            output_table,
            source_conn=source_conn,
            sql_file=sql_file,
            dry_run=dry_run,
            fixed=_with_exec_opts(
                {
                    'delete_where': delete_where,
                    'asset_partition_key': asset_partition_key,
                },
                deferrable=deferrable,
                durable=durable,
                poll_interval=poll_interval,
                cancel_on_kill=cancel_on_kill,
            ),
            source_table=source_table,
            planning=_planning_kwargs(
                sources, execution_engine, authored_dialect, execution_dialect
            ),
        )

    def ddl(
        self,
        output_table: 'Table | None' = None,
        source_conn: str | None = None,
        sql_file: str | None = None,
        dry_run: bool = False,
        source_table: 'Table | Sequence[Table] | None' = None,
        *,
        deferrable: bool = False,
        durable: bool = True,
        poll_interval: float = 4.0,
        cancel_on_kill: bool = True,
        sources: 'Mapping[str, Table] | None' = None,
        execution_engine: 'str | ConnectorCapabilities | Table | None' = None,
        authored_dialect: str | None = None,
        execution_dialect: str | None = None,
        asset_partition_key: AssetPartitionKeyInput = None,
        **template_vars: object,
    ) -> 'TaskDecorator':
        fixed = _with_exec_opts(
            {
                'output_table': None,
                'ddl_output_table': output_table,
                'mode': modes.ExecuteDDL(),
                'asset_partition_key': asset_partition_key,
            },
            deferrable=deferrable,
            durable=durable,
            poll_interval=poll_interval,
            cancel_on_kill=cancel_on_kill,
        )
        if (
            output_table is not None
            and output_table.location
            and 'location' not in template_vars
        ):
            fixed['location'] = output_table.location
        return self._sql_task(
            _SQLDDLDecoratedOperator,
            template_vars,
            output_table,
            source_conn=source_conn,
            sql_file=sql_file,
            dry_run=dry_run,
            fixed=fixed,
            source_table=source_table,
            no_out=True,
            planning=_planning_kwargs(
                sources, execution_engine, authored_dialect, execution_dialect
            ),
        )

    @staticmethod
    def load_dataframe(
        output_table: 'Table',
        timestamp_column: str | None = None,
        if_exists: str = 'append',
        dataframe: object = None,
        dry_run: bool = False,
        *,
        deferrable: bool = False,
        durable: bool = True,
        poll_interval: float = 4.0,
        cancel_on_kill: bool = True,
        job_timeout_ms: int | None = None,
        asset_partition_key: AssetPartitionKeyInput = None,
        **extra_kwargs: object,
    ) -> Callable[..., Any]:
        fx = _with_exec_opts(
            {
                'timestamp_column': timestamp_column,
                'if_exists': if_exists,
                'asset_partition_key': asset_partition_key,
            },
            deferrable=deferrable,
            durable=durable,
            poll_interval=poll_interval,
            cancel_on_kill=cancel_on_kill,
        )
        fx['job_timeout_ms'] = job_timeout_ms
        return SQLDecorators._d(
            _ops.DataFrameLoadOperator,
            output_table,
            dataframe,
            dry_run,
            extra_kwargs,
            fx,
        )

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
        *,
        deferrable: bool = False,
        durable: bool = True,
        poll_interval: float = 4.0,
        cancel_on_kill: bool = True,
        job_timeout_ms: int | None = None,
        asset_partition_key: AssetPartitionKeyInput = None,
        **extra_kwargs: object,
    ) -> Callable[..., Any]:
        fx = _with_exec_opts(
            {
                'conflict_columns': conflict_columns,
                'update_columns': update_columns,
                'timestamp_column': timestamp_column,
                'pre_truncate': pre_truncate,
                'update_where': update_where,
                'asset_partition_key': asset_partition_key,
            },
            deferrable=deferrable,
            durable=durable,
            poll_interval=poll_interval,
            cancel_on_kill=cancel_on_kill,
        )
        fx['job_timeout_ms'] = job_timeout_ms
        return SQLDecorators._d(
            _ops.DataFrameMergeOperator,
            output_table,
            dataframe,
            dry_run,
            extra_kwargs,
            fx,
        )

    def dataframe(
        self,
        source_conn: str | None = None,
        sql_file: str | None = None,
        source_table: 'Table | Sequence[Table] | None' = None,
        *,
        df_type: DataFrameType = 'pandas',
        deferrable: bool = False,
        durable: bool = True,
        poll_interval: float = 4.0,
        cancel_on_kill: bool = True,
        sources: 'Mapping[str, Table] | None' = None,
        execution_engine: 'str | ConnectorCapabilities | Table | None' = None,
        authored_dialect: str | None = None,
        execution_dialect: str | None = None,
        **template_vars: object,
    ) -> 'TaskDecorator':
        """Execute a SQL query and return a pandas or Polars DataFrame.

        Args:
            source_conn: Airflow connection ID for the source database.
            sql_file: Optional path to a SQL file relative to the caller.
            source_table: Optional source table(s) for lineage tracking.
            df_type: Target DataFrame engine (``'pandas'`` or ``'polars'``).
                Selecting ``'polars'`` lazily requires the optional
                ``airsql[polars]`` extra and is supported on ``postgres``,
                ``bigquery``, ``trino``, and ``duckdb`` backends. When
                ``do_xcom_push=True`` in an Airflow task context, a fast
                XCom/serde probe guards against unserializable Polars payloads.
            deferrable: Enable deferrable execution for BigQuery queries.
            durable: Enable durable job checkpointing for BigQuery queries.
            poll_interval: Polling interval in seconds for deferrable queries.
            cancel_on_kill: Cancel remote BigQuery jobs when the task is killed.
            sources: Optional mapping of logical names to source tables.
            execution_engine: Optional planner execution engine override.
            authored_dialect: Optional SQL dialect of the authored query.
            execution_dialect: Optional target SQL dialect override.
            **template_vars: Template variables rendered into the SQL query.

        Returns:
            A TaskFlow decorator producing a ``SQLDataFrameOperator`` task.
        """
        validated_df_type = validate_df_type(df_type)
        return self._sql_task(
            _SQLDataFrameDecoratedOperator,
            template_vars,
            None,
            source_conn=source_conn,
            sql_file=sql_file,
            fixed=_with_exec_opts(
                {'df_type': validated_df_type},
                deferrable=deferrable,
                durable=durable,
                poll_interval=poll_interval,
                cancel_on_kill=cancel_on_kill,
            ),
            source_table=source_table,
            no_out=True,
            planning=_planning_kwargs(
                sources, execution_engine, authored_dialect, execution_dialect
            ),
        )

    def records(
        self,
        source_conn: str | None = None,
        sql_file: str | None = None,
        *,
        as_dict: bool = True,
        source_table: 'Table | Sequence[Table] | None' = None,
        deferrable: bool = False,
        durable: bool = True,
        poll_interval: float = 4.0,
        cancel_on_kill: bool = True,
        sources: 'Mapping[str, Table] | None' = None,
        execution_engine: 'str | ConnectorCapabilities | Table | None' = None,
        authored_dialect: str | None = None,
        execution_dialect: str | None = None,
        **template_vars: object,
    ) -> 'TaskDecorator':
        return self._sql_task(
            _SQLRecordsDecoratedOperator,
            template_vars,
            None,
            source_conn=source_conn,
            sql_file=sql_file,
            fixed=_with_exec_opts(
                {'as_dict': as_dict},
                deferrable=deferrable,
                durable=durable,
                poll_interval=poll_interval,
                cancel_on_kill=cancel_on_kill,
            ),
            source_table=source_table,
            no_out=True,
            planning=_planning_kwargs(
                sources, execution_engine, authored_dialect, execution_dialect
            ),
        )

    def scalar(
        self,
        source_conn: str | None = None,
        sql_file: str | None = None,
        source_table: 'Table | Sequence[Table] | None' = None,
        *,
        deferrable: bool = False,
        durable: bool = True,
        poll_interval: float = 4.0,
        cancel_on_kill: bool = True,
        sources: 'Mapping[str, Table] | None' = None,
        execution_engine: 'str | ConnectorCapabilities | Table | None' = None,
        authored_dialect: str | None = None,
        execution_dialect: str | None = None,
        **template_vars: object,
    ) -> 'TaskDecorator':
        return self._sql_task(
            _SQLScalarDecoratedOperator,
            template_vars,
            None,
            source_conn=source_conn,
            sql_file=sql_file,
            fixed=_with_exec_opts(
                deferrable=deferrable,
                durable=durable,
                poll_interval=poll_interval,
                cancel_on_kill=cancel_on_kill,
            ),
            source_table=source_table,
            no_out=True,
            planning=_planning_kwargs(
                sources, execution_engine, authored_dialect, execution_dialect
            ),
        )

    def check(
        self,
        conn_id: str | None = None,
        source_conn: str | None = None,
        sql_file: str | None = None,
        source_table: 'Table | Sequence[Table] | None' = None,
        *,
        deferrable: bool = False,
        durable: bool = True,
        poll_interval: float = 4.0,
        cancel_on_kill: bool = True,
        sources: 'Mapping[str, Table] | None' = None,
        execution_engine: 'str | ConnectorCapabilities | Table | None' = None,
        authored_dialect: str | None = None,
        execution_dialect: str | None = None,
        timeout_seconds: float | None = None,
        file_sources: Mapping[str, Any] | None = None,
        file_check_policy: FileCheckPolicy | None = None,
        allowed_directories: Sequence[str | Path] | None = None,
        storage_conn_id: str | None = None,
        **template_vars: object,
    ) -> 'TaskDecorator':
        """Define a database or file-backed SQL data quality check task.

        For database checks, pass ``conn_id`` (or ``source_conn``). For local or
        object-storage file checks powered by the optional ``airsql[datafusion]``
        extra, pass ``file_sources`` (and optionally ``file_check_policy``,
        ``allowed_directories``, and ``storage_conn_id``) without ``conn_id``.
        Reusable rule decorators are also exposed on the instance as
        ``@sql.check.not_null``, ``@sql.check.unique``, and
        ``@sql.check.freshness``.
        """
        if file_sources is not None and (conn_id or source_conn):
            raise ValueError(
                'Cannot combine file_sources with database conn_id or source_conn.'
            )
        extra_fixed: dict[str, Any] = {}
        if timeout_seconds is not None:
            extra_fixed['timeout_seconds'] = timeout_seconds
        if file_sources is not None:
            extra_fixed['file_sources'] = file_sources
        if file_check_policy is not None:
            extra_fixed['file_check_policy'] = file_check_policy
        if allowed_directories is not None:
            extra_fixed['allowed_directories'] = allowed_directories
        if storage_conn_id is not None:
            extra_fixed['storage_conn_id'] = storage_conn_id
        fixed = _with_exec_opts(
            extra_fixed or None,
            deferrable=deferrable,
            durable=durable,
            poll_interval=poll_interval,
            cancel_on_kill=cancel_on_kill,
        )
        return self._sql_task(
            _SQLCheckDecoratedOperator,
            template_vars,
            None,
            source_conn=None if file_sources is not None else (conn_id or source_conn),
            sql_file=sql_file,
            fixed=fixed,
            source_table=source_table,
            no_out=True,
            planning=_planning_kwargs(
                sources, execution_engine, authored_dialect, execution_dialect
            ),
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
        *,
        deferrable: bool = False,
        durable: bool = True,
        poll_interval: float = 4.0,
        cancel_on_kill: bool = True,
        sources: 'Mapping[str, Table] | None' = None,
        execution_engine: 'str | ConnectorCapabilities | Table | None' = None,
        authored_dialect: str | None = None,
        execution_dialect: str | None = None,
        asset_partition_key: AssetPartitionKeyInput = None,
        **template_vars: object,
    ) -> 'TaskDecorator':
        mode = modes.Merge(
            tuple(conflict_columns),
            tuple(update_columns) if update_columns is not None else None,
            update_where=update_where,
        )
        return self._sql_task(
            _SQLExtractAndMergeDecoratedOperator,
            template_vars,
            output_table,
            source_conn=source_conn,
            sql_file=sql_file,
            dry_run=dry_run,
            fixed=_with_exec_opts(
                {
                    'mode': mode,
                    'timestamp_column': timestamp_column,
                    'asset_partition_key': asset_partition_key,
                },
                deferrable=deferrable,
                durable=durable,
                poll_interval=poll_interval,
                cancel_on_kill=cancel_on_kill,
            ),
            source_table=source_table,
            planning=_planning_kwargs(
                sources, execution_engine, authored_dialect, execution_dialect
            ),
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
        *,
        deferrable: bool = False,
        durable: bool = True,
        poll_interval: float = 4.0,
        cancel_on_kill: bool = True,
        sources: 'Mapping[str, Table] | None' = None,
        execution_engine: 'str | ConnectorCapabilities | Table | None' = None,
        authored_dialect: str | None = None,
        execution_dialect: str | None = None,
        asset_partition_key: AssetPartitionKeyInput = None,
        **template_vars: object,
    ) -> 'TaskDecorator':
        if (mode := _ops._IF_EXISTS_MODES.get(if_exists)) is None:
            raise ValueError(
                f"Invalid if_exists '{if_exists}': expected one of {list(_ops._IF_EXISTS_MODES)}"
            )
        return self._sql_task(
            _SQLExtractAndLoadDecoratedOperator,
            template_vars,
            output_table,
            source_conn=source_conn,
            sql_file=sql_file,
            dry_run=dry_run,
            fixed=_with_exec_opts(
                {
                    'mode': mode,
                    'timestamp_column': timestamp_column,
                    'asset_partition_key': asset_partition_key,
                },
                deferrable=deferrable,
                durable=durable,
                poll_interval=poll_interval,
                cancel_on_kill=cancel_on_kill,
            ),
            source_table=source_table,
            planning=_planning_kwargs(
                sources, execution_engine, authored_dialect, execution_dialect
            ),
        )

    def export(
        self,
        path: 'StoragePathLike',
        source_conn: str | None = None,
        sql_file: str | None = None,
        source_table: 'Table | Sequence[Table] | None' = None,
        *,
        storage_conn_id: str | None = None,
        batch_size: int = 50_000,
        max_rows_per_file: int | None = None,
        shard_size_mb: float | None = None,
        compression: str | None = 'snappy',
        dry_run: bool = False,
        asset_partition_key: AssetPartitionKeyInput = None,
        **template_vars: object,
    ) -> 'TaskDecorator':
        """Stream SQL query results from Postgres or BigQuery into Parquet files.

        The decorated function returns a SQL string or :class:`airsql.File`
        unless ``sql_file`` is supplied. At runtime the task returns a compact
        export reference mapping suitable for passing via XCom into
        :meth:`load`.

        Args:
            path: Destination file URI, glob/sharded pattern, local path, or
                :class:`airflow.sdk.ObjectStoragePath`. Supports Jinja templates.
            source_conn: Airflow connection ID for the source database. Inferred
                from ``source_table`` when omitted and ``source_table`` is a
                single :class:`airsql.Table`.
            sql_file: Optional path to a ``.sql`` file (with or without suffix).
            source_table: Optional source :class:`airsql.Table` (or sequence) for
                lineage inlets and default ``source_conn`` inference.
            storage_conn_id: Optional Airflow connection ID for remote object
                storage authentication.
            batch_size: Number of rows fetched per streaming batch.
            max_rows_per_file: Optional row limit per Parquet shard.
            shard_size_mb: Optional approximate uncompressed/written size limit
                per Parquet shard in MiB.
            compression: Parquet compression codec (``'snappy'``, ``'zstd'``,
                ``'gzip'``, ``'brotli'``, ``'lz4'``, ``'none'``, or ``None``).
            dry_run: When ``True``, validate query metadata without writing any
                Parquet objects.
            **template_vars: Additional Jinja template variables, Airflow
                operator kwargs (e.g. ``task_id``, ``retries``, ``outlets``),
                or execution options (e.g. ``query_params``, ``location``).

        Returns:
            An Airflow TaskFlow decorator producing an export reference dict.
        """
        return self._sql_task(
            _SQLExportDecoratedOperator,
            template_vars,
            None,
            source_conn=source_conn,
            sql_file=sql_file,
            dry_run=dry_run,
            fixed={
                'path': path,
                'storage_conn_id': storage_conn_id,
                'batch_size': batch_size,
                'max_rows_per_file': max_rows_per_file,
                'shard_size_mb': shard_size_mb,
                'compression': compression,
                'asset_partition_key': asset_partition_key,
            },
            source_table=source_table,
            no_out=True,
        )

    def load(
        self,
        output_table: 'Table',
        path: Any = None,  # noqa: ANN401
        *,
        if_exists: str = 'append',
        storage_conn_id: str | None = None,
        batch_size: int = 50_000,
        create_if_missing: bool = True,
        create_if_empty: bool = True,
        evolve_schema: bool = False,
        timestamp_column: str | None = None,
        dry_run: bool = False,
        asset_partition_key: AssetPartitionKeyInput = None,
        **extra_kwargs: object,
    ) -> 'TaskDecorator':
        """Stream Parquet object(s) into a PostgreSQL or BigQuery table.

        Pass ``path`` directly (URI, glob, sequence of paths,
        :class:`airflow.sdk.ObjectStoragePath`, export reference dict, or XCom
        argument), or omit ``path`` and return the source from the decorated
        function. When ``path`` is provided explicitly on the decorator, the
        decorated function body is not invoked (consistent with ``sql_file=``
        on SQL decorators).

        Args:
            output_table: Target :class:`airsql.Table` to load into.
            path: Optional Parquet source path, sequence of paths, export
                reference mapping, or ``XComArg``. When provided, the decorated
                function body is not invoked; when omitted, the decorated
                function is called once per attempt to produce it.
            if_exists: Target write behavior (``'append'``, ``'replace'``,
                ``'truncate'``, or ``'fail'``).
            storage_conn_id: Optional Airflow connection ID for remote object
                storage authentication.
            batch_size: Number of rows streamed per write batch.
            create_if_missing: Create ``output_table`` when it does not exist.
            create_if_empty: Create ``output_table`` even when input Parquet
                files contain zero rows.
            evolve_schema: Allow additive schema evolution when loading into an
                existing table.
            timestamp_column: Optional column name populated with the current
                UTC load timestamp (and recorded in logical transformation
                metadata).
            dry_run: When ``True``, validate options and source reference
                without reading files or writing rows.
            **extra_kwargs: Additional Airflow operator kwargs (e.g.
                ``task_id``, ``retries``, ``pool``, ``inlets``, ``outlets``),
                execution options (``location``, ``lock_timeout``,
                ``statement_timeout``, ``job_timeout_ms``, ``priority``,
                ``maximum_bytes_billed``), or template variables.

        Returns:
            An Airflow TaskFlow decorator returning ``str(output_table)``.
        """
        op_kw, clean, eff_dry, auto_outlets = _prep_op(
            dict(extra_kwargs), output_table, dry_run
        )
        multiple_outputs = bool(op_kw.pop('multiple_outputs', False))
        init_kwargs: dict[str, Any] = {
            'output_table': output_table,
            'path': path,
            'if_exists': if_exists,
            'storage_conn_id': storage_conn_id,
            'batch_size': batch_size,
            'create_if_missing': create_if_missing,
            'create_if_empty': create_if_empty,
            'evolve_schema': evolve_schema,
            'timestamp_column': timestamp_column,
            'dry_run_flag': eff_dry,
            'asset_partition_key': asset_partition_key,
            '_airsql_auto_outlets': auto_outlets,
        }
        for key in _LOAD_EXEC_KEYS:
            if key in clean:
                init_kwargs[key] = clean.pop(key)
        init_kwargs.update(op_kw)
        init_kwargs['template_vars'] = dict(clean)
        init_kwargs['dynamic_params'] = dict(clean)
        return task_decorator_factory(
            decorated_operator_class=_SQLLoadDecoratedOperator,
            multiple_outputs=multiple_outputs,
            **init_kwargs,
        )


if TYPE_CHECKING:

    class _TypedSQLDecorators(SQLDecorators):
        check: _CheckDecoratorNamespace  # type: ignore[assignment]


sql = cast('_TypedSQLDecorators', SQLDecorators())

__all__ = ['SQLDecorators', '_sanitize_airflow_params', 'sql']
