"""Lazy DataFrame engine helpers for optional Polars support."""

from __future__ import annotations

import inspect
import json
from typing import TYPE_CHECKING, Any, Literal, cast

from airsql._extras import require_module

if TYPE_CHECKING:
    from collections.abc import Mapping, Sequence

__all__ = [
    'POLARS_SUPPORTED_BACKENDS',
    'VALID_DF_TYPES',
    'DataFrameType',
    'guard_polars_xcom_handoff',
    'is_polars_xcom_serialization_supported',
    'polars_from_arrow',
    'polars_from_rows',
    'read_backend_dataframe',
    'require_polars',
    'supports_hook_get_df_polars',
    'validate_df_type',
]

type DataFrameType = Literal['pandas', 'polars']
VALID_DF_TYPES: frozenset[str] = frozenset({'pandas', 'polars'})
POLARS_SUPPORTED_BACKENDS: tuple[str, ...] = (
    'postgres',
    'bigquery',
    'trino',
    'duckdb',
)

_DEFAULT_XCOM_CLASSES: frozenset[str] = frozenset({
    'airflow.sdk.bases.xcom.BaseXCom',
    'airflow.providers.common.io.xcom.backend.XComObjectStorageBackend',
})


def validate_df_type(df_type: object) -> DataFrameType:
    """Validate that ``df_type`` is ``'pandas'`` or ``'polars'``."""
    if isinstance(df_type, str) and df_type in VALID_DF_TYPES:
        return cast('DataFrameType', df_type)
    valid = ', '.join(sorted(VALID_DF_TYPES))
    raise ValueError(f'Unsupported df_type {df_type!r}. Expected one of: {valid}.')


def require_polars(*, feature: str) -> Any:  # noqa: ANN401
    """Import ``polars`` lazily or raise an actionable ``MissingExtraError``."""
    return require_module('polars', extra='polars', package='polars', feature=feature)


def _has_explicit_df_type_param(fn: object) -> bool:
    if not callable(fn):
        return False
    try:
        params = inspect.signature(fn).parameters
    except (TypeError, ValueError):
        return False
    param = params.get('df_type')
    if param is None:
        return False
    return param.kind in {
        inspect.Parameter.POSITIONAL_OR_KEYWORD,
        inspect.Parameter.KEYWORD_ONLY,
    }


def supports_hook_get_df_polars(hook: object) -> bool:
    """Return True iff ``hook.get_df`` exposes an explicit ``df_type`` parameter."""
    return _has_explicit_df_type_param(getattr(hook, 'get_df', None))


def polars_from_arrow(table: Any, *, feature: str) -> Any:  # noqa: ANN401
    """Convert an Arrow table to a Polars DataFrame without pandas."""
    pl = require_polars(feature=feature)
    df = pl.from_arrow(table)
    if not isinstance(df, pl.DataFrame):
        raise TypeError(
            f'{feature} expected polars.DataFrame from Arrow conversion, '
            f'got {type(df).__name__}.'
        )
    return df


def polars_from_rows(
    rows: Sequence[Sequence[Any]],
    columns: Sequence[str],
    *,
    feature: str,
) -> Any:  # noqa: ANN401
    """Build a Polars DataFrame directly from DB-API rows without pandas."""
    pl = require_polars(feature=feature)
    if not columns:
        return pl.DataFrame()
    col_list = list(columns)
    if not rows:
        return pl.DataFrame(schema=col_list, orient='row')
    return pl.DataFrame(rows, schema=col_list, orient='row')


def read_backend_dataframe(
    backend: Any,  # noqa: ANN401
    sql: str,
    *,
    params: Mapping[str, Any] | None = None,
    df_type: DataFrameType = 'pandas',
    context: Mapping[str, Any] | None = None,
    durable: bool = True,
    is_bigquery: bool = False,
) -> Any:  # noqa: ANN401
    """Dispatch ``backend.read_dataframe`` while preserving legacy pandas calls."""
    validated = validate_df_type(df_type)
    if validated == 'pandas':
        if is_bigquery:
            return backend.read_dataframe(
                sql, params=params, context=context, durable=durable
            )
        return backend.read_dataframe(sql, params=params)
    require_polars(feature=f'{type(backend).__name__}.read_dataframe')
    read_fn = getattr(backend, 'read_dataframe', None)
    if not callable(read_fn) or not _has_explicit_df_type_param(read_fn):
        dialect = getattr(backend, 'dialect', 'unknown')
        supported = ', '.join(POLARS_SUPPORTED_BACKENDS)
        raise TypeError(
            f'{type(backend).__name__} (dialect={dialect!r}) does not support '
            f"df_type='polars'. Supported backends: {supported}."
        )
    if is_bigquery:
        return read_fn(
            sql,
            params=params,
            df_type='polars',
            context=context,
            durable=durable,
        )
    return read_fn(sql, params=params, df_type='polars')


def _resolve_active_xcom_cls() -> type | None:
    try:
        from airflow.sdk.execution_time.xcom import XCom  # noqa: PLC0415
    except (ImportError, AttributeError):
        pass
    else:
        if isinstance(XCom, type):
            return XCom
    try:
        from airflow.sdk.bases.xcom import BaseXCom  # noqa: PLC0415
    except (ImportError, AttributeError):
        return None
    return BaseXCom if isinstance(BaseXCom, type) else None


def _is_custom_xcom_backend(xcom_cls: type) -> bool:
    qual = f'{xcom_cls.__module__}.{xcom_cls.__qualname__}'
    if qual in _DEFAULT_XCOM_CLASSES:
        return False
    for base in xcom_cls.__mro__:
        if base is object:
            break
        if f'{base.__module__}.{base.__qualname__}' in _DEFAULT_XCOM_CLASSES:
            return False
        if 'serialize_value' in base.__dict__:
            return True
    return False


def is_polars_xcom_serialization_supported(
    sample_df: Any | None = None,  # noqa: ANN401
) -> tuple[bool, str | None]:
    """Return ``(supported, reason)`` for Airflow XCom serialization of Polars."""
    xcom_cls = _resolve_active_xcom_cls()
    if xcom_cls is not None and _is_custom_xcom_backend(xcom_cls):
        return True, None
    try:
        pl = require_polars(feature='Polars XCom serialization check')
        from airflow.sdk.serde import deserialize, serialize  # noqa: PLC0415

        probe = (
            sample_df.head(1)
            if sample_df is not None
            else pl.DataFrame({'_probe': [1]})
        )
        if not isinstance(probe, pl.DataFrame):
            return (
                False,
                f'TypeError: expected polars.DataFrame, got {type(probe).__name__}',
            )
        encoded = serialize(probe)
        payload = json.dumps(encoded)
        restored = deserialize(json.loads(payload))
    except Exception as exc:  # noqa: BLE001
        return False, f'{type(exc).__name__}: {exc}'
    if not isinstance(restored, pl.DataFrame):
        return (
            False,
            'TypeError: Airflow serde did not deserialize back to '
            f'polars.DataFrame (got {type(restored).__name__})',
        )
    return True, None


def guard_polars_xcom_handoff(
    df: Any,  # noqa: ANN401
    *,
    do_xcom_push: bool,
    context: Mapping[str, Any] | None,
) -> None:
    """Fail fast before Airflow tries to push an unserializable Polars DataFrame."""
    if not do_xcom_push:
        return
    if not context or ('ti' not in context and 'task_instance' not in context):
        return
    supported, reason = is_polars_xcom_serialization_supported(df)
    if supported:
        return
    raise TypeError(
        'Cannot push a polars.DataFrame via Airflow XCom because the active '
        f'XCom/serde stack cannot round-trip it ({reason}). Options: '
        '(1) set do_xcom_push=False for in-process consumption, '
        '(2) export to Parquet with @sql.export and pass the Parquet file '
        'reference via XCom (recommended for large datasets), or '
        "(3) use df_type='pandas' (default) or configure a custom "
        'Polars-capable XCom backend / Airflow serializer plugin.'
    )
