"""Multi-source asset partition alignment helpers for Apache Airflow >= 3.4."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from typing import Any, Final

from airflow.sdk import Asset

from airsql._assets import (
    MAX_PARTITION_KEY_LENGTH,
    MIN_AIRFLOW_PARTITION_VERSION,
    MIN_TASK_SDK_PARTITION_VERSION,
    AssetPartitionKeyInput,
    UnsupportedAirflowPartitioningError,
    _validate_concrete_key,
    installed_airflow_version,
    require_asset_partition_keys,
    supports_asset_partition_keys,
)
from airsql.table import Table

DAILY_PARTITION_KEY_FORMAT: Final[str] = '%Y-%m-%d'
HOURLY_PARTITION_KEY_FORMAT: Final[str] = '%Y-%m-%dT%H:%M:%S'
COMPACT_HOURLY_PARTITION_KEY_FORMAT: Final[str] = '%Y-%m-%dT%H'

type AssetLike = Asset | Table

_HOURS_PER_DAY: Final[int] = 24
_MAX_MISSING_HOURS: Final[int] = 23

_REQUIRED_SDK_SYMBOLS: Final[tuple[str, ...]] = (
    'AssetAll',
    'CronPartitionTimetable',
    'DayWindow',
    'IdentityMapper',
    'MinimumCount',
    'PartitionedAssetTimetable',
    'RollupMapper',
    'StartOfDayMapper',
    'StartOfHourMapper',
    'WaitForAll',
)

__all__ = [
    'COMPACT_HOURLY_PARTITION_KEY_FORMAT',
    'DAILY_PARTITION_KEY_FORMAT',
    'HOURLY_PARTITION_KEY_FORMAT',
    'MAX_PARTITION_KEY_LENGTH',
    'MIN_AIRFLOW_PARTITION_VERSION',
    'MIN_TASK_SDK_PARTITION_VERSION',
    'AssetLike',
    'AssetPartitionKeyInput',
    'UnsupportedAirflowPartitioningError',
    'align_daily_assets',
    'align_hourly_to_daily_rollup',
    'align_partitioned_assets',
    'as_partitioned_asset',
    'daily_partition_mapper',
    'daily_partition_schedule',
    'extract_partition_key',
    'hourly_partition_schedule',
    'hourly_to_daily_rollup_mapper',
    'identity_partition_mapper',
    'require_asset_partition_keys',
    'require_partition_alignment',
    'supports_asset_partition_keys',
    'supports_partition_alignment',
]


def _load_partition_sdk(*, feature: str = 'Partition alignment') -> dict[str, Any]:
    """Lazily load Airflow 3.4+ partitioning SDK symbols."""
    try:
        from airflow import sdk  # noqa: PLC0415
    except ImportError as exc:
        raise UnsupportedAirflowPartitioningError(
            feature=feature,
            installed_airflow_version=installed_airflow_version(),
            missing_api='airflow.sdk',
            detail=str(exc),
        ) from exc

    loaded: dict[str, Any] = {}
    missing: list[str] = []
    for name in _REQUIRED_SDK_SYMBOLS:
        attr = getattr(sdk, name, None)
        if attr is None:
            missing.append(f'airflow.sdk.{name}')
        else:
            loaded[name] = attr
    if missing:
        raise UnsupportedAirflowPartitioningError(
            feature=feature,
            installed_airflow_version=installed_airflow_version(),
            missing_api=', '.join(missing),
        )
    return loaded


def supports_partition_alignment() -> bool:
    """Return True when the installed Airflow SDK supports partition alignment."""
    try:
        _load_partition_sdk()
    except (UnsupportedAirflowPartitioningError, ImportError):
        return False
    return True


def require_partition_alignment(*, feature: str = 'Partition alignment') -> None:
    """Raise ``UnsupportedAirflowPartitioningError`` if alignment APIs are missing."""
    _load_partition_sdk(feature=feature)


def _require_non_empty_str(value: object, *, name: str) -> str:
    if not isinstance(value, str) or not value.strip():
        raise ValueError(f'{name} must be a non-empty string.')
    return value


def as_partitioned_asset(source: AssetLike) -> Asset:
    """Convert an AirSQL ``Table`` or Airflow ``Asset`` to an ``Asset``."""
    if isinstance(source, Asset):
        return source
    if isinstance(source, Table):
        return source.as_asset()
    raise TypeError(f'Expected Asset or Table, got {type(source).__name__}.')


def _normalize_sources(
    sources: Sequence[AssetLike],
    *,
    label: str = 'sources',
) -> list[Asset]:
    if not sources:
        raise ValueError(f'{label} must not be empty.')
    assets: list[Asset] = []
    seen_uris: set[str] = set()
    for source in sources:
        asset = as_partitioned_asset(source)
        if asset.uri in seen_uris:
            raise ValueError(f'Duplicate asset URI in {label}: {asset.uri}')
        seen_uris.add(asset.uri)
        assets.append(asset)
    return assets


def _normalize_asset_mapping[T](
    mapping: Mapping[AssetLike, T],
    *,
    allowed_uris: set[str],
    label: str,
) -> dict[Asset, T]:
    normalized: dict[Asset, T] = {}
    seen_uris: set[str] = set()
    for raw_source, value in mapping.items():
        asset = as_partitioned_asset(raw_source)
        if asset.uri in seen_uris:
            raise ValueError(f'Duplicate asset URI in {label}: {asset.uri}')
        if asset.uri not in allowed_uris:
            raise ValueError(
                f'{label} contains asset URI not present in sources: {asset.uri}'
            )
        seen_uris.add(asset.uri)
        normalized[asset] = value
    return normalized


def _resolve_rollup_wait_policy(
    sdk: Mapping[str, Any],
    *,
    wait_policy: Any,  # noqa: ANN401
    min_hours: int | None,
    max_missing_hours: int | None,
) -> Any:  # noqa: ANN401
    specified = sum(
        item is not None for item in (wait_policy, min_hours, max_missing_hours)
    )
    if specified > 1:
        raise ValueError(
            'Specify at most one of wait_policy, min_hours, or max_missing_hours.'
        )
    if min_hours is not None:
        if (
            isinstance(min_hours, bool)
            or not isinstance(min_hours, int)
            or not (1 <= min_hours <= _HOURS_PER_DAY)
        ):
            raise ValueError(
                f'min_hours must be an int between 1 and {_HOURS_PER_DAY}, '
                f'got {min_hours!r}.'
            )
        return sdk['MinimumCount'](min_hours)
    if max_missing_hours is not None:
        if (
            isinstance(max_missing_hours, bool)
            or not isinstance(max_missing_hours, int)
            or not (1 <= max_missing_hours <= _MAX_MISSING_HOURS)
        ):
            raise ValueError(
                f'max_missing_hours must be an int between 1 and '
                f'{_MAX_MISSING_HOURS}, got {max_missing_hours!r}.'
            )
        return sdk['MinimumCount'](-max_missing_hours)
    if wait_policy is not None:
        return wait_policy
    return sdk['WaitForAll']()


def identity_partition_mapper(
    *,
    max_downstream_keys: int | None = None,
) -> Any:  # noqa: ANN401
    """Build an Airflow ``IdentityMapper``."""
    sdk = _load_partition_sdk(feature='identity_partition_mapper')
    return sdk['IdentityMapper'](max_downstream_keys=max_downstream_keys)


def daily_partition_mapper(
    *,
    input_format: str = DAILY_PARTITION_KEY_FORMAT,
    output_format: str = DAILY_PARTITION_KEY_FORMAT,
    timezone: str = 'UTC',
    max_downstream_keys: int | None = None,
) -> Any:  # noqa: ANN401
    """Build an Airflow ``StartOfDayMapper`` with validated format strings."""
    _require_non_empty_str(input_format, name='input_format')
    _require_non_empty_str(output_format, name='output_format')
    _require_non_empty_str(timezone, name='timezone')
    sdk = _load_partition_sdk(feature='daily_partition_mapper')
    return sdk['StartOfDayMapper'](
        timezone=timezone,
        input_format=input_format,
        output_format=output_format,
        max_downstream_keys=max_downstream_keys,
    )


def hourly_to_daily_rollup_mapper(
    *,
    input_format: str = HOURLY_PARTITION_KEY_FORMAT,
    output_format: str = DAILY_PARTITION_KEY_FORMAT,
    timezone: str = 'UTC',
    wait_policy: Any = None,  # noqa: ANN401
    min_hours: int | None = None,
    max_missing_hours: int | None = None,
    max_downstream_keys: int | None = None,
) -> Any:  # noqa: ANN401
    """Build an Airflow ``RollupMapper`` aggregating hourly keys into daily keys."""
    _require_non_empty_str(input_format, name='input_format')
    _require_non_empty_str(output_format, name='output_format')
    _require_non_empty_str(timezone, name='timezone')
    sdk = _load_partition_sdk(feature='hourly_to_daily_rollup_mapper')
    policy = _resolve_rollup_wait_policy(
        sdk,
        wait_policy=wait_policy,
        min_hours=min_hours,
        max_missing_hours=max_missing_hours,
    )
    upstream_mapper = sdk['StartOfDayMapper'](
        timezone=timezone,
        input_format=input_format,
        output_format=output_format,
    )
    return sdk['RollupMapper'](
        upstream_mapper=upstream_mapper,
        window=sdk['DayWindow'](),
        wait_policy=policy,
        max_downstream_keys=max_downstream_keys,
    )


def align_partitioned_assets(
    sources: Sequence[AssetLike],
    *,
    mappers: Mapping[AssetLike, Any] | None = None,
    default_mapper: Any = None,  # noqa: ANN401
    batch_asset_events: bool = True,
) -> Any:  # noqa: ANN401
    """Build a validated Airflow ``PartitionedAssetTimetable`` over ``sources``."""
    sdk = _load_partition_sdk(feature='align_partitioned_assets')
    assets = _normalize_sources(sources, label='sources')
    source_uris = {asset.uri for asset in assets}
    mapper_cfg = (
        _normalize_asset_mapping(
            mappers,
            allowed_uris=source_uris,
            label='mappers',
        )
        if mappers is not None
        else {}
    )
    condition = sdk['AssetAll'](*assets) if len(assets) > 1 else assets[0]
    timetable = sdk['PartitionedAssetTimetable'](
        assets=condition,
        partition_mapper_config=mapper_cfg,
        default_partition_mapper=(
            default_mapper if default_mapper is not None else sdk['IdentityMapper']()
        ),
        batch_asset_events=batch_asset_events,
    )
    validate = getattr(timetable, 'validate', None)
    if callable(validate):
        validate()
    return timetable


def align_daily_assets(
    sources: Sequence[AssetLike],
    *,
    input_format: str | Mapping[AssetLike, str] = DAILY_PARTITION_KEY_FORMAT,
    output_format: str = DAILY_PARTITION_KEY_FORMAT,
    timezone: str = 'UTC',
    identity: bool = False,
) -> Any:  # noqa: ANN401
    """Align one or more sources onto daily partitions."""
    if identity and isinstance(input_format, Mapping):
        raise ValueError('input_format mapping cannot be combined with identity=True.')
    if identity:
        return align_partitioned_assets(
            sources,
            default_mapper=identity_partition_mapper(),
            batch_asset_events=True,
        )
    assets = _normalize_sources(sources, label='sources')
    if isinstance(input_format, Mapping):
        source_uris = {asset.uri for asset in assets}
        fmt_by_asset = _normalize_asset_mapping(
            input_format,
            allowed_uris=source_uris,
            label='input_format',
        )
        fmt_by_uri = {asset.uri: fmt for asset, fmt in fmt_by_asset.items()}
        mappers: dict[AssetLike, Any] = {
            asset: daily_partition_mapper(
                input_format=fmt_by_uri.get(asset.uri, DAILY_PARTITION_KEY_FORMAT),
                output_format=output_format,
                timezone=timezone,
            )
            for asset in assets
        }
        return align_partitioned_assets(
            assets,
            mappers=mappers,
            batch_asset_events=True,
        )
    shared = daily_partition_mapper(
        input_format=input_format,
        output_format=output_format,
        timezone=timezone,
    )
    return align_partitioned_assets(
        assets,
        mappers=dict.fromkeys(assets, shared),
        default_mapper=shared,
        batch_asset_events=True,
    )


def align_hourly_to_daily_rollup(  # noqa: PLR0913
    *,
    hourly_sources: Sequence[AssetLike],
    daily_sources: Sequence[AssetLike] = (),
    hourly_input_format: str = HOURLY_PARTITION_KEY_FORMAT,
    daily_input_format: str = DAILY_PARTITION_KEY_FORMAT,
    output_format: str = DAILY_PARTITION_KEY_FORMAT,
    timezone: str = 'UTC',
    wait_policy: Any = None,  # noqa: ANN401
    min_hours: int | None = None,
    max_missing_hours: int | None = None,
) -> Any:  # noqa: ANN401
    """Align hourly sources (via rollup) with optional daily sources onto daily keys."""
    hourly_assets = _normalize_sources(hourly_sources, label='hourly_sources')
    daily_assets = (
        _normalize_sources(daily_sources, label='daily_sources')
        if daily_sources
        else []
    )
    overlap = {asset.uri for asset in hourly_assets} & {
        asset.uri for asset in daily_assets
    }
    if overlap:
        raise ValueError(
            'Asset URIs cannot appear in both hourly_sources and daily_sources: '
            f'{sorted(overlap)}'
        )
    hourly_mapper = hourly_to_daily_rollup_mapper(
        input_format=hourly_input_format,
        output_format=output_format,
        timezone=timezone,
        wait_policy=wait_policy,
        min_hours=min_hours,
        max_missing_hours=max_missing_hours,
    )
    mappers: dict[AssetLike, Any] = dict.fromkeys(hourly_assets, hourly_mapper)
    if daily_assets:
        daily_mapper = daily_partition_mapper(
            input_format=daily_input_format,
            output_format=output_format,
            timezone=timezone,
        )
        for asset in daily_assets:
            mappers[asset] = daily_mapper
    return align_partitioned_assets(
        [*hourly_assets, *daily_assets],
        mappers=mappers,
        batch_asset_events=True,
    )


def daily_partition_schedule(
    cron: str = '0 0 * * *',
    *,
    timezone: str = 'UTC',
    key_format: str = DAILY_PARTITION_KEY_FORMAT,
    run_offset: int | None = None,
    run_immediately: bool = False,
) -> Any:  # noqa: ANN401
    """Build an Airflow ``CronPartitionTimetable`` emitting daily partition keys."""
    sdk = _load_partition_sdk(feature='daily_partition_schedule')
    return sdk['CronPartitionTimetable'](
        cron,
        timezone=timezone,
        key_format=key_format,
        run_offset=run_offset,
        run_immediately=run_immediately,
    )


def hourly_partition_schedule(
    cron: str = '0 * * * *',
    *,
    timezone: str = 'UTC',
    key_format: str = HOURLY_PARTITION_KEY_FORMAT,
    run_offset: int | None = None,
    run_immediately: bool = False,
) -> Any:  # noqa: ANN401
    """Build an Airflow ``CronPartitionTimetable`` emitting hourly partition keys."""
    sdk = _load_partition_sdk(feature='hourly_partition_schedule')
    return sdk['CronPartitionTimetable'](
        cron,
        timezone=timezone,
        key_format=key_format,
        run_offset=run_offset,
        run_immediately=run_immediately,
    )


def extract_partition_key(
    context: Mapping[str, Any],
    *,
    required: bool = False,
) -> str | None:
    """Extract and validate ``partition_key`` from task context or ``dag_run``."""
    raw = context.get('partition_key')
    if raw is None:
        raw = getattr(context.get('dag_run'), 'partition_key', None)
    if raw is None:
        if required:
            raise ValueError('Missing partition_key in Airflow task context')
        return None
    return _validate_concrete_key(raw, allow_template=False)
