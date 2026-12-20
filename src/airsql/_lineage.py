"""Optional OpenLineage facet extraction for AirSQL Asset URIs."""

from collections.abc import Callable, Mapping, Sequence
from importlib import import_module
from typing import TYPE_CHECKING, Any
from urllib.parse import urlsplit

if TYPE_CHECKING:
    from airflow.sdk import Asset

_AIRSQL_SUBPARTS = 2
_TRANSIENT_STAGING_MARKERS: tuple[str, ...] = ('_airsql_xjoin_', '_airsql_xstg_')
type _OLDeps = tuple[
    Callable[..., Any],
    Callable[..., Any],
    Callable[..., Any] | None,
    Callable[..., Any] | None,
]


def _parse_asset_uri(uri: str) -> tuple[str, str]:
    parsed = urlsplit(uri)
    path = parsed.path.lstrip('/')
    if parsed.scheme == 'airsql':
        parts = path.split('/', 1)
        if len(parts) == _AIRSQL_SUBPARTS and parsed.netloc:
            return f'airsql://{parsed.netloc}/{parts[0]}', parts[1]
    if parsed.scheme and parsed.netloc:
        return f'{parsed.scheme}://{parsed.netloc}', path
    if parsed.scheme:
        return f'{parsed.scheme}://', path
    return uri, uri


def _import_openlineage() -> _OLDeps | None:
    try:
        ev = import_module('openlineage.client.event_v2')
        ext = import_module('airflow.providers.openlineage.extractors.base')
        dataset_cls, lineage_cls = ev.Dataset, ext.OperatorLineage
    except (ImportError, AttributeError):
        return None
    schema_cls: Callable[..., Any] | None = None
    field_cls: Callable[..., Any] | None = None
    try:
        sd = import_module('openlineage.client.facet_v2.schema_dataset')
        schema_cls, field_cls = sd.SchemaDatasetFacet, sd.SchemaField
    except (ImportError, AttributeError):
        try:
            compat = import_module('airflow.providers.common.compat.openlineage.facet')
            schema_cls = compat.SchemaDatasetFacet
            field_cls = compat.SchemaDatasetFacetFields
        except (ImportError, AttributeError):
            pass
    return dataset_cls, lineage_cls, schema_cls, field_cls


def _build_dataset(
    asset: 'Asset',
    deps: _OLDeps,
    schemas: Mapping[str, Mapping[str, str]] | None,
) -> object:
    dataset_cls, _, schema_cls, field_cls = deps
    ns, name = _parse_asset_uri(asset.uri)
    col_map = (schemas.get(asset.uri) or schemas.get(name)) if schemas else None
    if col_map and schema_cls is not None and field_cls is not None:
        fields = [field_cls(name=col, type=dtype) for col, dtype in col_map.items()]
        return dataset_cls(
            namespace=ns,
            name=name,
            facets={'schema': schema_cls(fields=fields)},
        )
    return dataset_cls(namespace=ns, name=name)


def _filter_and_dedup_assets(assets: Sequence['Asset']) -> list['Asset']:
    seen: set[str] = set()
    result: list[Asset] = []
    for asset in assets:
        if is_transient_staging_uri(asset.uri) or asset.uri in seen:
            continue
        seen.add(asset.uri)
        result.append(asset)
    return result


def schema_map_from_fields(
    fields: Sequence[Mapping[str, Any]] | None,
) -> dict[str, str]:
    """Build a column-name to type mapping from schema field dictionaries."""
    if not fields:
        return {}
    out: dict[str, str] = {}
    for item in fields:
        if not isinstance(item, Mapping):
            continue
        name = item.get('name')
        dtype = item.get('type') or item.get('field_type')
        if isinstance(name, str) and name and isinstance(dtype, str) and dtype:
            out[name] = str(dtype)
    return out


def _collect_table_schemas(item: object, out: dict[str, dict[str, str]]) -> None:
    if item is None:
        return
    if isinstance(item, Sequence) and not isinstance(
        item, (str, bytes, bytearray, Mapping)
    ):
        for child in item:
            _collect_table_schemas(child, out)
        return
    fields = getattr(item, 'schema_fields', None)
    get_uri = getattr(item, 'get_asset_uri', None)
    if (
        isinstance(fields, Sequence)
        and not isinstance(fields, (str, bytes, bytearray))
        and fields
        and callable(get_uri)
    ):
        col_map = schema_map_from_fields(fields)
        if col_map:
            out[get_uri()] = col_map


def extract_table_schemas(*tables: object) -> dict[str, dict[str, str]]:
    """Extract Asset URI to column-schema mappings from table-like objects."""
    out: dict[str, dict[str, str]] = {}
    for table in tables:
        _collect_table_schemas(table, out)
    return out


def is_transient_staging_uri(uri: str) -> bool:
    """Return True when ``uri`` refers to an internal transient staging artifact."""
    path = urlsplit(uri).path or uri
    return any(marker in path for marker in _TRANSIENT_STAGING_MARKERS)


def build_openlineage_facets(
    inputs: Sequence['Asset'],
    outputs: Sequence['Asset'],
    *,
    schemas: Mapping[str, Mapping[str, str]] | None = None,
) -> object | None:
    """Build Airflow OperatorLineage facets when OpenLineage packages are installed."""
    deps = _import_openlineage()
    if deps is None:
        return None
    _, lineage_cls, _, _ = deps
    return lineage_cls(
        inputs=[
            _build_dataset(a, deps, schemas) for a in _filter_and_dedup_assets(inputs)
        ],
        outputs=[
            _build_dataset(a, deps, schemas) for a in _filter_and_dedup_assets(outputs)
        ],
    )


__all__ = [
    'build_openlineage_facets',
    'extract_table_schemas',
    'is_transient_staging_uri',
    'schema_map_from_fields',
]
