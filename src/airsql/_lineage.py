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
            _build_dataset(a, deps, schemas)
            for a in inputs
            if not is_transient_staging_uri(a.uri)
        ],
        outputs=[
            _build_dataset(a, deps, schemas)
            for a in outputs
            if not is_transient_staging_uri(a.uri)
        ],
    )


__all__ = ['build_openlineage_facets', 'is_transient_staging_uri']
