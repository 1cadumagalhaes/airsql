"""Optional OpenLineage facet extraction for AirSQL Asset URIs."""

from collections.abc import Callable, Iterable, Mapping, Sequence
from importlib import import_module
from typing import TYPE_CHECKING, Any
from urllib.parse import urlsplit

if TYPE_CHECKING:
    from airflow.sdk import Asset

    from airsql.analysis.types import SchemaCatalogInput

_AIRSQL_SUBPARTS = 2
_TRANSIENT_STAGING_MARKERS: tuple[str, ...] = ('_airsql_xjoin_', '_airsql_xstg_')
_COLUMN_LINEAGE_MODULES: tuple[str, ...] = (
    'openlineage.client.facet_v2.column_lineage_dataset',
    'openlineage.client.generated.column_lineage_dataset',
    'airflow.providers.common.compat.openlineage.facet',
)
type _OLDeps = tuple[
    Callable[..., Any],
    Callable[..., Any],
    Callable[..., Any] | None,
    Callable[..., Any] | None,
]
type _OLColumnDeps = tuple[
    Callable[..., Any],
    Callable[..., Any],
    Callable[..., Any],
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


def _is_usable_ol_callable(obj: object) -> bool:
    return callable(obj) and getattr(obj, '__name__', '') != 'create_no_op'


def _import_openlineage_column_lineage() -> _OLColumnDeps | None:
    for module_name in _COLUMN_LINEAGE_MODULES:
        try:
            mod = import_module(module_name)
            facet_cls = mod.ColumnLineageDatasetFacet
            fields_cls = mod.Fields
            input_field_cls = mod.InputField
        except (ImportError, AttributeError):
            continue
        if not (
            _is_usable_ol_callable(facet_cls)
            and _is_usable_ol_callable(fields_cls)
            and _is_usable_ol_callable(input_field_cls)
        ):
            continue
        transform_cls = getattr(mod, 'Transformation', None)
        if not _is_usable_ol_callable(transform_cls):
            transform_cls = None
        return facet_cls, fields_cls, input_field_cls, transform_cls
    return None


def _sanitize(value: str) -> str:
    from airsql.planner.capabilities import redact_secrets  # noqa: PLC0415

    return redact_secrets(value)


def _attr_or_key(obj: object, key: str) -> object:
    if isinstance(obj, Mapping):
        return obj.get(key)
    return getattr(obj, key, None)


def _format_source_name(source: object) -> str:
    if isinstance(source, str):
        return source.strip()
    if isinstance(source, Mapping):
        parts = [
            str(part)
            for key in ('catalog', 'schema', 'name')
            if (part := source.get(key)) is not None and str(part)
        ]
        if parts:
            return '.'.join(parts)
        qname = source.get('qualified_name')
        return qname.strip() if isinstance(qname, str) else ''
    qname = getattr(source, 'qualified_name', None)
    return qname.strip() if isinstance(qname, str) else ''


def _build_uri_lookup(
    logical_sources: Iterable[object],
    source_uris: Mapping[str, str] | None,
) -> dict[str, str]:
    lookup: dict[str, str] = {}
    for src in logical_sources:
        asset_uri = _attr_or_key(src, 'asset_uri')
        if (
            not isinstance(asset_uri, str)
            or not asset_uri
            or is_transient_staging_uri(asset_uri)
        ):
            continue
        ident_name = _format_source_name(_attr_or_key(src, 'identifier'))
        if ident_name:
            lookup[ident_name] = asset_uri
        binding_name = _attr_or_key(src, 'binding_name')
        if isinstance(binding_name, str) and binding_name:
            lookup[binding_name] = asset_uri
    if source_uris:
        lookup.update({
            key: uri
            for key, uri in source_uris.items()
            if isinstance(key, str) and key and isinstance(uri, str) and uri
        })
    return lookup


def _resolve_edge_endpoint(
    edge: object,
    uri_lookup: Mapping[str, str],
    default_namespace: str | None,
) -> tuple[str, str, str, str, str] | None:
    output_column = _attr_or_key(edge, 'output_column')
    source_column = _attr_or_key(edge, 'source_column')
    source_name = _format_source_name(_attr_or_key(edge, 'source'))
    transformation = _attr_or_key(edge, 'transformation') or 'direct'
    if (
        not isinstance(output_column, str)
        or not output_column
        or not isinstance(source_column, str)
        or not source_column
        or not source_name
        or transformation == 'unknown'
    ):
        return None
    edge_uri = _attr_or_key(edge, 'source_uri')
    binding_name = _attr_or_key(edge, 'binding_name')
    resolved_uri = (
        (edge_uri if isinstance(edge_uri, str) and edge_uri else None)
        or uri_lookup.get(source_name)
        or (
            uri_lookup.get(binding_name)
            if isinstance(binding_name, str) and binding_name
            else None
        )
    )
    if is_transient_staging_uri(resolved_uri or '') or is_transient_staging_uri(
        source_name
    ):
        return None
    if resolved_uri:
        ns, name = _parse_asset_uri(resolved_uri)
    elif default_namespace:
        ns, name = default_namespace, source_name
    else:
        return None
    return (
        _sanitize(output_column),
        _sanitize(ns),
        _sanitize(name),
        _sanitize(source_column),
        str(transformation),
    )


def _extract_lineage_inputs(
    column_lineage: object,
) -> tuple[Sequence[object], Iterable[object]]:
    edges_attr = getattr(column_lineage, 'edges', None)
    if isinstance(edges_attr, Sequence) and not isinstance(
        edges_attr, (str, bytes, bytearray)
    ):
        logical_sources = getattr(column_lineage, 'logical_sources', ())
        if isinstance(logical_sources, Iterable) and not isinstance(
            logical_sources, (str, bytes, bytearray, Mapping)
        ):
            return edges_attr, logical_sources
        return edges_attr, ()
    if isinstance(column_lineage, Sequence) and not isinstance(
        column_lineage, (str, bytes, bytearray)
    ):
        return column_lineage, ()
    return (), ()


def _build_transformation(
    transform_cls: Callable[..., Any] | None,
    t_type: str,
    t_sub: str,
) -> object | None:
    if transform_cls is None:
        return None
    try:
        return transform_cls(type=t_type, subtype=t_sub)
    except TypeError:
        try:
            return transform_cls(type=t_type)
        except TypeError:
            try:
                return transform_cls()
            except TypeError:
                return None


def _build_input_field(
    input_field_cls: Callable[..., Any],
    ns: str,
    name: str,
    col: str,
    t_obj: object | None,
) -> object:
    if t_obj is not None:
        try:
            return input_field_cls(
                namespace=ns,
                name=name,
                field=col,
                transformations=[t_obj],
            )
        except TypeError:
            pass
    return input_field_cls(namespace=ns, name=name, field=col)


def _build_fields_entry(
    fields_cls: Callable[..., Any],
    input_fields: list[object],
    transformation_type: str,
) -> object:
    try:
        return fields_cls(
            inputFields=input_fields,
            transformationDescription='',
            transformationType=transformation_type,
        )
    except TypeError:
        return fields_cls(inputFields=input_fields)


def _build_dataset(
    asset: 'Asset',
    deps: _OLDeps,
    schemas: Mapping[str, Mapping[str, str]] | None,
    *,
    column_lineage_facet: object | None = None,
) -> object:
    dataset_cls, _, schema_cls, field_cls = deps
    ns, name = _parse_asset_uri(asset.uri)
    facets: dict[str, Any] = {}
    col_map = (schemas.get(asset.uri) or schemas.get(name)) if schemas else None
    if col_map and schema_cls is not None and field_cls is not None:
        fields = [field_cls(name=col, type=dtype) for col, dtype in col_map.items()]
        facets['schema'] = schema_cls(fields=fields)
    if column_lineage_facet is not None:
        facets['columnLineage'] = column_lineage_facet
    if facets:
        return dataset_cls(namespace=ns, name=name, facets=facets)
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


def build_column_lineage_facet(
    column_lineage: object,
    *,
    source_uris: Mapping[str, str] | None = None,
    default_namespace: str | None = None,
) -> object | None:
    """Build an OpenLineage ``ColumnLineageDatasetFacet`` when available."""
    ol_col_deps = _import_openlineage_column_lineage()
    if ol_col_deps is None:
        return None
    facet_cls, fields_cls, input_field_cls, transform_cls = ol_col_deps
    edges, logical_sources = _extract_lineage_inputs(column_lineage)
    if not edges:
        return None
    uri_lookup = _build_uri_lookup(logical_sources, source_uris)
    deduped: set[tuple[str, str, str, str, str]] = set()
    for edge in edges:
        resolved = _resolve_edge_endpoint(edge, uri_lookup, default_namespace)
        if resolved is not None:
            deduped.add(resolved)
    if not deduped:
        return None
    grouped: dict[str, list[tuple[str, str, str, str]]] = {}
    for out_col, ns, name, col, transform_kind in sorted(deduped):
        grouped.setdefault(out_col, []).append((ns, name, col, transform_kind))
    fields: dict[str, object] = {}
    for out_col, items in grouped.items():
        input_fields: list[object] = []
        has_computed = False
        for ns, name, col, transform_kind in items:
            if transform_kind == 'direct':
                t_type, t_sub = 'DIRECT', 'IDENTITY'
            else:
                has_computed = True
                t_type, t_sub = 'DIRECT', 'TRANSFORMATION'
            t_obj = _build_transformation(transform_cls, t_type, t_sub)
            input_fields.append(
                _build_input_field(input_field_cls, ns, name, col, t_obj)
            )
        transformation_type = 'TRANSFORMATION' if has_computed else 'IDENTITY'
        fields[out_col] = _build_fields_entry(
            fields_cls, input_fields, transformation_type
        )
    return facet_cls(fields=fields) if fields else None


def _resolve_asset_class(
    inputs: Sequence['Asset'],
    outputs: Sequence['Asset'],
) -> Callable[..., Any] | None:
    if inputs:
        return type(inputs[0])
    if outputs:
        return type(outputs[0])
    try:
        asset_cls = import_module('airflow.sdk').Asset
    except (ImportError, AttributeError):
        return None
    return asset_cls if callable(asset_cls) else None


def _merge_traced_inputs(
    inputs: Sequence['Asset'],
    outputs: Sequence['Asset'],
    traced: object | None,
) -> list['Asset']:
    merged = list(inputs)
    logical_sources = getattr(traced, 'logical_sources', None)
    if not isinstance(logical_sources, Iterable) or isinstance(
        logical_sources, (str, bytes, bytearray, Mapping)
    ):
        return merged
    asset_cls = _resolve_asset_class(inputs, outputs)
    if asset_cls is None:
        return merged
    for src in logical_sources:
        uri = _attr_or_key(src, 'asset_uri')
        if isinstance(uri, str) and uri and not is_transient_staging_uri(uri):
            merged.append(asset_cls(uri=uri))
    return merged


def build_openlineage_facets(
    inputs: Sequence['Asset'],
    outputs: Sequence['Asset'],
    *,
    schemas: Mapping[str, Mapping[str, str]] | None = None,
    column_lineage: object | None = None,
    source_uris: Mapping[str, str] | None = None,
) -> object | None:
    """Build Airflow OperatorLineage facets when OpenLineage packages are installed."""
    deps = _import_openlineage()
    if deps is None:
        return None
    _, lineage_cls, _, _ = deps
    filtered_inputs = _filter_and_dedup_assets(inputs)
    filtered_outputs = _filter_and_dedup_assets(outputs)
    col_facet = (
        build_column_lineage_facet(column_lineage, source_uris=source_uris)
        if column_lineage is not None and filtered_outputs
        else None
    )
    return lineage_cls(
        inputs=[_build_dataset(a, deps, schemas) for a in filtered_inputs],
        outputs=[
            _build_dataset(
                a,
                deps,
                schemas,
                column_lineage_facet=col_facet,
            )
            for a in filtered_outputs
        ],
    )


def build_openlineage_facets_from_sql(  # noqa: PLR0913
    sql: str | None,
    *,
    dialect: str,
    inputs: Sequence['Asset'],
    outputs: Sequence['Asset'],
    schemas: Mapping[str, Mapping[str, str]] | None = None,
    analysis_schema: 'SchemaCatalogInput | None' = None,
    table_bindings: Mapping[str, Any] | Sequence[Any] | None = None,
    staging_mappings: Sequence[Any] | None = None,
    default_catalog: str | None = None,
    default_schema: str | None = None,
    plan: Any = None,  # noqa: ANN401
    execution_result: Any = None,  # noqa: ANN401
) -> object | None:
    """Build OperatorLineage facets with optional SQL-traced column lineage."""
    if _import_openlineage() is None:
        return None
    traced: object | None = None
    if (
        (isinstance(sql, str) and sql.strip())
        or plan is not None
        or execution_result is not None
    ):
        try:
            staging_mod = import_module('airsql.analysis._staging_lineage')
            tracer = staging_mod.trace_staged_column_lineage
        except (ImportError, AttributeError):
            tracer = None
        if callable(tracer):
            traced = tracer(
                sql,
                dialect=dialect,
                schema=analysis_schema,
                default_catalog=default_catalog,
                default_schema=default_schema,
                table_bindings=table_bindings,
                staging_mappings=staging_mappings,
                plan=plan,
                execution_result=execution_result,
                strict=False,
            )
    merged_inputs = _merge_traced_inputs(inputs, outputs, traced)
    return build_openlineage_facets(
        merged_inputs,
        outputs,
        schemas=schemas,
        column_lineage=traced,
    )


__all__ = [
    'build_column_lineage_facet',
    'build_openlineage_facets',
    'build_openlineage_facets_from_sql',
    'extract_table_schemas',
    'is_transient_staging_uri',
    'schema_map_from_fields',
]
