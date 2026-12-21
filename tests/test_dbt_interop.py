"""Offline tests for compiled dbt manifest loading, security, and AirSQL tasks (#52, #68)."""

from __future__ import annotations

import hashlib
import importlib
import json
import re
import shutil
import sqlite3
import subprocess
import sys
from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import SimpleNamespace
from typing import TYPE_CHECKING, Any

import croniter  # noqa: F401 - pre-import before subprocess monkeypatching
import pytest
from airflow.sdk import DAG, BaseOperator
from airflow.sdk.bases.hook import BaseHook
from airflow.serialization.serialized_objects import DagSerialization

from airsql import Table, modes, sql
from airsql.bundles import ActiveBundle
from airsql.dbt import (
    DbtArtifactLoadOptions,
    DbtBuildConfig,
    DbtCrossEngineModelConfig,
    DbtManifestError,
    DbtOperatorMetadata,
    DbtParseOptions,
    DbtSecurityBoundaryError,
    DbtTableModelOperator,
    DbtViewModelOperator,
    StaleDbtArtifactError,
    UnsupportedDbtArtifactVersionError,
    UnsupportedDbtFeatureError,
    build_dbt_tasks,
    build_view_ddl,
    load_dbt_project,
    parse_dbt_manifest,
    plan_dbt_cross_engine_model,
    validate_compiled_sql_security,
)
from airsql.planner import (
    ConnectorCapabilities,
    EngineKind,
    FederationMapping,
    FederationMechanism,
    FederationSourceType,
    MovementMode,
    PlannerPolicy,
    StagingRoute,
    TableStatistics,
)

if TYPE_CHECKING:
    from airsql.analysis.types import SchemaCatalogInput

REPO_ROOT = Path(__file__).resolve().parent.parent
FIXTURE_PROJECT_ROOT = REPO_ROOT / 'tests' / 'fixtures' / 'dbt_project'
FIXTURE_CROSS_ENGINE_ROOT = FIXTURE_PROJECT_ROOT / 'cross_engine'
FIXTURE_MANIFEST_PATH = FIXTURE_PROJECT_ROOT / 'target' / 'manifest.json'
FIXTURE_BUNDLE_VERSION = 'v1.0.0'
FIXTURE_INVOCATION_ID = '11111111-2222-3333-4444-555555555555'
FIXTURE_GENERATED_AT = datetime(2026, 12, 21, 0, 0, 0, tzinfo=UTC)

STG_MODEL_ID = 'model.airsql_shop.stg_orders'
FCT_MODEL_ID = 'model.airsql_shop.fct_customer_orders'
CROSS_MODEL_ID = 'model.airsql_cross.fct_customer_revenue'

DBT_SERIALIZED_FIELDS = frozenset({
    'dbt_unique_id',
    'dbt_materialized',
    'dbt_project_root',
    'dbt_manifest_path',
    'dbt_compiled_path',
    'dbt_manifest_sha256',
    'dbt_compiled_sha256',
    'dbt_expected_bundle_version',
    'dbt_bundle_manifest',
    'dbt_require_bundle_manifest_version',
    'dbt_max_artifact_age_seconds',
    'dbt_verify_artifacts_at_runtime',
})

SAMPLE_ORDERS = (
    (1, 10, 1000, 'paid'),
    (2, 10, 2500, 'paid'),
    (3, 10, 9999, 'cancelled'),
    (4, 20, 4000, 'paid'),
    (5, 30, 500, 'pending'),
)


def _sha256_bytes(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def _sha256_text(text: str) -> str:
    return _sha256_bytes(text.encode('utf-8'))


def _minimal_source(
    *,
    source_id: str = 'source.proj.raw.orders',
    source_name: str = 'raw',
    name: str = 'orders',
) -> dict[str, Any]:
    return {
        'resource_type': 'source',
        'unique_id': source_id,
        'package_name': 'proj',
        'source_name': source_name,
        'name': name,
        'identifier': name,
        'database': 'warehouse',
        'schema': source_name,
        'relation_name': f'"{source_name}"."{name}"',
        'meta': {},
    }


def _minimal_model(
    *,
    model_id: str = 'model.proj.stg_orders',
    name: str = 'stg_orders',
    materialized: str = 'view',
    parents: list[str] | None = None,
    macros: list[str] | None = None,
    raw_code: str | None = 'SELECT order_id FROM {{ source("raw", "orders") }}',
    compiled_code: str | None = 'SELECT order_id FROM "raw"."orders"',
    config: dict[str, Any] | None = None,
    language: str = 'sql',
    enabled: bool = True,
) -> dict[str, Any]:
    model_config: dict[str, Any] = {
        'enabled': enabled,
        'materialized': materialized,
    }
    if config:
        model_config.update(config)
    return {
        'resource_type': 'model',
        'unique_id': model_id,
        'language': language,
        'package_name': 'proj',
        'name': name,
        'alias': name,
        'database': 'warehouse',
        'schema': 'analytics',
        'relation_name': f'"analytics"."{name}"',
        'original_file_path': f'models/{name}.sql',
        'compiled_path': f'target/compiled/proj/models/{name}.sql',
        'compiled': True,
        'config': model_config,
        'depends_on': {
            'macros': list(macros or []),
            'nodes': list(parents or []),
        },
        'tags': [],
        'meta': {},
        'raw_code': raw_code,
        'compiled_code': compiled_code,
    }


def _minimal_manifest(
    *,
    schema_version: object = 'https://schemas.getdbt.com/dbt/manifest/v12.json',
    adapter_type: str = 'postgres',
    nodes: dict[str, Any] | None = None,
    sources: dict[str, Any] | None = None,
    macros: dict[str, Any] | None = None,
    parent_map: dict[str, list[str]] | None = None,
    bundle_version: str | None = None,
) -> dict[str, Any]:
    src_id = 'source.proj.raw.orders'
    mdl_id = 'model.proj.stg_orders'
    default_sources = {src_id: _minimal_source(source_id=src_id)}
    default_nodes = {mdl_id: _minimal_model(model_id=mdl_id, parents=[src_id])}
    meta: dict[str, Any] = {
        'dbt_schema_version': schema_version,
        'dbt_version': '1.9.0',
        'generated_at': FIXTURE_GENERATED_AT.isoformat(),
        'invocation_id': 'inv-123',
        'project_name': 'proj',
        'project_id': 'proj_id',
        'adapter_type': adapter_type,
    }
    if bundle_version is not None:
        meta['bundle_version'] = bundle_version
    return {
        'metadata': meta,
        'sources': default_sources if sources is None else sources,
        'nodes': default_nodes if nodes is None else nodes,
        'macros': {} if macros is None else macros,
        'parent_map': (
            {src_id: [], mdl_id: [src_id]} if parent_map is None else parent_map
        ),
    }


def _copy_dbt_project(dst: Path, *, src: Path = FIXTURE_PROJECT_ROOT) -> Path:
    shutil.copytree(src, dst)
    return dst


def _write_bundle_manifest(
    root: Path,
    *,
    bundle_version: str | None = FIXTURE_BUNDLE_VERSION,
    artifacts: dict[str, dict[str, Any]] | None = None,
    filename: str = 'bundle_manifest.json',
) -> Path:
    if artifacts is None:
        rel_paths = (
            'target/manifest.json',
            'target/compiled/airsql_shop/models/staging/stg_orders.sql',
            'target/compiled/airsql_shop/models/marts/fct_customer_orders.sql',
        )
        artifacts = {
            rel: {'sha256': _sha256_bytes((root / rel).read_bytes())}
            for rel in rel_paths
        }
    payload: dict[str, Any] = {
        'bundle_name': 'airsql_shop',
        'artifacts': artifacts,
    }
    if bundle_version is not None:
        payload['bundle_version'] = bundle_version
    manifest_path = root / filename
    manifest_path.write_text(json.dumps(payload, indent=2), encoding='utf-8')
    return manifest_path


def _make_runtime_context(
    root: Path,
    *,
    version: str | None = FIXTURE_BUNDLE_VERSION,
    supports_versioning: bool = True,
    name: str = 'airsql_shop',
) -> dict[str, Any]:
    bundle = ActiveBundle(
        name=name,
        root=root,
        version=version,
        supports_versioning=supports_versioning,
        backend_type='TestBundle',
    )
    return {'dag_run': SimpleNamespace(bundle_version=version), 'bundle': bundle}


def _seed_orders_db(rows: tuple[tuple[int, int, int, str], ...]) -> sqlite3.Connection:
    conn = sqlite3.connect(':memory:')
    conn.execute("ATTACH DATABASE ':memory:' AS raw")
    conn.execute("ATTACH DATABASE ':memory:' AS analytics")
    conn.execute(
        'CREATE TABLE raw.orders ('
        'order_id INTEGER PRIMARY KEY, '
        'customer_id INTEGER NOT NULL, '
        'amount_cents INTEGER NOT NULL, '
        'status TEXT NOT NULL)'
    )
    conn.executemany(
        'INSERT INTO raw.orders (order_id, customer_id, amount_cents, status) '
        'VALUES (?, ?, ?, ?)',
        rows,
    )
    conn.commit()
    return conn


_VIEW_DDL_RE = re.compile(
    r'^\s*CREATE\s+OR\s+REPLACE\s+VIEW\s+(?P<name>.+?)\s+AS\s+(?P<sql>.+)$',
    re.IGNORECASE | re.DOTALL,
)


class _FakeSQLiteBackend:
    """Minimal sqlite3-backed AirSQL backend for real SQL parity tests."""

    dialect = 'postgres'

    def __init__(self, conn: sqlite3.Connection, *, conn_id: str = 'pg_analytics'):
        self.conn = conn
        self.conn_id = conn_id
        self.calls: list[tuple[str, str]] = []
        self.fail_next_table_error: Exception | None = None
        self._views: dict[str, str] = {}

    def _target_name(self, destination: Table) -> str:
        schema, name = destination.split_postgres_name()
        return f'"{schema}"."{name}"'

    def _resolve_sqlite_views(self, query: str) -> str:
        resolved = query
        for fq_name, temp_name in self._views.items():
            resolved = resolved.replace(fq_name, f'temp.{temp_name}')
        return resolved

    def table_exists(self, table: Table) -> bool:
        schema, name = table.split_postgres_name()
        cur = self.conn.execute(
            f'SELECT 1 FROM "{schema}".sqlite_master '  # noqa: S608
            "WHERE type IN ('table', 'view') AND name = ?",
            (name,),
        )
        return cur.fetchone() is not None

    def drop_table(self, table: Table) -> None:
        self.conn.execute(f'DROP TABLE IF EXISTS {self._target_name(table)}')

    def execute_ddl(
        self,
        ddl: str,
        *,
        dry_run: bool = False,
        params: Any = None,
    ) -> modes.OperationSummary:
        self.calls.append(('execute_ddl', ddl))
        if dry_run:
            return modes.OperationSummary(operation_type='execute_ddl', dry_run=True)
        match = _VIEW_DDL_RE.match(ddl)
        if match is not None:
            view_name = match.group('name').strip()
            select_sql = self._resolve_sqlite_views(match.group('sql').strip())
            # SQLite forbids views in attached DBs referencing other attached DBs,
            # so create a real TEMP VIEW and map the qualified name for queries.
            temp_name = view_name.rsplit('.', 1)[-1]
            self.conn.execute(f'DROP VIEW IF EXISTS temp.{temp_name}')
            self.conn.execute(f'CREATE TEMP VIEW {temp_name} AS {select_sql}')
            self._views[view_name] = temp_name
        else:
            self.conn.execute(ddl)
        self.conn.commit()
        return modes.OperationSummary(operation_type='execute_ddl')

    def execute_sql_to_table(
        self,
        query: str,
        destination: Table,
        mode: modes.WriteMode,
        *,
        dry_run: bool = False,
        timestamp_column: str | None = None,
        params: Any = None,
        on_table_created: Any = None,
        schema_contract: Any = None,
    ) -> modes.OperationSummary:
        target = self._target_name(destination)
        self.calls.append(('execute_sql_to_table', target))
        if self.fail_next_table_error is not None:
            err = self.fail_next_table_error
            self.fail_next_table_error = None
            raise err
        if dry_run:
            return modes.OperationSummary(operation_type='replace', dry_run=True)
        assert isinstance(mode, modes.Replace), f'Unexpected mode: {mode!r}'
        sqlite_query = self._resolve_sqlite_views(query)
        self.conn.execute(f'DROP TABLE IF EXISTS {target}')
        self.conn.execute(f'CREATE TABLE {target} AS {sqlite_query}')
        if on_table_created is not None:
            on_table_created()
        cur = self.conn.execute(f'SELECT COUNT(*) FROM {target}')  # noqa: S608
        row_count = int(cur.fetchone()[0])
        self.conn.commit()
        return modes.OperationSummary(
            operation_type='replace',
            rows_loaded=row_count,
            rows_extracted=row_count,
        )


def _ref_execute_dbt_sql(rows: tuple[tuple[int, int, int, str], ...]):
    conn = _seed_orders_db(rows)
    stg_sql = (
        FIXTURE_PROJECT_ROOT
        / 'target'
        / 'compiled'
        / 'airsql_shop'
        / 'models'
        / 'staging'
        / 'stg_orders.sql'
    ).read_text(encoding='utf-8')
    fct_sql = (
        FIXTURE_PROJECT_ROOT
        / 'target'
        / 'compiled'
        / 'airsql_shop'
        / 'models'
        / 'marts'
        / 'fct_customer_orders.sql'
    ).read_text(encoding='utf-8')
    ref_fct_sql = fct_sql.replace('"analytics"."stg_orders"', 'temp."stg_orders"')
    conn.execute(f'CREATE TEMP VIEW "stg_orders" AS {stg_sql}')
    conn.execute(f'CREATE TABLE "analytics"."fct_customer_orders" AS {ref_fct_sql}')
    return conn.execute(
        'SELECT customer_id, paid_order_count, total_amount_cents '
        'FROM "analytics"."fct_customer_orders" ORDER BY customer_id'
    ).fetchall()


def _cross_engine_config(
    *,
    planner_policy: PlannerPolicy,
    staging_routes: tuple[StagingRoute, ...] = (),
    federation_mappings: tuple[FederationMapping, ...] = (),
    source_schemas: SchemaCatalogInput | None = None,
    source_stats: dict[str, TableStatistics] | None = None,
) -> DbtBuildConfig:
    pg_customers = Table(
        conn_id='pg_crm',
        table_name='public.customers',
        db_type='postgres',
    )
    bq_orders = Table(
        conn_id='bq_analytics',
        table_name='analytics.orders',
        project='example-analytics',
        location='us-central1',
        db_type='bigquery',
    )
    bq_dest = Table(
        conn_id='bq_analytics',
        table_name='analytics.fct_customer_revenue',
        project='example-analytics',
        location='us-central1',
        db_type='bigquery',
    )
    pg_caps = ConnectorCapabilities(
        conn_id='pg_crm',
        engine=EngineKind.POSTGRES,
        region='us-central1',
    )
    bq_caps = ConnectorCapabilities(
        conn_id='bq_analytics',
        engine=EngineKind.BIGQUERY,
        region='us-central1',
    )
    default_schemas: SchemaCatalogInput = {
        'source.airsql_cross.crm.customers': {
            'customer_id': 'bigint',
            'segment': 'text',
            'country': 'text',
            'email': 'text',
            'phone': 'text',
            'internal_notes': 'text',
        },
        'source.airsql_cross.analytics.orders': {
            'order_id': 'INT64',
            'customer_id': 'INT64',
            'status': 'STRING',
            'amount_usd': 'NUMERIC',
            'shipping_address': 'STRING',
            'promo_code': 'STRING',
        },
    }
    return DbtBuildConfig(
        conn_id='bq_analytics',
        project='example-analytics',
        location='us-central1',
        cross_engine_models={
            CROSS_MODEL_ID: DbtCrossEngineModelConfig(
                execution_engine=bq_caps,
                source_bindings={
                    'source.airsql_cross.crm.customers': pg_customers,
                    'source.airsql_cross.analytics.orders': bq_orders,
                },
                destination=bq_dest,
                authored_dialect='bigquery',
                execution_dialect='bigquery',
                planner_policy=planner_policy,
                source_schemas=(
                    default_schemas if source_schemas is None else source_schemas
                ),
                source_stats=source_stats,
                endpoint_capabilities={
                    'pg_crm': pg_caps,
                    'bq_analytics': bq_caps,
                },
                staging_routes=staging_routes,
                federation_mappings=federation_mappings,
            )
        },
    )


# ---------------------------------------------------------------------------
# 1. Manifest schema version gate & adapter validation
# ---------------------------------------------------------------------------


@pytest.mark.parametrize('version', [10, 11, 12])
def test_supported_manifest_schema_versions_accepted(version: int):
    model = _minimal_model()
    if version == 10:
        model.pop('raw_code')
        model.pop('compiled_code')
        model['raw_sql'] = 'SELECT order_id FROM {{ source("raw", "orders") }}'
        model['compiled_sql'] = 'SELECT order_id FROM "raw"."orders"'
    manifest = _minimal_manifest(
        schema_version=f'https://schemas.getdbt.com/dbt/manifest/v{version}.json',
        nodes={'model.proj.stg_orders': model},
    )
    graph = parse_dbt_manifest(manifest)
    assert graph.metadata.schema_version == version
    parsed_model = graph.models['model.proj.stg_orders']
    assert parsed_model.raw_code == 'SELECT order_id FROM {{ source("raw", "orders") }}'
    assert parsed_model.compiled_code == 'SELECT order_id FROM "raw"."orders"'


@pytest.mark.parametrize(
    'bad_version',
    [
        'https://schemas.getdbt.com/dbt/manifest/v9.json',
        'https://schemas.getdbt.com/dbt/manifest/v13.json',
        'https://schemas.getdbt.com/dbt/manifest/v12',
        'http://example.com/v12.json',
        12,
        None,
    ],
)
def test_unsupported_or_malformed_schema_version_rejected(bad_version: object):
    manifest = _minimal_manifest(schema_version=bad_version)
    with pytest.raises(UnsupportedDbtArtifactVersionError):
        parse_dbt_manifest(manifest)


def test_unsupported_adapter_type_rejected():
    manifest = _minimal_manifest(adapter_type='snowflake')
    with pytest.raises(UnsupportedDbtFeatureError, match='snowflake'):
        parse_dbt_manifest(manifest)


# ---------------------------------------------------------------------------
# 2. Fail-closed unsupported features
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    'materialized',
    ['incremental', 'ephemeral', 'materialized_view', 'custom_mat'],
)
def test_unsupported_materialization_rejected(materialized: str):
    manifest = _minimal_manifest(
        nodes={'model.proj.stg_orders': _minimal_model(materialized=materialized)}
    )
    with pytest.raises(UnsupportedDbtFeatureError, match=materialized):
        parse_dbt_manifest(manifest)


@pytest.mark.parametrize(
    ('config_key', 'value'),
    [
        ('pre-hook', ['SELECT 1']),
        ('post-hook', ['SELECT 1']),
        ('pre_hook', 'SELECT 1'),
        ('post_hook', 'SELECT 1'),
        ('grants', {'select': ['analyst']}),
        ('sql_header', 'DECLARE x INT64;'),
        ('contract', {'enforced': True}),
        ('incremental_strategy', 'merge'),
        ('unique_key', 'order_id'),
        ('merge_update_columns', ['status']),
        ('on_schema_change', 'append_new_columns'),
    ],
)
def test_unsupported_model_config_rejected(config_key: str, value: Any):
    manifest = _minimal_manifest(
        nodes={'model.proj.stg_orders': _minimal_model(config={config_key: value})}
    )
    with pytest.raises(UnsupportedDbtFeatureError):
        parse_dbt_manifest(manifest)


def test_python_model_language_rejected():
    manifest = _minimal_manifest(
        nodes={'model.proj.stg_orders': _minimal_model(language='python')}
    )
    with pytest.raises(UnsupportedDbtFeatureError, match='python'):
        parse_dbt_manifest(manifest)


def test_project_operation_rejected_by_default_and_allowed_explicitly():
    op_id = 'operation.proj.proj-on-run-start-0'
    nodes = {
        'model.proj.stg_orders': _minimal_model(parents=['source.proj.raw.orders']),
        op_id: {
            'resource_type': 'operation',
            'unique_id': op_id,
            'config': {'enabled': True},
        },
    }
    manifest = _minimal_manifest(nodes=nodes)
    with pytest.raises(UnsupportedDbtFeatureError, match='operation'):
        parse_dbt_manifest(manifest)

    graph = parse_dbt_manifest(
        manifest, options=DbtParseOptions(allow_project_operations=True)
    )
    assert graph.topological_order == ('model.proj.stg_orders',)


@pytest.mark.parametrize(
    'bad_sql',
    [
        'SELECT {{ var("x") }} FROM raw.orders',
        'SELECT 1 FROM raw.orders -- {{ comment_jinja }}',
        "SELECT '{% if true %}1{% endif %}' AS x",
        'SELECT /* {# block_jinja #} */ 1',
    ],
)
def test_uncompiled_jinja_anywhere_in_compiled_sql_rejected(bad_sql: str):
    with pytest.raises(UnsupportedDbtFeatureError, match='Jinja'):
        validate_compiled_sql_security(bad_sql, model_id='model.proj.m')


_FORBIDDEN_SNIPPETS = (
    'is_incremental()',
    'IS_INCREMENTAL()',
    'should_full_refresh()',
    '{{ this }}',
    '{{ THIS }}',
    '{% set x = this %}',
    'run_query("SELECT 1")',
    'RUN_QUERY("SELECT 1")',
    'statement("x")',
    'adapter.get_relation(database="d", schema="s", identifier="t")',
    'adapter.get_columns_in_relation(rel)',
    'dbt_utils.get_column_values(table=rel, column="c")',
    'dbt_utils.star(from=rel)',
    '{{ run_started_at }}',
    '{{ invocation_id }}',
)


@pytest.mark.parametrize('snippet', _FORBIDDEN_SNIPPETS)
def test_forbidden_macros_rejected_in_raw_code_and_macro_sql_even_if_allowlisted(
    snippet: str,
):
    custom_macro_id = 'macro.proj.sneaky_macro'
    raw_manifest = _minimal_manifest(
        nodes={
            'model.proj.stg_orders': _minimal_model(
                parents=['source.proj.raw.orders'],
                raw_code=f'SELECT 1 -- {snippet}',
            )
        }
    )
    with pytest.raises(UnsupportedDbtFeatureError, match='forbidden'):
        parse_dbt_manifest(
            raw_manifest,
            options=DbtParseOptions(allowed_macros=frozenset({custom_macro_id})),
        )

    macro_manifest = _minimal_manifest(
        nodes={
            'model.proj.stg_orders': _minimal_model(
                parents=['source.proj.raw.orders'],
                macros=[custom_macro_id],
            )
        },
        macros={
            custom_macro_id: {
                'unique_id': custom_macro_id,
                'macro_sql': f'{{% macro sneaky() %}}{snippet}{{% endmacro %}}',
            }
        },
    )
    with pytest.raises(UnsupportedDbtFeatureError, match='forbidden'):
        parse_dbt_manifest(
            macro_manifest,
            options=DbtParseOptions(allowed_macros=frozenset({custom_macro_id})),
        )


@pytest.mark.parametrize(
    'macro_id',
    [
        'macro.dbt.is_incremental',
        'macro.dbt.IS_INCREMENTAL',
        'macro.dbt.should_full_refresh',
        'macro.dbt.run_query',
        'macro.dbt.RUN_QUERY',
        'macro.dbt_utils.get_column_values',
        'macro.dbt_utils.star',
    ],
)
def test_forbidden_macro_names_rejected_in_depends_on_even_if_allowlisted(
    macro_id: str,
):
    manifest = _minimal_manifest(
        nodes={
            'model.proj.stg_orders': _minimal_model(
                parents=['source.proj.raw.orders'],
                macros=[macro_id],
            )
        }
    )
    with pytest.raises(UnsupportedDbtFeatureError, match='forbidden'):
        parse_dbt_manifest(
            manifest, options=DbtParseOptions(allowed_macros=frozenset({macro_id}))
        )


def test_custom_macro_requires_explicit_allowlist():
    macro_id = 'macro.proj.cents_to_dollars'
    manifest = _minimal_manifest(
        nodes={
            'model.proj.stg_orders': _minimal_model(
                parents=['source.proj.raw.orders'],
                macros=[macro_id],
            )
        },
        macros={
            macro_id: {
                'unique_id': macro_id,
                'macro_sql': '{% macro cents_to_dollars(c) %}({{ c }} / 100.0){% endmacro %}',
            }
        },
    )
    with pytest.raises(UnsupportedDbtFeatureError, match='disallowed macro'):
        parse_dbt_manifest(manifest)

    graph = parse_dbt_manifest(
        manifest, options=DbtParseOptions(allowed_macros=frozenset({macro_id}))
    )
    assert graph.topological_order == ('model.proj.stg_orders',)


def test_enabled_dbt_tests_fail_closed_and_can_be_skipped_explicitly():
    test_a = 'test.proj.not_null_stg_orders_order_id.1'
    test_b = 'test.proj.unique_stg_orders_order_id.2'
    nodes = {
        'model.proj.stg_orders': _minimal_model(parents=['source.proj.raw.orders']),
        test_b: {
            'resource_type': 'test',
            'unique_id': test_b,
            'config': {'enabled': True},
            'depends_on': {'nodes': ['model.proj.stg_orders']},
        },
        test_a: {
            'resource_type': 'test',
            'unique_id': test_a,
            'config': {'enabled': True},
            'depends_on': {'nodes': ['model.proj.stg_orders']},
        },
    }
    manifest = _minimal_manifest(nodes=nodes)
    with pytest.raises(UnsupportedDbtFeatureError, match=r'@sql\.check'):
        parse_dbt_manifest(manifest)

    graph = parse_dbt_manifest(manifest, options=DbtParseOptions(ignore_dbt_tests=True))
    assert graph.skipped_tests == (test_a, test_b)


@pytest.mark.parametrize(
    ('parent_id', 'parent_node', 'expected_exc'),
    [
        (
            'seed.proj.country_codes',
            {'resource_type': 'seed', 'unique_id': 'seed.proj.country_codes'},
            UnsupportedDbtFeatureError,
        ),
        (
            'snapshot.proj.orders_snap',
            {'resource_type': 'snapshot', 'unique_id': 'snapshot.proj.orders_snap'},
            UnsupportedDbtFeatureError,
        ),
        (
            'model.proj.eph',
            _minimal_model(
                model_id='model.proj.eph', name='eph', materialized='ephemeral'
            ),
            UnsupportedDbtFeatureError,
        ),
        (
            'model.proj.inc',
            _minimal_model(
                model_id='model.proj.inc', name='inc', materialized='incremental'
            ),
            UnsupportedDbtFeatureError,
        ),
        (
            'model.proj.off',
            _minimal_model(model_id='model.proj.off', name='off', enabled=False),
            DbtManifestError,
        ),
        ('model.proj.missing', None, DbtManifestError),
    ],
)
def test_unsupported_or_invalid_upstream_dependency_fails_closed(
    parent_id: str,
    parent_node: dict[str, Any] | None,
    expected_exc: type[Exception],
):
    nodes: dict[str, Any] = {
        'model.proj.leaf': _minimal_model(
            model_id='model.proj.leaf', name='leaf', parents=[parent_id]
        )
    }
    if parent_node is not None:
        nodes[parent_id] = parent_node
    manifest = _minimal_manifest(
        nodes=nodes,
        sources={},
        parent_map={'model.proj.leaf': [parent_id]},
    )
    with pytest.raises(expected_exc):
        parse_dbt_manifest(
            manifest,
            options=DbtParseOptions(select=frozenset({'model.proj.leaf'})),
        )


def test_cycle_in_parent_map_raises_manifest_error():
    a_id = 'model.proj.a'
    b_id = 'model.proj.b'
    manifest = _minimal_manifest(
        nodes={
            a_id: _minimal_model(model_id=a_id, name='a', parents=[b_id]),
            b_id: _minimal_model(model_id=b_id, name='b', parents=[a_id]),
        },
        sources={},
        parent_map={a_id: [b_id], b_id: [a_id]},
    )
    with pytest.raises(DbtManifestError, match='Cycle'):
        parse_dbt_manifest(manifest)


# ---------------------------------------------------------------------------
# 3. Security boundary
# ---------------------------------------------------------------------------


def test_path_traversal_and_symlink_escape_rejected(tmp_path: Path):
    outside = tmp_path / 'outside'
    outside.mkdir()
    secret_file = outside / 'secret.sql'
    secret_file.write_text('SELECT 1', encoding='utf-8')
    secret_manifest = outside / 'manifest.json'
    secret_manifest.write_bytes(FIXTURE_MANIFEST_PATH.read_bytes())

    proj = _copy_dbt_project(tmp_path / 'proj')

    # manifest_path traversal and symlink escape
    with pytest.raises(DbtSecurityBoundaryError):
        load_dbt_project(
            proj,
            options=DbtArtifactLoadOptions(manifest_path='../outside/manifest.json'),
        )
    sym_manifest = proj / 'target' / 'sym_manifest.json'
    sym_manifest.symlink_to(secret_manifest)
    with pytest.raises(DbtSecurityBoundaryError):
        load_dbt_project(
            proj,
            options=DbtArtifactLoadOptions(manifest_path='target/sym_manifest.json'),
        )

    # compiled_path traversal and symlink escape
    for compiled_val in (
        '../outside/secret.sql',
        'target/compiled/escape.sql',
    ):
        proj_c = _copy_dbt_project(tmp_path / f'proj_c_{hash(compiled_val) & 0xFFFF}')
        if compiled_val == 'target/compiled/escape.sql':
            (proj_c / compiled_val).symlink_to(secret_file)
        m_path = proj_c / 'target' / 'manifest.json'
        data = json.loads(m_path.read_text(encoding='utf-8'))
        data['nodes'][STG_MODEL_ID]['compiled_path'] = compiled_val
        m_path.write_text(json.dumps(data), encoding='utf-8')
        with pytest.raises(DbtSecurityBoundaryError):
            load_dbt_project(proj_c)

    # original_file_path traversal and symlink escape
    for orig_val in ('../outside/secret.sql', 'models/escape.sql'):
        proj_o = _copy_dbt_project(tmp_path / f'proj_o_{hash(orig_val) & 0xFFFF}')
        if orig_val == 'models/escape.sql':
            (proj_o / orig_val).symlink_to(secret_file)
        m_path = proj_o / 'target' / 'manifest.json'
        data = json.loads(m_path.read_text(encoding='utf-8'))
        data['nodes'][STG_MODEL_ID]['original_file_path'] = orig_val
        m_path.write_text(json.dumps(data), encoding='utf-8')
        with pytest.raises(DbtSecurityBoundaryError):
            load_dbt_project(proj_o)

    # project_root traversal and symlink escape inside an ActiveBundle
    bundle = ActiveBundle(
        name='airsql_shop',
        root=proj,
        version=FIXTURE_BUNDLE_VERSION,
        supports_versioning=True,
    )
    with pytest.raises(DbtSecurityBoundaryError):
        load_dbt_project('../outside', options=DbtArtifactLoadOptions(bundle=bundle))
    sym_proj = proj / 'sym_sub'
    sym_proj.symlink_to(outside)
    with pytest.raises(DbtSecurityBoundaryError):
        load_dbt_project('sym_sub', options=DbtArtifactLoadOptions(bundle=bundle))


@pytest.mark.parametrize(
    'unsafe_sql',
    [
        'SELECT 1; DROP TABLE x',
        'DROP TABLE x',
        'DELETE FROM x',
        'CREATE TABLE x AS SELECT 1',
        'GRANT SELECT ON t TO r',
        'WITH x AS (DELETE FROM t RETURNING *) SELECT * FROM x',
        '(INSERT INTO t VALUES (1))',
        '(UPDATE t SET a = 1)',
    ],
)
def test_unsafe_sql_rejected(unsafe_sql: str):
    with pytest.raises(DbtSecurityBoundaryError):
        validate_compiled_sql_security(unsafe_sql, model_id='model.proj.bad')


@pytest.mark.parametrize(
    ('safe_sql', 'expected'),
    [
        ("SELECT ';' AS sep FROM raw.orders", "SELECT ';' AS sep FROM raw.orders"),
        (
            'SELECT $tag$a;b;c$tag$ AS body FROM raw.orders',
            'SELECT $tag$a;b;c$tag$ AS body FROM raw.orders',
        ),
        (
            '-- comment with ;\nSELECT /* ; */ 1 FROM raw.orders;',
            '-- comment with ;\nSELECT /* ; */ 1 FROM raw.orders',
        ),
        ('(SELECT 1)', '(SELECT 1)'),
        ('(VALUES (1, 2))', '(VALUES (1, 2))'),
        ('SELECT /* (DROP TABLE x) */ 1', 'SELECT /* (DROP TABLE x) */ 1'),
    ],
)
def test_safe_sql_variants_accepted(safe_sql: str, expected: str):
    assert (
        validate_compiled_sql_security(safe_sql, model_id='model.proj.ok') == expected
    )


def test_build_view_ddl_validation_escaping_and_verbatim_sql():
    compiled = 'SELECT\n  id, -- preserve me\n  amount\nFROM "raw"."orders"'
    pg_target = Table(
        conn_id='pg_analytics',
        table_name='analytics."stg""orders"',
        db_type='postgres',
    )
    pg_ddl = build_view_ddl(compiled, pg_target, dialect='postgres')
    assert pg_ddl == (
        f'CREATE OR REPLACE VIEW "analytics"."""stg""""orders""" AS\n{compiled}'
    )
    # Also DuckDB and Trino quoting
    duck_ddl = build_view_ddl(
        compiled,
        Table(conn_id='duck', table_name='main.stg"v', db_type='duckdb'),
        dialect='duckdb',
    )
    assert duck_ddl == f'CREATE OR REPLACE VIEW "main"."stg""v" AS\n{compiled}'
    trino_ddl = build_view_ddl(
        compiled,
        Table(conn_id='trino', table_name='cat.sch.t"1', db_type='trino'),
        dialect='trino',
    )
    assert trino_ddl == f'CREATE OR REPLACE VIEW "cat"."sch"."t""1" AS\n{compiled}'

    for bad_name in ('analytics.', 'analytics.bad`name', 'analytics.bad\x00name'):
        with pytest.raises(DbtSecurityBoundaryError):
            build_view_ddl(
                compiled,
                Table(conn_id='pg_analytics', table_name=bad_name, db_type='postgres'),
                dialect='postgres',
            )


# ---------------------------------------------------------------------------
# 4. Artifact freshness & #67 DagRun bundle version pairing
# ---------------------------------------------------------------------------


def test_valid_bundle_and_bundle_manifest_succeed():
    bundle = ActiveBundle(
        name='airsql_shop',
        root=FIXTURE_PROJECT_ROOT,
        version=FIXTURE_BUNDLE_VERSION,
        supports_versioning=True,
    )
    loaded = load_dbt_project(
        options=DbtArtifactLoadOptions(
            bundle=bundle,
            bundle_manifest_path='bundle_manifest.json',
            expected_bundle_version=FIXTURE_BUNDLE_VERSION,
            require_bundle_manifest_version=True,
            require_bundle_manifest_entries=True,
            expected_invocation_id=FIXTURE_INVOCATION_ID,
            max_artifact_age_seconds=3600,
            now=FIXTURE_GENERATED_AT + timedelta(seconds=60),
        )
    )
    assert loaded.graph.topological_order == (STG_MODEL_ID, FCT_MODEL_ID)
    assert loaded.active_bundle is not None
    assert loaded.bundle_manifest is not None


def test_stale_bundle_version_and_unversioned_bundle_rejected(tmp_path: Path):
    proj = _copy_dbt_project(tmp_path / 'proj')
    versioned_bundle = ActiveBundle(
        name='airsql_shop',
        root=proj,
        version='v1.0.0',
        supports_versioning=True,
    )
    with pytest.raises(StaleDbtArtifactError):
        load_dbt_project(
            options=DbtArtifactLoadOptions(
                bundle=versioned_bundle,
                expected_bundle_version='v2.0.0',
            )
        )

    unversioned_bundle = ActiveBundle(
        name='airsql_shop',
        root=proj,
        version=None,
        supports_versioning=False,
    )
    # With manifest bundle_version present
    with pytest.raises(StaleDbtArtifactError):
        load_dbt_project(
            options=DbtArtifactLoadOptions(
                bundle=unversioned_bundle,
                expected_bundle_version='v1.0.0',
            )
        )
    # Without manifest bundle_version present
    m_path = proj / 'target' / 'manifest.json'
    data = json.loads(m_path.read_text(encoding='utf-8'))
    data['metadata'].pop('bundle_version', None)
    m_path.write_text(json.dumps(data), encoding='utf-8')
    with pytest.raises(StaleDbtArtifactError):
        load_dbt_project(
            options=DbtArtifactLoadOptions(
                bundle=unversioned_bundle,
                expected_bundle_version='v1.0.0',
            )
        )


def test_bundle_manifest_digest_and_missing_entry_errors(tmp_path: Path):
    proj = _copy_dbt_project(tmp_path / 'proj')
    bundle = ActiveBundle(
        name='airsql_shop',
        root=proj,
        version=FIXTURE_BUNDLE_VERSION,
        supports_versioning=True,
    )
    # Missing sha256 when require_bundle_manifest_entries=True
    _write_bundle_manifest(
        proj,
        artifacts={
            'target/manifest.json': {},
            'target/compiled/airsql_shop/models/staging/stg_orders.sql': {},
        },
    )
    with pytest.raises(StaleDbtArtifactError, match='sha256'):
        load_dbt_project(
            options=DbtArtifactLoadOptions(
                bundle=bundle,
                bundle_manifest_path='bundle_manifest.json',
                require_bundle_manifest_entries=True,
            )
        )
    # manifest.json SHA-256 mismatch
    _write_bundle_manifest(
        proj,
        artifacts={
            'target/manifest.json': {'sha256': '0' * 64},
        },
    )
    with pytest.raises(StaleDbtArtifactError, match='mismatch'):
        load_dbt_project(
            options=DbtArtifactLoadOptions(
                bundle=bundle,
                bundle_manifest_path='bundle_manifest.json',
            )
        )
    # compiled SQL SHA-256 mismatch
    _write_bundle_manifest(
        proj,
        artifacts={
            'target/manifest.json': {
                'sha256': _sha256_bytes((proj / 'target/manifest.json').read_bytes())
            },
            'target/compiled/airsql_shop/models/staging/stg_orders.sql': {
                'sha256': 'f' * 64
            },
        },
    )
    with pytest.raises(StaleDbtArtifactError, match='mismatch'):
        load_dbt_project(
            options=DbtArtifactLoadOptions(
                bundle=bundle,
                bundle_manifest_path='bundle_manifest.json',
            )
        )


def test_uncompiled_missing_drift_source_checksum_and_freshness_errors(tmp_path: Path):
    # model marked as not compiled in manifest
    p1 = _copy_dbt_project(tmp_path / 'p1')
    m1 = p1 / 'target' / 'manifest.json'
    d1 = json.loads(m1.read_text(encoding='utf-8'))
    d1['nodes'][STG_MODEL_ID]['compiled'] = False
    m1.write_text(json.dumps(d1), encoding='utf-8')
    with pytest.raises(StaleDbtArtifactError, match='not marked as compiled'):
        load_dbt_project(p1)

    # missing compiled_path file
    p2 = _copy_dbt_project(tmp_path / 'p2')
    (
        p2
        / 'target'
        / 'compiled'
        / 'airsql_shop'
        / 'models'
        / 'staging'
        / 'stg_orders.sql'
    ).unlink()
    with pytest.raises(StaleDbtArtifactError, match='missing'):
        load_dbt_project(p2)

    # compiled_path vs manifest.compiled_code drift
    p3 = _copy_dbt_project(tmp_path / 'p3')
    comp3 = (
        p3
        / 'target'
        / 'compiled'
        / 'airsql_shop'
        / 'models'
        / 'staging'
        / 'stg_orders.sql'
    )
    comp3.write_text('SELECT 1 AS drifted', encoding='utf-8')
    with pytest.raises(StaleDbtArtifactError, match='disagrees'):
        load_dbt_project(p3)

    # raw model edited without recompiling
    p4 = _copy_dbt_project(tmp_path / 'p4')
    (p4 / 'models' / 'staging' / 'stg_orders.sql').write_text(
        'SELECT 1 -- edited', encoding='utf-8'
    )
    for mode in ('if_present', 'always'):
        with pytest.raises(StaleDbtArtifactError, match='checksum'):
            load_dbt_project(
                p4, options=DbtArtifactLoadOptions(verify_source_checksums=mode)
            )

    # models/ absent: if_present succeeds, always fails
    p5 = _copy_dbt_project(tmp_path / 'p5')
    shutil.rmtree(p5 / 'models')
    loaded_p5 = load_dbt_project(
        p5, options=DbtArtifactLoadOptions(verify_source_checksums='if_present')
    )
    assert loaded_p5.graph.topological_order == (STG_MODEL_ID, FCT_MODEL_ID)
    with pytest.raises(StaleDbtArtifactError, match='not found'):
        load_dbt_project(
            p5, options=DbtArtifactLoadOptions(verify_source_checksums='always')
        )


def test_invocation_id_and_artifact_age_errors(tmp_path: Path):
    with pytest.raises(StaleDbtArtifactError, match='invocation_id'):
        load_dbt_project(
            FIXTURE_PROJECT_ROOT,
            options=DbtArtifactLoadOptions(expected_invocation_id='wrong-id'),
        )
    # Expired
    with pytest.raises(StaleDbtArtifactError, match='stale'):
        load_dbt_project(
            FIXTURE_PROJECT_ROOT,
            options=DbtArtifactLoadOptions(
                max_artifact_age_seconds=60,
                now=FIXTURE_GENERATED_AT + timedelta(seconds=120),
            ),
        )
    # >60s future skew
    with pytest.raises(StaleDbtArtifactError, match='future'):
        load_dbt_project(
            FIXTURE_PROJECT_ROOT,
            options=DbtArtifactLoadOptions(
                max_artifact_age_seconds=3600,
                now=FIXTURE_GENERATED_AT - timedelta(seconds=120),
            ),
        )
    # Missing generated_at
    proj = _copy_dbt_project(tmp_path / 'no_gen')
    m_path = proj / 'target' / 'manifest.json'
    data = json.loads(m_path.read_text(encoding='utf-8'))
    data['metadata'].pop('generated_at', None)
    m_path.write_text(json.dumps(data), encoding='utf-8')
    with pytest.raises(StaleDbtArtifactError, match='generated_at'):
        load_dbt_project(
            proj,
            options=DbtArtifactLoadOptions(max_artifact_age_seconds=3600),
        )


def test_runtime_reverification_with_foreign_root_and_drift_blocks_backend(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
):
    proj = _copy_dbt_project(tmp_path / 'bundle_v1')
    loaded = load_dbt_project(
        options=DbtArtifactLoadOptions(
            bundle=ActiveBundle(
                name='airsql_shop',
                root=proj,
                version='v1.0.0',
                supports_versioning=True,
            ),
            bundle_manifest_path='bundle_manifest.json',
            expected_bundle_version='v1.0.0',
            require_bundle_manifest_version=True,
        )
    )
    graph = build_dbt_tasks(
        loaded,
        config=DbtBuildConfig(
            conn_id='pg_analytics',
            verify_artifacts_at_runtime=True,
            expected_bundle_version='v1.0.0',
            bundle_manifest_path='bundle_manifest.json',
            require_bundle_manifest_version=True,
        ),
    )
    stg_op = graph.task(STG_MODEL_ID).operator
    # Simulate foreign absolute parse-time project_root on a worker
    stg_op.dbt_project_root = '/foreign/build/machine/dbt_project'

    conn = _seed_orders_db(SAMPLE_ORDERS)
    backend = _FakeSQLiteBackend(conn)
    monkeypatch.setattr('airsql.operators.resolve_backend', lambda *a, **kw: backend)

    # Matching bundle succeeds
    ok_ctx = _make_runtime_context(proj, version='v1.0.0')
    assert stg_op.execute(ok_ctx) == 'ddl'
    assert len(backend.calls) == 1

    # Deploying v2 fails BEFORE backend is called
    backend.calls.clear()
    v2_ctx = _make_runtime_context(proj, version='v2.0.0')
    with pytest.raises(StaleDbtArtifactError):
        stg_op.execute(v2_ctx)
    assert backend.calls == []

    # Mutating manifest fails BEFORE backend is called
    (proj / 'target' / 'manifest.json').write_text(
        '{"tampered": true}', encoding='utf-8'
    )
    with pytest.raises(StaleDbtArtifactError):
        stg_op.execute(ok_ctx)
    assert backend.calls == []

    # Mutating compiled SQL fails BEFORE backend is called
    proj_b = _copy_dbt_project(tmp_path / 'bundle_mutated_sql')
    compiled_file = (
        proj_b
        / 'target'
        / 'compiled'
        / 'airsql_shop'
        / 'models'
        / 'staging'
        / 'stg_orders.sql'
    )
    compiled_file.write_text('SELECT 999', encoding='utf-8')
    with pytest.raises(StaleDbtArtifactError):
        stg_op.execute(_make_runtime_context(proj_b, version='v1.0.0'))
    assert backend.calls == []


# ---------------------------------------------------------------------------
# 5. Real SQL execution, result parity & independent single-model retry
# ---------------------------------------------------------------------------


def test_real_sql_fixture_ordering_parity_and_independent_retry(
    monkeypatch: pytest.MonkeyPatch,
):
    with DAG(
        dag_id='test_dbt_parity_dag',
        start_date=datetime(2026, 1, 1, tzinfo=UTC),
        schedule='@daily',
        catchup=False,
    ) as dag:
        graph = build_dbt_tasks(
            FIXTURE_PROJECT_ROOT,
            config=DbtBuildConfig(conn_id='pg_analytics'),
            dag=dag,
        )

    assert graph.topological_order == (STG_MODEL_ID, FCT_MODEL_ID)
    stg_task = graph.task(STG_MODEL_ID)
    fct_task = graph.task(FCT_MODEL_ID)
    assert isinstance(stg_task.operator, DbtViewModelOperator)
    assert isinstance(fct_task.operator, DbtTableModelOperator)
    assert stg_task.operator.downstream_task_ids == {FCT_MODEL_ID}

    assert {a.uri for a in stg_task.operator.inlets} == {
        'airsql://database/pg_analytics/raw.orders'
    }
    assert {a.uri for a in stg_task.operator.outlets} == {
        'airsql://database/pg_analytics/analytics.stg_orders'
    }
    assert {a.uri for a in fct_task.operator.inlets} == {
        'airsql://database/pg_analytics/analytics.stg_orders'
    }
    assert {a.uri for a in fct_task.operator.outlets} == {
        'airsql://database/pg_analytics/analytics.fct_customer_orders'
    }

    conn = _seed_orders_db(SAMPLE_ORDERS)
    backend = _FakeSQLiteBackend(conn)
    monkeypatch.setattr('airsql.operators.resolve_backend', lambda *a, **kw: backend)

    stg_task.operator.execute({})
    fct_task.operator.execute({})

    actual_rows = conn.execute(
        'SELECT customer_id, paid_order_count, total_amount_cents '
        'FROM "analytics"."fct_customer_orders" ORDER BY customer_id'
    ).fetchall()
    assert actual_rows == _ref_execute_dbt_sql(SAMPLE_ORDERS)
    assert sum(1 for kind, _ in backend.calls if kind == 'execute_ddl') == 1

    # (a) Insert new paid order and re-execute ONLY fct_customer_orders
    new_row = (6, 20, 1500, 'paid')
    updated_orders = (*SAMPLE_ORDERS, new_row)
    conn.execute(
        'INSERT INTO raw.orders (order_id, customer_id, amount_cents, status) '
        'VALUES (?, ?, ?, ?)',
        new_row,
    )
    conn.commit()
    fct_task.operator.execute({})
    updated_rows = conn.execute(
        'SELECT customer_id, paid_order_count, total_amount_cents '
        'FROM "analytics"."fct_customer_orders" ORDER BY customer_id'
    ).fetchall()
    assert updated_rows == _ref_execute_dbt_sql(updated_orders)
    assert sum(1 for kind, _ in backend.calls if kind == 'execute_ddl') == 1

    # (b) Fail attempt 1 of fct_customer_orders, succeed on retry without re-running stg
    extra_row = (7, 10, 500, 'paid')
    final_orders = (*updated_orders, extra_row)
    conn.execute(
        'INSERT INTO raw.orders (order_id, customer_id, amount_cents, status) '
        'VALUES (?, ?, ?, ?)',
        extra_row,
    )
    conn.commit()
    backend.fail_next_table_error = RuntimeError('transient backend error')
    with pytest.raises(RuntimeError, match='transient backend error'):
        fct_task.operator.execute({})
    fct_task.operator.execute({})

    final_rows = conn.execute(
        'SELECT customer_id, paid_order_count, total_amount_cents '
        'FROM "analytics"."fct_customer_orders" ORDER BY customer_id'
    ).fetchall()
    assert final_rows == _ref_execute_dbt_sql(final_orders)
    assert sum(1 for kind, _ in backend.calls if kind == 'execute_ddl') == 1


# ---------------------------------------------------------------------------
# 6. Zero parse-time I/O, Airflow 3 serialization, reserved kwargs & hygiene
# ---------------------------------------------------------------------------


def test_zero_parse_time_io_for_fixture_and_example_dag(
    monkeypatch: pytest.MonkeyPatch,
):
    def _boom(*args: Any, **kwargs: Any):
        raise AssertionError('Unexpected parse-time I/O')

    monkeypatch.setattr(subprocess, 'Popen', _boom)
    monkeypatch.setattr(subprocess, 'run', _boom)
    monkeypatch.setattr(BaseHook, 'get_connection', _boom)
    monkeypatch.setattr('airsql.backends.resolve_backend', _boom)

    with DAG(
        dag_id='zero_io_fixture_dag',
        start_date=datetime(2026, 1, 1, tzinfo=UTC),
        schedule='@daily',
        catchup=False,
    ) as dag:
        graph = build_dbt_tasks(
            FIXTURE_PROJECT_ROOT,
            config=DbtBuildConfig(conn_id='pg_analytics'),
            dag=dag,
        )
    assert len(graph.tasks) == 2

    example_mod = importlib.import_module('examples.dbt_compiled_models_dag')
    reloaded = importlib.reload(example_mod)
    assert reloaded.dbt_compiled_models_dag.dag_id == 'dbt_compiled_models_example'


def test_airflow_serialization_preserves_all_dbt_fields_without_leaking_base():
    assert DBT_SERIALIZED_FIELDS.isdisjoint(BaseOperator.get_serialized_fields())
    full_meta = DbtOperatorMetadata(
        unique_id=FCT_MODEL_ID,
        materialized='table',
        project_root='/opt/dbt',
        manifest_path='target/manifest.json',
        compiled_path='target/compiled/m.sql',
        manifest_sha256='a' * 64,
        compiled_sha256='b' * 64,
        expected_bundle_version='v1.2.3',
        bundle_manifest='bundle_manifest.json',
        require_bundle_manifest_version=True,
        max_artifact_age_seconds=600.0,
        verify_artifacts_at_runtime=True,
    )
    with DAG(
        dag_id='test_dbt_ser_dag',
        start_date=datetime(2026, 1, 1, tzinfo=UTC),
        schedule='@daily',
        catchup=False,
    ) as dag:
        graph = build_dbt_tasks(
            FIXTURE_PROJECT_ROOT,
            config=DbtBuildConfig(
                conn_id='pg_analytics',
                expected_bundle_version='v1.0.0',
                bundle_manifest_path='bundle_manifest.json',
                require_bundle_manifest_version=True,
                max_artifact_age_seconds=300.0,
            ),
            dag=dag,
        )
        full_op = DbtTableModelOperator(
            task_id='all_12_fields',
            sql='SELECT 1',
            output_table=Table(
                conn_id='pg_analytics', table_name='analytics.full', db_type='postgres'
            ),
            source_conn='pg_analytics',
            dbt_metadata=full_meta,
            dag=dag,
        )
        _ = full_op

    restored = DagSerialization.from_dict(DagSerialization.to_dict(dag))
    assert set(restored.task_dict) == {STG_MODEL_ID, FCT_MODEL_ID, 'all_12_fields'}
    assert restored.task_dict[STG_MODEL_ID].downstream_task_ids == {FCT_MODEL_ID}
    assert {a.uri for a in restored.task_dict[STG_MODEL_ID].inlets} == {
        'airsql://database/pg_analytics/raw.orders'
    }
    assert {a.uri for a in restored.task_dict[FCT_MODEL_ID].outlets} == {
        'airsql://database/pg_analytics/analytics.fct_customer_orders'
    }
    restored_full = restored.task_dict['all_12_fields']
    for field_name in DBT_SERIALIZED_FIELDS:
        assert getattr(restored_full, field_name) is not None
        assert getattr(restored_full, field_name) == getattr(full_op, field_name)
    for field_name in DBT_SERIALIZED_FIELDS:
        orig_val = getattr(graph.task(FCT_MODEL_ID).operator, field_name)
        if orig_val is not None:
            assert getattr(restored.task_dict[FCT_MODEL_ID], field_name) == orig_val


@pytest.mark.parametrize(
    'reserved_key',
    ['inlets', 'outlets', '_airsql_auto_outlets', 'dbt_verify_artifacts_at_runtime'],
)
def test_reserved_operator_kwargs_rejected(reserved_key: str):
    with pytest.raises(ValueError, match=reserved_key):
        build_dbt_tasks(
            FIXTURE_PROJECT_ROOT,
            config=DbtBuildConfig(
                conn_id='pg_analytics',
                operator_kwargs={reserved_key: 'bad'},
            ),
        )


def test_dagless_build_dbt_tasks_populates_edges():
    graph = build_dbt_tasks(
        FIXTURE_PROJECT_ROOT,
        config=DbtBuildConfig(conn_id='pg_analytics'),
    )
    assert graph.edges == ((STG_MODEL_ID, FCT_MODEL_ID),)


def test_lazy_imports_exclude_dbt_cosmos_sqlglot():
    code = (
        'import sys, airsql.dbt, examples.dbt_compiled_models_dag; '
        'bad = [m for m in ("dbt", "cosmos", "sqlglot") if m in sys.modules]; '
        'assert not bad, f"Unexpected imports: {bad}"'
    )
    proc = subprocess.run(  # noqa: S603
        [sys.executable, '-c', code],
        capture_output=True,
        text=True,
        check=False,
    )
    assert proc.returncode == 0, proc.stderr or proc.stdout


def test_sql_decorator_count_unchanged():
    public_methods = [
        name
        for name in dir(sql)
        if not name.startswith('_') and callable(getattr(sql, name))
    ]
    assert len(public_methods) == 17


# ---------------------------------------------------------------------------
# 7. Cross-engine placement via airsql.planner (no string substitution)
# ---------------------------------------------------------------------------


def test_cross_engine_staged_federated_and_denied_plans():
    loaded = load_dbt_project(FIXTURE_CROSS_ENGINE_ROOT)
    compiled_sql = loaded.compiled_models[CROSS_MODEL_ID].compiled_sql
    staging_route = StagingRoute(
        bucket='example-airsql-staging',
        scheme='gs',
        region='us-central1',
        formats=('parquet',),
        conn_id='bq_analytics',
    )
    federation = FederationMapping(
        source_conn_id='pg_crm',
        target_conn_id='bq_analytics',
        federation_conn_id=(
            'projects/example-analytics/locations/us-central1/connections/cloudsql-crm'
        ),
        mechanism=FederationMechanism.BIGQUERY_EXTERNAL_QUERY,
        region='us-central1',
        approved=True,
        read_only=True,
        source_type=FederationSourceType.CLOUD_SQL_POSTGRES,
    )

    # (a) Staged
    staged_cfg = _cross_engine_config(
        planner_policy=PlannerPolicy(
            movement=MovementMode.ALLOW,
            allow_federation=False,
            allow_staging=True,
            allow_cross_region=False,
            require_same_region_staging=True,
        ),
        staging_routes=(staging_route,),
    )
    staged_plan = plan_dbt_cross_engine_model(loaded, CROSS_MODEL_ID, config=staged_cfg)
    assert staged_plan.is_allowed is True
    assert staged_plan.optimization is not None
    assert staged_plan.optimization.metrics.total_pruned_columns == 6
    assert staged_plan.optimization.metrics.predicates_pushed == 2
    by_name = {b.binding_name: b for b in staged_plan.source_bindings}
    cust_plan = by_name['example-analytics.crm_external.customers']
    ord_plan = by_name['example-analytics.analytics.orders']
    assert cust_plan.placement.value == 'staged_move'
    assert cust_plan.selected_route is not None
    assert cust_plan.selected_route.value == 'staged_object_storage'
    assert ord_plan.placement.value == 'in_place'
    assert ord_plan.selected_route is not None
    assert ord_plan.selected_route.value == 'same_engine_sql'

    staged_graph = build_dbt_tasks(loaded, config=staged_cfg)
    staged_op = staged_graph.task(CROSS_MODEL_ID).operator
    assert staged_op.sql == compiled_sql
    assert staged_op.explain().is_allowed is True

    # (b) Federated
    fed_cfg = _cross_engine_config(
        planner_policy=PlannerPolicy(
            movement=MovementMode.FEDERATED_ONLY,
            allow_federation=True,
            allow_staging=False,
            allow_cross_region=False,
        ),
        federation_mappings=(federation,),
    )
    fed_plan = plan_dbt_cross_engine_model(loaded, CROSS_MODEL_ID, config=fed_cfg)
    assert fed_plan.is_allowed is True
    fed_by_name = {b.binding_name: b for b in fed_plan.source_bindings}
    fed_cust = fed_by_name['example-analytics.crm_external.customers']
    assert fed_cust.placement.value == 'federated_read'
    assert fed_cust.selected_route is not None
    assert fed_cust.selected_route.value == 'federated_query'
    assert all(b.staging_route is None for b in fed_plan.source_bindings)

    # (c) Denied
    denied_cfg = _cross_engine_config(
        planner_policy=PlannerPolicy(
            movement=MovementMode.DENY,
            allow_federation=False,
            allow_staging=False,
        ),
    )
    denied_plan = plan_dbt_cross_engine_model(loaded, CROSS_MODEL_ID, config=denied_cfg)
    assert denied_plan.is_allowed is False


def test_cross_engine_error_guards_and_remap_collisions():
    loaded_shop = load_dbt_project(FIXTURE_PROJECT_ROOT)
    # Cross-engine view model rejected
    with pytest.raises(UnsupportedDbtFeatureError, match='table models'):
        plan_dbt_cross_engine_model(
            loaded_shop,
            STG_MODEL_ID,
            config=DbtBuildConfig(
                conn_id='pg_analytics',
                cross_engine_models={
                    STG_MODEL_ID: DbtCrossEngineModelConfig(execution_engine='postgres')
                },
            ),
        )

    # Mismatched upstream conn_id without DbtCrossEngineModelConfig rejected
    with pytest.raises(UnsupportedDbtFeatureError, match='cross_engine_models'):
        build_dbt_tasks(
            loaded_shop,
            config=DbtBuildConfig(
                conn_id='pg_analytics',
                model_conn_ids={FCT_MODEL_ID: 'pg_other'},
            ),
        )

    # Remapping collisions in source_schemas and source_stats raise DbtManifestError
    loaded_cross = load_dbt_project(FIXTURE_CROSS_ENGINE_ROOT)
    schema_collision_cfg = _cross_engine_config(
        planner_policy=PlannerPolicy(movement=MovementMode.DENY),
        source_schemas={
            'source.airsql_cross.crm.customers': {'customer_id': 'bigint'},
            'example-analytics.crm_external.customers': {'customer_id': 'bigint'},
        },
    )
    with pytest.raises(DbtManifestError, match='source_schemas'):
        plan_dbt_cross_engine_model(
            loaded_cross, CROSS_MODEL_ID, config=schema_collision_cfg
        )

    stats_collision_cfg = _cross_engine_config(
        planner_policy=PlannerPolicy(movement=MovementMode.DENY),
        source_stats={
            'source.airsql_cross.crm.customers': TableStatistics(row_count=10),
            'example-analytics.crm_external.customers': TableStatistics(row_count=10),
        },
    )
    with pytest.raises(DbtManifestError, match='source_stats'):
        plan_dbt_cross_engine_model(
            loaded_cross, CROSS_MODEL_ID, config=stats_collision_cfg
        )


def test_example_dag_cross_engine_plan_helpers():
    example_mod = importlib.import_module('examples.dbt_compiled_models_dag')
    assert example_mod.build_cross_engine_dbt_staged_plan().is_allowed is True
    assert example_mod.build_cross_engine_dbt_federated_plan().is_allowed is True
