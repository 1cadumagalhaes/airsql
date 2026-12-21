"""Standalone compatibility matrix runner for AirSQL.

This script runs inside a clean, wheel-installed virtual environment with zero
dev dependencies (no pytest, no PyYAML). It executes the public-API,
upstream-kwarg, serde, OpenLineage, and optional-extra boundary checks for one
compatibility profile, renders JSON and Markdown reports, and exits non-zero on
any failure or unexpected/silent skip.
"""

from __future__ import annotations

import argparse
import importlib.util
import inspect
import json
import os
import re
import subprocess
import sys
import tempfile
import time
from collections.abc import Mapping
from contextlib import contextmanager, suppress
from dataclasses import asdict, dataclass
from datetime import UTC, datetime, timedelta
from importlib.metadata import PackageNotFoundError, version
from pathlib import Path
from typing import TYPE_CHECKING, cast

if TYPE_CHECKING:
    from collections.abc import Callable, Generator, Sequence
    from typing import Any, Literal

    from airflow.sdk import Context

    from airsql.analysis.types import SchemaCatalogInput
    from airsql.table import Table

TRACKED_PACKAGES: tuple[str, ...] = (
    'airsql',
    'apache-airflow',
    'apache-airflow-task-sdk',
    'apache-airflow-providers-common-sql',
    'apache-airflow-providers-google',
    'apache-airflow-providers-postgres',
    'apache-airflow-providers-trino',
    'apache-airflow-providers-openlineage',
    'apache-airflow-providers-standard',
    'apache-airflow-providers-common-io',
    'pandas',
    'pyarrow',
    'pydantic',
    'minijinja',
    'sqlalchemy',
    'psycopg',
    'db-dtypes',
    'sqlglot',
    'duckdb',
    'datafusion',
    'polars',
)

DOCUMENTED_INCOMPATIBILITIES: tuple[dict[str, str], ...] = (
    {
        'combination': 'Python < 3.12',
        'status': 'unsupported',
        'reason': (
            'AirSQL requires Python >=3.12 and uses PEP 695 type aliases that '
            'earlier interpreters cannot parse.'
        ),
        'remediation': 'Upgrade to Python 3.12 or 3.13.',
    },
    {
        'combination': 'Apache Airflow 2.x (< 3.0.0)',
        'status': 'unsupported',
        'reason': (
            'AirSQL targets the Airflow 3 Task SDK (airflow.sdk); Airflow 2 ships '
            'a different decorator and serialization model.'
        ),
        'remediation': 'Upgrade to Apache Airflow >= 3.3.1.',
    },
    {
        'combination': 'Apache Airflow 3.0.x (3.0.0-3.0.6, task-sdk 1.0.x)',
        'status': 'incompatible',
        'reason': (
            'apache-airflow-core 3.0.x pins sqlalchemy<2.0, '
            'airflow.sdk.bases.decorator lacks determine_kwargs, and '
            'airflow.sdk.serde is absent.'
        ),
        'remediation': 'Upgrade to Apache Airflow >= 3.3.1.',
    },
    {
        'combination': 'Apache Airflow 3.1.x (3.1.0-3.1.8, task-sdk 1.1.x)',
        'status': 'incompatible',
        'reason': (
            'airflow.sdk.bases.decorator lacks determine_kwargs, breaking '
            'import airsql and DAG parsing; 3.1.0 also fails with structlog>=26.'
        ),
        'remediation': 'Upgrade to Apache Airflow >= 3.3.1.',
    },
    {
        'combination': (
            'Apache Airflow 3.2.x-3.3.0 (task-sdk 1.2.x-1.3.0) with pandas >= 3.0.1'
        ),
        'status': 'incompatible',
        'reason': (
            'airflow.sdk.serde.serialize raises TypeError for pandas.DataFrame '
            'because pandas 3 moved DataFrame.__module__ to pandas and task-sdk '
            'only supports it from 1.3.1.'
        ),
        'remediation': (
            'Upgrade every Airflow component, especially workers, to '
            'Apache Airflow >= 3.3.1.'
        ),
    },
    {
        'combination': (
            'apache-airflow-providers-openlineage < 2.10.0 on Apache Airflow >= 3.3.1'
        ),
        'status': 'incompatible',
        'reason': (
            'The provider installs but crashes on import by referencing removed '
            'Airflow internals: airflow.models.Operator (2.0.0), '
            'airflow.utils.module_loading (2.1.0-2.7.0), and '
            'airflow.models.mappedoperator (2.8.0-2.9.0).'
        ),
        'remediation': (
            'Install apache-airflow-providers-openlineage >= 2.10.0; AirSQL '
            'declares this floor in the openlineage and all extras.'
        ),
    },
    {
        'combination': 'pandas < 3.0.1 or missing pyarrow',
        'status': 'unsupported',
        'reason': (
            'Below the dependency floor and breaks Arrow-backed dtype '
            'normalization plus the native Airflow DataFrame XCom serde guarantees.'
        ),
        'remediation': (
            'Install the dataframe extra (pandas>=3.0.1, pyarrow>=23.0.1).'
        ),
    },
)

CHECK_CATEGORIES: dict[str, str] = {
    'environment_versions': 'environment',
    'example_dags_parse': 'dag_parse',
    'decorators_public_api': 'public_api',
    'operators_public_api': 'public_api',
    'transfers_public_api': 'public_api',
    'sensors_public_api': 'public_api',
    'upstream_kwargs_core': 'upstream_compat',
    'upstream_kwargs_postgres': 'upstream_compat',
    'upstream_kwargs_google': 'upstream_compat',
    'xcom_serde_dataframe': 'dataframe',
    'openlineage_facets': 'openlineage',
    'optional_extras_boundaries': 'extras',
}
CHECK_NAMES: tuple[str, ...] = tuple(CHECK_CATEGORIES)
_EXPECTED_OPERATOR_COUNT = 12
_COMPAT_MAX_BYTES = 1000
_EXPECTED_SCHEMA_FIELDS = 2
_SAMPLE_VALUE = 5
_SAMPLE_OTHER = 7
_SAMPLE_CONTEXT = 2
PROFILES: tuple[str, ...] = (
    'minimum',
    'current',
    'all',
    'default',
    'core',
    'postgres',
    'bigquery',
    'dataframe',
    'openlineage',
    'analysis',
    'trino',
    'duckdb',
    'datafusion',
    'polars',
)

_CORE_REQUIRED: tuple[str, ...] = (
    'environment_versions',
    'example_dags_parse',
    'decorators_public_api',
    'operators_public_api',
    'transfers_public_api',
    'sensors_public_api',
    'upstream_kwargs_core',
    'optional_extras_boundaries',
)
_PROFILE_EXPECTATIONS: dict[str, tuple[tuple[str, ...], tuple[str, ...]]] = {
    'minimum': (CHECK_NAMES, ()),
    'current': (CHECK_NAMES, ()),
    'all': (CHECK_NAMES, ()),
    'default': (
        (
            *_CORE_REQUIRED,
            'upstream_kwargs_postgres',
            'upstream_kwargs_google',
            'xcom_serde_dataframe',
        ),
        ('openlineage_facets',),
    ),
    'core': (
        _CORE_REQUIRED,
        (
            'upstream_kwargs_postgres',
            'upstream_kwargs_google',
            'xcom_serde_dataframe',
            'openlineage_facets',
        ),
    ),
    'postgres': (
        (*_CORE_REQUIRED, 'upstream_kwargs_postgres'),
        ('upstream_kwargs_google', 'xcom_serde_dataframe', 'openlineage_facets'),
    ),
    'bigquery': (
        (*_CORE_REQUIRED, 'upstream_kwargs_google', 'xcom_serde_dataframe'),
        ('upstream_kwargs_postgres', 'openlineage_facets'),
    ),
    'dataframe': (
        (*_CORE_REQUIRED, 'xcom_serde_dataframe'),
        (
            'upstream_kwargs_postgres',
            'upstream_kwargs_google',
            'openlineage_facets',
        ),
    ),
    'openlineage': (
        (*_CORE_REQUIRED, 'openlineage_facets'),
        (
            'upstream_kwargs_postgres',
            'upstream_kwargs_google',
            'xcom_serde_dataframe',
        ),
    ),
    'analysis': (
        _CORE_REQUIRED,
        (
            'upstream_kwargs_postgres',
            'upstream_kwargs_google',
            'xcom_serde_dataframe',
            'openlineage_facets',
        ),
    ),
    'trino': (
        _CORE_REQUIRED,
        (
            'upstream_kwargs_postgres',
            'upstream_kwargs_google',
            'xcom_serde_dataframe',
            'openlineage_facets',
        ),
    ),
    'duckdb': (
        _CORE_REQUIRED,
        (
            'upstream_kwargs_postgres',
            'upstream_kwargs_google',
            'xcom_serde_dataframe',
            'openlineage_facets',
        ),
    ),
    'datafusion': (
        _CORE_REQUIRED,
        (
            'upstream_kwargs_postgres',
            'upstream_kwargs_google',
            'xcom_serde_dataframe',
            'openlineage_facets',
        ),
    ),
    'polars': (
        _CORE_REQUIRED,
        (
            'upstream_kwargs_postgres',
            'upstream_kwargs_google',
            'xcom_serde_dataframe',
            'openlineage_facets',
        ),
    ),
}

_EXTRAS_MODULES: dict[str, str] = {
    'psycopg': 'psycopg',
    'pandas': 'pandas',
    'pyarrow': 'pyarrow',
    'db_dtypes': 'db_dtypes',
    'postgres': 'airflow.providers.postgres',
    'google': 'airflow.providers.google',
    'bigquery_client': 'google.cloud.bigquery',
    'openlineage': 'openlineage',
    'sqlglot': 'sqlglot',
    'trino': 'airflow.providers.trino',
    'trino_client': 'trino',
    'duckdb': 'duckdb',
    'datafusion': 'datafusion',
    'polars': 'polars',
}
_ALL_EXTRAS_PRESENT: tuple[str, ...] = tuple(_EXTRAS_MODULES)
_BOUNDARY_EXPECTATIONS: dict[str, tuple[tuple[str, ...], tuple[str, ...]]] = {
    'minimum': (_ALL_EXTRAS_PRESENT, ()),
    'current': (_ALL_EXTRAS_PRESENT, ()),
    'all': (_ALL_EXTRAS_PRESENT, ()),
    'default': (
        (
            'psycopg',
            'pandas',
            'pyarrow',
            'db_dtypes',
            'postgres',
            'google',
            'bigquery_client',
        ),
        (
            'openlineage',
            'trino',
            'trino_client',
            'duckdb',
            'datafusion',
            'polars',
        ),
    ),
    'core': ((), _ALL_EXTRAS_PRESENT),
    'postgres': (
        ('postgres', 'psycopg'),
        (
            'google',
            'bigquery_client',
            'pandas',
            'pyarrow',
            'db_dtypes',
            'openlineage',
            'sqlglot',
            'trino',
            'trino_client',
            'duckdb',
            'datafusion',
            'polars',
        ),
    ),
    'bigquery': (
        ('google', 'bigquery_client', 'db_dtypes'),
        (
            'postgres',
            'psycopg',
            'openlineage',
            'sqlglot',
            'trino',
            'trino_client',
            'duckdb',
            'datafusion',
            'polars',
        ),
    ),
    'dataframe': (
        ('pandas', 'pyarrow'),
        (
            'postgres',
            'psycopg',
            'google',
            'bigquery_client',
            'db_dtypes',
            'openlineage',
            'sqlglot',
            'trino',
            'trino_client',
            'duckdb',
            'datafusion',
            'polars',
        ),
    ),
    'openlineage': (
        ('openlineage',),
        (
            'psycopg',
            'pandas',
            'pyarrow',
            'db_dtypes',
            'postgres',
            'google',
            'bigquery_client',
            'sqlglot',
            'trino',
            'trino_client',
            'duckdb',
            'datafusion',
            'polars',
        ),
    ),
    'analysis': (
        ('sqlglot',),
        (
            'psycopg',
            'pandas',
            'pyarrow',
            'db_dtypes',
            'postgres',
            'google',
            'bigquery_client',
            'openlineage',
            'trino',
            'trino_client',
            'duckdb',
            'datafusion',
            'polars',
        ),
    ),
    'trino': (
        ('trino', 'trino_client'),
        (
            'psycopg',
            'pyarrow',
            'db_dtypes',
            'postgres',
            'google',
            'bigquery_client',
            'openlineage',
            'sqlglot',
            'duckdb',
            'datafusion',
            'polars',
        ),
    ),
    'duckdb': (
        ('duckdb',),
        (
            'psycopg',
            'pandas',
            'pyarrow',
            'db_dtypes',
            'postgres',
            'google',
            'bigquery_client',
            'openlineage',
            'sqlglot',
            'trino',
            'trino_client',
            'datafusion',
            'polars',
        ),
    ),
    'datafusion': (
        ('datafusion', 'pyarrow'),
        (
            'psycopg',
            'pandas',
            'db_dtypes',
            'postgres',
            'google',
            'bigquery_client',
            'openlineage',
            'sqlglot',
            'trino',
            'trino_client',
            'duckdb',
            'polars',
        ),
    ),
    'polars': (
        ('polars',),
        (
            'psycopg',
            'pandas',
            'pyarrow',
            'db_dtypes',
            'postgres',
            'google',
            'bigquery_client',
            'openlineage',
            'sqlglot',
            'trino',
            'trino_client',
            'duckdb',
            'datafusion',
        ),
    ),
}

_XCOM_MUTATION_GUARD = """
import sys
import airflow.sdk.serde as serde
from airflow.sdk.configuration import conf


class _GuardedDict(dict):
    def _reject(self, *args, **kwargs):
        raise AssertionError(f'serde registry mutated: {args!r}')

    __setitem__ = __delitem__ = pop = popitem = clear = update = setdefault = _reject


class _GuardedSet(set):
    def _reject(self, *args, **kwargs):
        raise AssertionError(f'serde allowlist mutated: {args!r}')

    add = update = remove = discard = pop = clear = _reject


allowed_before = conf.get('core', 'allowed_deserialization_classes')
regexp_before = conf.get('core', 'allowed_deserialization_classes_regexp')

for name in ('_serializers', '_deserializers'):
    getattr(serde, name).pop('pandas.DataFrame', None)
serde._extra_allowed.discard('pandas.DataFrame')

serde._serializers = _GuardedDict(serde._serializers)
serde._deserializers = _GuardedDict(serde._deserializers)
serde._stringifiers = _GuardedDict(serde._stringifiers)
serde._extra_allowed = _GuardedSet(serde._extra_allowed)

import airsql  # noqa: E402, F401

assert 'pandas.DataFrame' not in serde._serializers
assert 'pandas.DataFrame' not in serde._deserializers
assert 'pandas.DataFrame' not in serde._extra_allowed
assert conf.get('core', 'allowed_deserialization_classes') == allowed_before
assert conf.get('core', 'allowed_deserialization_classes_regexp') == regexp_before
sys.stdout.write('XCOM_SERDE_MUTATION_GUARD_OK')
"""


@dataclass
class CheckResult:
    """Outcome of one compatibility check."""

    name: str
    category: str
    status: Literal['passed', 'skipped', 'failed']
    detail: str
    skip_reason: str | None = None
    duration_ms: float = 0.0


class _SkipCheck(Exception):
    def __init__(self, reason: str) -> None:
        self.reason = reason
        super().__init__(reason)


def _assert_condition(condition: object, message: str) -> None:
    if not condition:
        raise AssertionError(message)


def _python_version_string() -> str:
    info = sys.version_info
    return f'{info.major}.{info.minor}.{info.micro}'


def _version_tuple(raw: str) -> tuple[int, ...]:
    match = re.match(r'^(\d+)(?:\.(\d+))?(?:\.(\d+))?', raw)
    if match is None:
        return (0,)
    return tuple(int(part) for part in match.groups() if part is not None)


def _installed_versions() -> dict[str, str]:
    versions: dict[str, str] = {}
    for package in TRACKED_PACKAGES:
        try:
            versions[package] = version(package)
        except PackageNotFoundError:
            versions[package] = 'missing'
    return versions


def _module_missing(module_name: str) -> bool:
    try:
        return importlib.util.find_spec(module_name) is None
    except (ImportError, ModuleNotFoundError, ValueError):
        return True


@contextmanager
def _temporary_env(name: str, value: str) -> Generator[None]:
    previous = os.environ.get(name)
    os.environ[name] = value
    try:
        yield
    finally:
        if previous is None:
            os.environ.pop(name, None)
        else:
            os.environ[name] = previous


def _target_name(target: object) -> str:
    if inspect.isclass(target):
        return target.__name__
    name = getattr(target, '__qualname__', None) or getattr(target, '__name__', None)
    return str(name) if name is not None else type(target).__name__


def _keyword_names_from_signature(signature: inspect.Signature) -> set[str]:
    return {
        name
        for name, parameter in signature.parameters.items()
        if name != 'self'
        and parameter.kind
        in (
            inspect.Parameter.POSITIONAL_OR_KEYWORD,
            inspect.Parameter.KEYWORD_ONLY,
        )
    }


def _declared_keyword_names(target: Callable[..., Any]) -> set[str]:
    if not inspect.isclass(target):
        try:
            signature = inspect.signature(target)
        except (TypeError, ValueError):
            return set()
        return _keyword_names_from_signature(signature)
    names: set[str] = set()
    with suppress(TypeError, ValueError):
        names |= _keyword_names_from_signature(inspect.signature(target))
    for cls in target.__mro__:
        init = cls.__dict__.get('__init__')
        if init is None:
            continue
        try:
            names |= _keyword_names_from_signature(inspect.signature(init))
        except (TypeError, ValueError):
            continue
    return names


def validate_callable_kwargs(
    target: Callable[..., Any],
    kwargs: Mapping[str, Any],
    *,
    label: str,
) -> None:
    """Validate that every keyword argument is explicitly accepted by target.

    ``inspect.Signature.bind`` catches missing or malformed calls; the explicit
    parameter check also catches drift where an upstream class loses a named
    parameter but keeps ``**kwargs``.
    """
    try:
        signature = inspect.signature(target)
    except (TypeError, ValueError) as exc:
        raise AssertionError(
            f'{label}: cannot inspect signature of {_target_name(target)}: {exc}'
        ) from exc
    bind_args: tuple[object, ...] = ()
    if not inspect.isclass(target) and 'self' in signature.parameters:
        bind_args = (object(),)
    try:
        signature.bind(*bind_args, **kwargs)
    except TypeError as exc:
        raise AssertionError(
            f'{label}: incompatible call signature for {_target_name(target)}: '
            f'{exc}; keyword arguments: {sorted(kwargs)}'
        ) from exc
    declared = _declared_keyword_names(target)
    unsupported = sorted(key for key in kwargs if key not in declared)
    if unsupported:
        raise AssertionError(
            f'{label}: unsupported keyword argument(s) {unsupported} for '
            f'{_target_name(target)}; supported parameters: {sorted(declared)}'
        )


def _guard_python_and_pandas(
    versions: Mapping[str, str], *, profile: str | None = None
) -> None:
    if sys.version_info < (3, 12):  # noqa: UP036
        raise AssertionError(
            'Unsupported Python < 3.12: AirSQL requires Python 3.12 or 3.13.'
        )
    pandas_ver = versions.get('pandas', 'missing')
    if pandas_ver == 'missing':
        return
    if _version_tuple(pandas_ver) < (3, 0, 1):
        raise AssertionError(
            f'Unsupported pandas {pandas_ver}: AirSQL requires pandas >= 3.0.1.'
        )
    if profile != 'trino' and versions.get('pyarrow', 'missing') == 'missing':
        raise AssertionError(
            'Missing pyarrow: AirSQL requires pyarrow >= 23.0.1 alongside pandas.'
        )


def _guard_airflow(versions: Mapping[str, str]) -> None:
    airflow = versions.get('apache-airflow', 'missing')
    if airflow == 'missing':
        return
    airflow_ver = _version_tuple(airflow)
    if airflow_ver < (3, 0, 0):
        raise AssertionError(
            f'Unsupported Apache Airflow {airflow}: AirSQL targets Airflow 3 '
            '(>= 3.3.1).'
        )
    if airflow_ver[:2] in {(3, 0), (3, 1)}:
        task_sdk = versions.get('apache-airflow-task-sdk', 'missing')
        raise AssertionError(
            f'Incompatible Apache Airflow {airflow} (task-sdk {task_sdk}): '
            'required Task SDK APIs are missing; upgrade to >= 3.3.1.'
        )
    pandas_ver = versions.get('pandas', 'missing')
    if (
        airflow_ver < (3, 3, 1)
        and pandas_ver != 'missing'
        and _version_tuple(pandas_ver) >= (3, 0, 1)
    ):
        raise AssertionError(
            f'Incompatible Apache Airflow {airflow} with pandas {pandas_ver}: '
            'DataFrame XCom serialization requires Apache Airflow >= 3.3.1.'
        )
    openlineage = versions.get('apache-airflow-providers-openlineage', 'missing')
    if (
        airflow_ver >= (3, 3, 1)
        and openlineage != 'missing'
        and _version_tuple(openlineage) < (2, 10, 0)
    ):
        raise AssertionError(
            f'Incompatible apache-airflow-providers-openlineage {openlineage}: '
            'requires >= 2.10.0 on Apache Airflow >= 3.3.1.'
        )


def _check_environment_versions(profile: str | None = None) -> str:
    versions = _installed_versions()
    for package in (
        'airsql',
        'apache-airflow',
        'apache-airflow-providers-common-sql',
        'pydantic',
        'minijinja',
    ):
        _assert_condition(
            versions.get(package, 'missing') != 'missing',
            f'required package {package!r} is not installed',
        )
    _guard_python_and_pandas(versions, profile=profile)
    _guard_airflow(versions)
    return '; '.join(f'{name}={versions[name]}' for name in TRACKED_PACKAGES)


def _extract_python_block(markdown: str, marker: str) -> str | None:
    for match in re.finditer(r'```python\n(.*?)```', markdown, flags=re.DOTALL):
        block = match.group(1)
        if marker in block:
            return block
    return None


def _execute_example_block(block: str) -> object:
    cleaned = block.rstrip()
    call = 'daily_orders_pipeline()'
    if not cleaned.endswith(call):
        raise AssertionError(f'example block does not end with {call}')
    source = cleaned[: -len(call)] + 'compat_example_dag = daily_orders_pipeline()\n'
    namespace: dict[str, object] = {'__name__': 'airsql_compat_example'}
    exec(compile(source, '<docs/examples/index.md>', 'exec'), namespace)  # noqa: S102
    return namespace['compat_example_dag']


def _verify_representative_ops(ops: Sequence[object]) -> None:
    from airsql.definition import SQLTransformationDefinition, inspect_static  # noqa: PLC0415

    for op in ops:
        definition = getattr(op, 'definition', None)
        _assert_condition(
            isinstance(definition, SQLTransformationDefinition),
            f'{type(op).__name__}.definition is not SQLTransformationDefinition',
        )
        payload = cast('Any', definition).to_dict()
        _assert_condition(
            isinstance(payload, dict) and bool(payload),
            f'{type(op).__name__}.definition.to_dict() returned empty payload',
        )
        json.dumps(payload)
        static = inspect_static(op)
        _assert_condition(
            static.to_dict() == cast('Any', op).inspect_static().to_dict(),
            f'{type(op).__name__} inspect_static mismatch',
        )


def _verify_representative_dag() -> str:
    from airflow.sdk import DAG  # noqa: PLC0415
    from airflow.serialization.serialized_objects import DagSerialization  # noqa: PLC0415

    from airsql import File, Table, sql  # noqa: PLC0415
    from airsql.operators import SQLAppendOperator, SQLQueryOperator  # noqa: PLC0415
    from airsql.sensors import (  # noqa: PLC0415
        BigQuerySqlSensor,
        BigQueryTableExistenceSensor,
        PostgresSqlSensor,
    )
    from airsql.transfers import PostgresToBigQueryOperator  # noqa: PLC0415

    dst = Table(conn_id='compat_pg', table_name='public.compat_dst', db_type='postgres')
    src = Table(conn_id='compat_pg', table_name='public.compat_src', db_type='postgres')
    temp_table = Table(
        conn_id='compat_pg',
        table_name='compat_stage',
        temporary=True,
        temp_schema='compat_tmp',
        db_type='postgres',
    )
    with tempfile.TemporaryDirectory() as tmp:
        tmp_path = Path(tmp)
        (tmp_path / 'compat_stage.sql').write_text(
            "SELECT '{{ ds }}' AS ds, id FROM public.compat_src", encoding='utf-8'
        )
        sql_file = File(
            'compat_stage.sql',
            variables={'ds': '2026-01-01'},
            base_path=tmp_path,
        )
        with DAG(
            'compat_representative',
            schedule=None,
            start_date=datetime(2026, 1, 1, tzinfo=UTC),
        ) as dag:

            @sql.merge(
                output_table=dst,
                conflict_columns=['id'],
                update_columns=['ds'],
                source_conn='compat_pg',
                source_table=src,
            )
            def compat_merge() -> str:
                return "SELECT id, '{{ ds }}' AS ds FROM public.compat_src"

            merge_arg = compat_merge()
            file_op = SQLAppendOperator(
                task_id='compat_file_append',
                sql=sql_file,
                output_table=temp_table,
                source_conn='compat_pg',
                source_table=src,
            )
            query_op = SQLQueryOperator(
                task_id='compat_query',
                sql='SELECT 1 AS id',
                output_table=dst,
                source_conn='compat_pg',
                source_table=src,
                pre_truncate=True,
            )
            PostgresSqlSensor(
                task_id='compat_pg_sensor',
                conn_id='compat_pg',
                sql='SELECT 1',
            )
            BigQuerySqlSensor(
                task_id='compat_bq_sensor',
                conn_id='compat_gcp',
                sql='SELECT 1',
                maximum_bytes_billed=_COMPAT_MAX_BYTES,
                deferrable=True,
            )
            BigQueryTableExistenceSensor(
                task_id='compat_bq_exists',
                table='compat-proj.compat_ds.compat_tbl',
            )
            PostgresToBigQueryOperator(
                task_id='compat_transfer',
                postgres_conn_id='compat_pg',
                sql='SELECT 1 AS id',
                destination_project_dataset_table='compat-proj.compat_ds.compat_dst',
                gcs_bucket='compat-bucket',
            )
            cast('Any', merge_arg).operator >> query_op >> file_op

        expected = {
            'compat_merge',
            'compat_file_append',
            'compat_query',
            'compat_pg_sensor',
            'compat_bq_sensor',
            'compat_bq_exists',
            'compat_transfer',
        }
        task_ids = set(getattr(dag, 'task_ids', ()))
        missing = sorted(expected - task_ids)
        _assert_condition(not missing, f'representative DAG missing tasks: {missing}')
        merge_op = getattr(merge_arg, 'operator', None)
        _verify_representative_ops([merge_op, query_op, file_op])
        _assert_condition(
            temp_table.temporary is True
            and temp_table.effective_postgres_name() == ('compat_tmp', 'compat_stage'),
            'temporary Table helpers returned unexpected values',
        )
        provider_kind = file_op.definition.to_dict()['provider']['kind']
        _assert_condition(
            provider_kind == 'file',
            f'File-backed operator provider kind was {provider_kind!r}',
        )
        rendered = sql_file.render({'ds': '2026-01-02'})
        _assert_condition(
            '2026-01-02' in rendered,
            'File.render did not substitute runtime variables',
        )
        blob = DagSerialization.to_dict(dag)
        _assert_condition(isinstance(blob, dict), 'DAG serialization payload invalid')
        restored = DagSerialization.from_dict(blob)
        restored_ids = set(getattr(restored, 'task_dict', {}))
        _assert_condition(
            restored_ids == task_ids,
            f'DAG serialization round-trip changed tasks: {sorted(restored_ids)}',
        )
    return f'representative DAG parsed with {len(task_ids)} tasks'


def _check_example_dags_parse(repo_root: Path) -> str:
    details: list[str] = []
    docs = repo_root / 'docs' / 'examples' / 'index.md'
    if docs.is_file():
        block = _extract_python_block(
            docs.read_text(encoding='utf-8'), 'daily_orders_pipeline'
        )
        _assert_condition(
            block is not None,
            f'Python example block for daily_orders_pipeline missing in {docs}',
        )
        example_dag = _execute_example_block(block or '')
        example_tasks = set(getattr(example_dag, 'task_ids', ()))
        expected = {
            'merge_orders',
            'verify_orders',
            'sync_orders_to_bq',
            'confirm_bq_orders',
        }
        missing = sorted(expected - example_tasks)
        _assert_condition(not missing, f'docs example DAG missing tasks: {missing}')
        details.append(f'docs example parsed with {len(example_tasks)} tasks')
    else:
        details.append(f'docs example absent at {docs}')
    details.append(_verify_representative_dag())
    preload_dag_path = repo_root / 'examples' / 'file_check_preload_dag.py'
    if preload_dag_path.is_file():
        spec = importlib.util.spec_from_file_location(
            'airsql_compat_file_check_preload_dag', preload_dag_path
        )
        _assert_condition(
            spec is not None and spec.loader is not None,
            f'Could not create import spec for {preload_dag_path}',
        )
        assert spec is not None  # noqa: S101
        assert spec.loader is not None  # noqa: S101
        before_df = 'datafusion' in sys.modules
        before_pa = 'pyarrow' in sys.modules
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
        _assert_condition(
            before_df or 'datafusion' not in sys.modules,
            'file_check_preload_dag.py eagerly imported datafusion',
        )
        _assert_condition(
            before_pa or 'pyarrow' not in sys.modules,
            'file_check_preload_dag.py eagerly imported pyarrow',
        )
        preload_dag = getattr(module, 'dag', None)
        preload_tasks = set(getattr(preload_dag, 'task_ids', ()))
        _assert_condition(
            bool(preload_tasks),
            'file_check_preload_dag.py did not expose a DAG with tasks',
        )
        details.append(
            f'file_check_preload_dag.py parsed with {len(preload_tasks)} tasks'
        )
    return '; '.join(details)


def _decorator_metadata(
    name: str, result: object, expected_in: str | None, expected_out: str | None
) -> tuple[str, object, str | None, str | None]:
    return name, result, expected_in, expected_out


def _define_query_decorators(
    dst: Table, src: Table
) -> list[tuple[str, object, str | None, str | None]]:
    from airsql import sql  # noqa: PLC0415

    src_uri, dst_uri = src.as_asset().uri, dst.as_asset().uri
    arms: list[tuple[str, object, str | None, str | None]] = []

    @sql.query(output_table=dst, source_conn='compat_pg', source_table=src)
    def compat_query() -> str:
        return 'SELECT 1 AS id'

    arms.append(_decorator_metadata('query', compat_query(), src_uri, dst_uri))

    @sql.append(output_table=dst, source_conn='compat_pg', source_table=src)
    def compat_append() -> str:
        return 'SELECT 1 AS id'

    arms.append(_decorator_metadata('append', compat_append(), src_uri, dst_uri))

    @sql.replace(output_table=dst, source_conn='compat_pg', source_table=src)
    def compat_replace() -> str:
        return 'SELECT 1 AS id'

    arms.append(_decorator_metadata('replace', compat_replace(), src_uri, dst_uri))

    @sql.truncate(output_table=dst, source_conn='compat_pg', source_table=src)
    def compat_truncate() -> str:
        return 'SELECT 1 AS id'

    arms.append(_decorator_metadata('truncate', compat_truncate(), src_uri, dst_uri))

    @sql.merge(
        output_table=dst,
        conflict_columns=['id'],
        update_columns=['v'],
        source_conn='compat_pg',
        source_table=src,
    )
    def compat_merge_decorator() -> str:
        return 'SELECT 1 AS id'

    arms.append(
        _decorator_metadata('merge', compat_merge_decorator(), src_uri, dst_uri)
    )

    @sql.delete_insert(
        output_table=dst,
        delete_where='id > 0',
        source_conn='compat_pg',
        source_table=src,
    )
    def compat_delete_insert() -> str:
        return 'SELECT 1 AS id'

    arms.append(
        _decorator_metadata('delete_insert', compat_delete_insert(), src_uri, dst_uri)
    )

    @sql.ddl(output_table=dst, source_conn='compat_pg', source_table=src)
    def compat_ddl() -> str:
        return 'CREATE TABLE compat_dst (id INTEGER)'

    arms.append(_decorator_metadata('ddl', compat_ddl(), src_uri, dst_uri))
    return arms


def _define_etl_decorators(
    dst: Table, src: Table
) -> list[tuple[str, object, str | None, str | None]]:
    from airsql import sql  # noqa: PLC0415

    src_uri, dst_uri = src.as_asset().uri, dst.as_asset().uri
    arms: list[tuple[str, object, str | None, str | None]] = []

    @sql.extract_and_load(
        output_table=dst,
        source_conn='compat_pg',
        source_table=src,
        timestamp_column='updated_at',
    )
    def compat_extract_and_load() -> str:
        return 'SELECT 1 AS id'

    arms.append(
        _decorator_metadata(
            'extract_and_load', compat_extract_and_load(), src_uri, dst_uri
        )
    )

    @sql.extract_and_merge(
        output_table=dst,
        conflict_columns=['id'],
        update_columns=['v'],
        source_conn='compat_pg',
        source_table=src,
        timestamp_column='updated_at',
    )
    def compat_extract_and_merge() -> str:
        return 'SELECT 1 AS id'

    arms.append(
        _decorator_metadata(
            'extract_and_merge', compat_extract_and_merge(), src_uri, dst_uri
        )
    )
    return arms


def _define_file_pipeline_decorators(
    dst: Table, src: Table
) -> list[tuple[str, object, str | None, str | None]]:
    from airsql import sql  # noqa: PLC0415

    src_uri, dst_uri = src.as_asset().uri, dst.as_asset().uri
    export_uri = 'file:///tmp/compat_export.parquet'
    arms: list[tuple[str, object, str | None, str | None]] = []

    @sql.export(
        path=export_uri,
        source_conn='compat_pg',
        source_table=src,
    )
    def compat_export() -> str:
        return 'SELECT 1 AS id'

    arms.append(_decorator_metadata('export', compat_export(), src_uri, export_uri))

    @sql.load(
        output_table=dst,
        path=export_uri,
        if_exists='replace',
    )
    def compat_load() -> object:
        return None

    arms.append(_decorator_metadata('load', compat_load(), export_uri, dst_uri))
    return arms


def _define_read_decorators(
    src: Table,
) -> list[tuple[str, object, str | None, str | None]]:
    from airsql import sql  # noqa: PLC0415

    src_uri = src.as_asset().uri
    arms: list[tuple[str, object, str | None, str | None]] = []

    @sql.dataframe(source_conn='compat_pg', source_table=src)
    def compat_dataframe() -> str:
        return 'SELECT 1 AS id'

    arms.append(_decorator_metadata('dataframe', compat_dataframe(), src_uri, None))

    @sql.records(source_conn='compat_pg', source_table=src)
    def compat_records() -> str:
        return 'SELECT 1 AS id'

    arms.append(_decorator_metadata('records', compat_records(), src_uri, None))

    @sql.scalar(source_conn='compat_pg', source_table=src)
    def compat_scalar() -> str:
        return 'SELECT 1'

    arms.append(_decorator_metadata('scalar', compat_scalar(), src_uri, None))

    @sql.check(conn_id='compat_pg', source_table=src)
    def compat_check() -> str:
        return 'SELECT 1'

    arms.append(_decorator_metadata('check', compat_check(), src_uri, None))
    return arms


def _define_dataframe_decorators(
    dst: Table,
) -> list[tuple[str, object, str | None, str | None]]:
    from airsql import sql  # noqa: PLC0415

    arms: list[tuple[str, object, str | None, str | None]] = []

    @sql.load_dataframe(output_table=dst)
    def compat_load_dataframe() -> object:
        return None

    arms.append(
        _decorator_metadata('load_dataframe', compat_load_dataframe(), None, None)
    )

    @sql.merge_dataframe(
        output_table=dst,
        conflict_columns=['id'],
        update_columns=['v'],
    )
    def compat_merge_dataframe() -> object:
        return None

    arms.append(
        _decorator_metadata('merge_dataframe', compat_merge_dataframe(), None, None)
    )
    return arms


def _verify_taskflow_decorator(
    name: str,
    result: object,
    expected_in: str | None,
    expected_out: str | None,
) -> None:
    from airflow.sdk import XComArg  # noqa: PLC0415

    from airsql.definition import inspect_static  # noqa: PLC0415

    _assert_condition(
        isinstance(result, XComArg),
        f'@sql.{name} returned {type(result).__name__}, expected XComArg',
    )
    op = cast('Any', getattr(result, 'operator', None))
    _assert_condition(op is not None, f'@sql.{name} XComArg has no operator')
    payload = op.definition.to_dict()
    _assert_condition(
        isinstance(payload, dict) and bool(payload),
        f'@sql.{name} definition.to_dict() returned empty payload',
    )
    json.dumps(payload)
    static = inspect_static(op)
    _assert_condition(
        static.to_dict() == op.inspect_static().to_dict(),
        f'@sql.{name} inspect_static mismatch',
    )
    in_uris = [asset.uri for asset in (getattr(op, 'inlets', None) or ())]
    out_uris = [asset.uri for asset in (getattr(op, 'outlets', None) or ())]
    if expected_in is not None:
        _assert_condition(
            expected_in in in_uris,
            f'@sql.{name} missing inlet {expected_in!r}: {in_uris}',
        )
    if expected_out is not None:
        _assert_condition(
            expected_out in out_uris,
            f'@sql.{name} missing outlet {expected_out!r}: {out_uris}',
        )
    if expected_out is None:
        _assert_condition(not out_uris, f'@sql.{name} unexpected outlets: {out_uris}')


def _verify_dataframe_decorator(name: str, result: object) -> None:
    from airsql.operators import DataFrameLoadOperator, DataFrameMergeOperator  # noqa: PLC0415

    expected_cls = (
        DataFrameLoadOperator if name == 'load_dataframe' else DataFrameMergeOperator
    )
    _assert_condition(
        isinstance(result, expected_cls),
        f'@sql.{name} returned {type(result).__name__}, expected {expected_cls.__name__}',
    )
    template_fields = getattr(result, 'template_fields', ())
    _assert_condition(
        'dataframe' in template_fields,
        f'@sql.{name} template_fields missing dataframe: {template_fields}',
    )


def _check_decorators_public_api() -> str:
    from airflow.sdk import DAG  # noqa: PLC0415

    from airsql import Table  # noqa: PLC0415

    dst = Table(conn_id='compat_pg', table_name='public.compat_dst', db_type='postgres')
    src = Table(conn_id='compat_pg', table_name='public.compat_src', db_type='postgres')
    with DAG(
        'compat_decorators',
        schedule=None,
        start_date=datetime(2026, 1, 1, tzinfo=UTC),
    ):
        arms = [
            *_define_query_decorators(dst, src),
            *_define_etl_decorators(dst, src),
            *_define_file_pipeline_decorators(dst, src),
            *_define_read_decorators(src),
            *_define_dataframe_decorators(dst),
        ]
    names = [arm[0] for arm in arms]
    expected_names = {
        'query',
        'append',
        'replace',
        'truncate',
        'merge',
        'delete_insert',
        'ddl',
        'load_dataframe',
        'merge_dataframe',
        'dataframe',
        'records',
        'scalar',
        'check',
        'extract_and_load',
        'extract_and_merge',
        'export',
        'load',
    }
    _assert_condition(
        set(names) == expected_names and len(names) == len(expected_names),
        f'decorator inventory mismatch: got {sorted(names)}',
    )
    for name, result, expected_in, expected_out in arms:
        if name in {'load_dataframe', 'merge_dataframe'}:
            _verify_dataframe_decorator(name, result)
        else:
            _verify_taskflow_decorator(name, result, expected_in, expected_out)
    return f'{len(arms)} @sql.* decorators validated'


def _operator_samples(dst: Table, src: Table) -> list[object]:
    from airsql.operators import (  # noqa: PLC0415
        DataFrameLoadOperator,
        DataFrameMergeOperator,
        SQLAppendOperator,
        SQLCheckOperator,
        SQLDataFrameOperator,
        SQLDeleteInsertOperator,
        SQLMergeOperator,
        SQLQueryOperator,
        SQLRecordsOperator,
        SQLReplaceOperator,
        SQLScalarOperator,
        SQLTruncateOperator,
    )

    placeholder = object()
    return [
        SQLQueryOperator(
            task_id='compat_query_op',
            sql='SELECT 1 AS id',
            output_table=dst,
            source_conn='compat_pg',
            source_table=src,
        ),
        SQLAppendOperator(
            task_id='compat_append_op',
            sql='SELECT 1 AS id',
            output_table=dst,
            source_conn='compat_pg',
            source_table=src,
        ),
        SQLReplaceOperator(
            task_id='compat_replace_op',
            sql='SELECT 1 AS id',
            output_table=dst,
            source_conn='compat_pg',
            source_table=src,
        ),
        SQLTruncateOperator(
            task_id='compat_truncate_op',
            sql='SELECT 1 AS id',
            output_table=dst,
            source_conn='compat_pg',
            source_table=src,
        ),
        SQLMergeOperator(
            task_id='compat_merge_op',
            sql='SELECT 1 AS id',
            output_table=dst,
            conflict_columns=['id'],
            update_columns=['v'],
            source_conn='compat_pg',
            source_table=src,
        ),
        SQLDeleteInsertOperator(
            task_id='compat_delete_insert_op',
            sql='SELECT 1 AS id',
            output_table=dst,
            delete_where='id > 0',
            source_conn='compat_pg',
            source_table=src,
        ),
        SQLDataFrameOperator(
            task_id='compat_dataframe_op',
            sql='SELECT 1 AS id',
            source_conn='compat_pg',
            source_table=src,
        ),
        SQLRecordsOperator(
            task_id='compat_records_op',
            sql='SELECT 1 AS id',
            source_conn='compat_pg',
            source_table=src,
        ),
        SQLScalarOperator(
            task_id='compat_scalar_op',
            sql='SELECT 1',
            source_conn='compat_pg',
            source_table=src,
        ),
        SQLCheckOperator(
            task_id='compat_check_op',
            sql='SELECT 1',
            source_conn='compat_pg',
            source_table=src,
        ),
        DataFrameLoadOperator(
            task_id='compat_load_df_op',
            dataframe=placeholder,
            output_table=dst,
        ),
        DataFrameMergeOperator(
            task_id='compat_merge_df_op',
            dataframe=placeholder,
            output_table=dst,
            conflict_columns=['id'],
            update_columns=['v'],
        ),
    ]


def _check_operators_public_api() -> str:
    from airflow.sdk import DAG  # noqa: PLC0415

    from airsql import Table  # noqa: PLC0415
    from airsql.definition import inspect_static  # noqa: PLC0415

    dst = Table(conn_id='compat_pg', table_name='public.compat_dst', db_type='postgres')
    src = Table(conn_id='compat_pg', table_name='public.compat_src', db_type='postgres')
    with DAG(
        'compat_operators',
        schedule=None,
        start_date=datetime(2026, 1, 1, tzinfo=UTC),
    ):
        ops = _operator_samples(dst, src)
    _assert_condition(
        len(ops) == _EXPECTED_OPERATOR_COUNT,
        f'expected {_EXPECTED_OPERATOR_COUNT} concrete operators, got {len(ops)}',
    )
    definition_count = 0
    for op in ops:
        template_fields = getattr(op, 'template_fields', ())
        _assert_condition(
            bool(template_fields),
            f'{type(op).__name__} has no template_fields',
        )
        definition = getattr(op, 'definition', None)
        if definition is None:
            continue
        definition_count += 1
        payload = definition.to_dict()
        _assert_condition(
            isinstance(payload, dict) and bool(payload),
            f'{type(op).__name__}.definition.to_dict() returned empty payload',
        )
        json.dumps(payload)
        _assert_condition(
            inspect_static(op).to_dict() == cast('Any', op).inspect_static().to_dict(),
            f'{type(op).__name__} inspect_static mismatch',
        )
    return (
        f'{len(ops)} concrete operators validated '
        f'({definition_count} with SQLTransformationDefinition)'
    )


def _transfer_samples() -> list[object]:
    from airsql.transfers import (  # noqa: PLC0415
        BigQueryCopyTableOperator,
        BigQueryLoadRecordsOperator,
        BigQueryToPostgresOperator,
        GCSToPostgresOperator,
        MultiTransferOperator,
        PostgresToBigQueryOperator,
        PostgresToGCSOperator,
    )

    return [
        BigQueryCopyTableOperator(
            task_id='compat_bq_copy',
            source_tables='compat-proj.compat_ds.compat_src',
            destination_table='compat-proj.compat_ds.compat_dst',
        ),
        BigQueryLoadRecordsOperator(
            task_id='compat_bq_load_records',
            destination_table='compat-proj.compat_ds.compat_dst',
            records=[{'id': 1}],
        ),
        BigQueryToPostgresOperator(
            task_id='compat_bq_to_pg',
            source_project_dataset_table='compat-proj.compat_ds.compat_src',
            postgres_conn_id='compat_pg',
            destination_table='public.compat_dst',
            gcs_bucket='compat-bucket',
        ),
        GCSToPostgresOperator(
            task_id='compat_gcs_to_pg',
            target_table_name='public.compat_dst',
            bucket_name='compat-bucket',
            object_name='path/file.parquet',
            postgres_conn_id='compat_pg',
        ),
        PostgresToBigQueryOperator(
            task_id='compat_pg_to_bq',
            postgres_conn_id='compat_pg',
            sql='SELECT 1 AS id',
            destination_project_dataset_table='compat-proj.compat_ds.compat_dst',
            gcs_bucket='compat-bucket',
        ),
        PostgresToGCSOperator(
            task_id='compat_pg_to_gcs',
            postgres_conn_id='compat_pg',
            sql='SELECT 1 AS id',
            bucket_name='compat-bucket',
            object_name='path/file.csv',
        ),
        MultiTransferOperator(
            task_id='compat_multi_transfer',
            transfers=[
                {
                    'direction': 'gcs_to_postgres',
                    'target_table_name': 'public.compat_dst',
                    'bucket_name': 'compat-bucket',
                    'object_name': 'path/file.parquet',
                    'postgres_conn_id': 'compat_pg',
                }
            ],
        ),
    ]


def _check_transfers_public_api() -> str:
    from airflow.sdk import DAG  # noqa: PLC0415

    from airsql import lookback_where  # noqa: PLC0415
    from airsql.transfers import (  # noqa: PLC0415
        BigQueryCopyTableOperator,
        BigQueryLoadRecordsOperator,
        BigQueryToPostgresOperator,
        GCSToPostgresOperator,
        MultiTransferOperator,
        PostgresToBigQueryOperator,
        PostgresToGCSOperator,
    )

    transfer_classes = (
        BigQueryCopyTableOperator,
        BigQueryLoadRecordsOperator,
        BigQueryToPostgresOperator,
        GCSToPostgresOperator,
        MultiTransferOperator,
        PostgresToBigQueryOperator,
        PostgresToGCSOperator,
    )
    with DAG(
        'compat_transfers',
        schedule=None,
        start_date=datetime(2026, 1, 1, tzinfo=UTC),
    ):
        ops = _transfer_samples()
    _assert_condition(len(ops) == len(transfer_classes), 'transfer inventory mismatch')
    for op in ops:
        _assert_condition(
            isinstance(op, transfer_classes),
            f'unexpected transfer operator type: {type(op).__name__}',
        )
        if isinstance(op, MultiTransferOperator):
            _assert_condition(
                len(getattr(op, 'transfers', ())) == 1,
                'MultiTransferOperator did not retain its transfer list',
            )
            continue
        _assert_condition(
            bool(getattr(op, 'template_fields', ())),
            f'{type(op).__name__} has no template_fields',
        )
    pg_sql = lookback_where('updated_at', lookback_days=7, dialect='postgres')
    bq_sql = lookback_where('updated_at', lookback_days=7, dialect='bigquery')
    _assert_condition(
        'updated_at' in pg_sql and 'updated_at' in bq_sql,
        'lookback_where did not include the requested column',
    )
    return f'{len(ops)} transfer operators and lookback_where validated'


def _check_sensors_public_api() -> str:
    from airflow.sdk import DAG  # noqa: PLC0415

    from airsql import Table  # noqa: PLC0415
    from airsql.sensors import (  # noqa: PLC0415
        BigQuerySqlSensor,
        BigQueryTableExistenceSensor,
        PostgresSqlSensor,
    )

    table = Table(
        conn_id='compat_gcp',
        table_name='compat-proj.compat_ds.compat_tbl',
        db_type='bigquery',
    )
    with DAG(
        'compat_sensors',
        schedule=None,
        start_date=datetime(2026, 1, 1, tzinfo=UTC),
    ):
        pg_sensor = PostgresSqlSensor(
            task_id='compat_pg_sensor', conn_id='compat_pg', sql='SELECT 1'
        )
        bq_sync = BigQuerySqlSensor(
            task_id='compat_bq_sync',
            conn_id='compat_gcp',
            sql='SELECT 1',
            maximum_bytes_billed=_COMPAT_MAX_BYTES,
            location='US',
        )
        bq_defer = BigQuerySqlSensor(
            task_id='compat_bq_defer',
            conn_id='compat_gcp',
            sql='SELECT 1',
            deferrable=True,
            maximum_bytes_billed=_COMPAT_MAX_BYTES,
        )
        exists_sync = BigQueryTableExistenceSensor(
            task_id='compat_bq_exists_sync', table=table
        )
        exists_defer = BigQueryTableExistenceSensor(
            task_id='compat_bq_exists_defer',
            table='compat-proj.compat_ds.compat_tbl',
            gcp_conn_id='compat_gcp',
            deferrable=True,
        )
    _assert_condition(
        isinstance(pg_sensor, PostgresSqlSensor),
        'PostgresSqlSensor construction failed',
    )
    _assert_condition(
        bq_sync.deferrable is False and bq_defer.deferrable is True,
        'BigQuerySqlSensor deferrable flag mismatch',
    )
    _assert_condition(
        bq_sync.maximum_bytes_billed == _COMPAT_MAX_BYTES and bq_sync.location == 'US',
        'BigQuerySqlSensor attributes missing',
    )
    for sensor in (exists_sync, exists_defer):
        _assert_condition(
            (sensor.project_id, sensor.dataset_id, sensor.table_id)
            == ('compat-proj', 'compat_ds', 'compat_tbl'),
            f'BigQueryTableExistenceSensor parsed wrong table: {sensor}',
        )
        _assert_condition(
            bool(sensor.template_fields),
            'BigQueryTableExistenceSensor no template_fields',
        )
    _assert_condition(
        exists_sync.deferrable is False and exists_defer.deferrable is True,
        'BigQueryTableExistenceSensor deferrable flag mismatch',
    )
    return (
        'PostgresSqlSensor, BigQuerySqlSensor, BigQueryTableExistenceSensor validated'
    )


def _check_upstream_kwargs_core() -> str:
    from airflow.providers.common.sql.operators.sql import SQLCheckOperator  # noqa: PLC0415
    from airflow.providers.common.sql.sensors.sql import SqlSensor  # noqa: PLC0415
    from airflow.providers.standard.triggers.temporal import TimeDeltaTrigger  # noqa: PLC0415
    from airflow.sdk import BaseOperator  # noqa: PLC0415
    from airflow.sdk.bases.decorator import (  # noqa: PLC0415
        DecoratedOperator,
        determine_kwargs,
        task_decorator_factory,
    )
    from airflow.sdk.definitions._internal.types import SET_DURING_EXECUTION  # noqa: PLC0415
    from airflow.sdk.definitions.context import context_merge  # noqa: PLC0415

    validate_callable_kwargs(
        BaseOperator,
        {
            'task_id': 'compat_base',
            'retries': 0,
            'retry_delay': timedelta(seconds=1),
            'pool': 'default',
            'inlets': [],
            'outlets': [],
        },
        label='BaseOperator.__init__',
    )
    base = BaseOperator(task_id='compat_base')
    _assert_condition(
        base.task_id == 'compat_base', 'BaseOperator instantiation failed'
    )

    validate_callable_kwargs(
        DecoratedOperator,
        {
            'python_callable': lambda: 'SELECT 1',
            'task_id': 'compat_decorated',
            'op_args': (),
            'op_kwargs': {},
        },
        label='DecoratedOperator.__init__',
    )

    def _sample(value: int, other: int = 2) -> int:
        return value + other

    bound = determine_kwargs(
        _sample,
        (),
        {'value': _SAMPLE_VALUE, 'other': _SAMPLE_OTHER, 'extra': 9},
    )
    _assert_condition(
        bound.get('value') == _SAMPLE_VALUE and bound.get('other') == _SAMPLE_OTHER,
        f'determine_kwargs returned unexpected mapping: {bound}',
    )

    validate_callable_kwargs(
        task_decorator_factory,
        {
            'python_callable': None,
            'multiple_outputs': False,
            'decorated_operator_class': BaseOperator,
        },
        label='task_decorator_factory',
    )
    decorator = task_decorator_factory(
        multiple_outputs=False,
        decorated_operator_class=BaseOperator,
        task_id='compat_factory',
    )
    _assert_condition(
        callable(decorator), 'task_decorator_factory returned non-callable'
    )

    context: dict[str, object] = {'a': 1}
    context_merge(cast('Context', context), {'b': _SAMPLE_CONTEXT})
    _assert_condition(
        context.get('b') == _SAMPLE_CONTEXT, 'context_merge did not merge kwargs'
    )
    _assert_condition(
        SET_DURING_EXECUTION is not None, 'SET_DURING_EXECUTION sentinel missing'
    )

    validate_callable_kwargs(
        SQLCheckOperator,
        {'task_id': 'compat_check', 'sql': 'SELECT 1', 'conn_id': 'compat_pg'},
        label='SQLCheckOperator.__init__',
    )
    compat_check = SQLCheckOperator(
        task_id='compat_check', sql='SELECT 1', conn_id='compat_pg'
    )
    _assert_condition(
        compat_check.task_id == 'compat_check', 'SQLCheckOperator init failed'
    )

    validate_callable_kwargs(
        SqlSensor,
        {
            'task_id': 'compat_sensor',
            'conn_id': 'compat_pg',
            'sql': 'SELECT 1',
            'parameters': None,
            'hook_params': None,
            'fail_on_empty': False,
            'poke_interval': 60,
        },
        label='SqlSensor.__init__',
    )
    sensor = SqlSensor(task_id='compat_sensor', conn_id='compat_pg', sql='SELECT 1')
    _assert_condition(sensor.task_id == 'compat_sensor', 'SqlSensor init failed')

    validate_callable_kwargs(
        TimeDeltaTrigger,
        {'delta': timedelta(seconds=5)},
        label='TimeDeltaTrigger.__init__',
    )
    trigger = TimeDeltaTrigger(timedelta(seconds=5))
    _assert_condition(
        callable(getattr(trigger, 'serialize', None)),
        'TimeDeltaTrigger did not produce a serializable trigger',
    )
    return (
        'BaseOperator, DecoratedOperator, determine_kwargs, task_decorator_factory, '
        'context_merge, SQLCheckOperator, SqlSensor, TimeDeltaTrigger validated'
    )


def _probe_postgres_hooks() -> str:
    from airflow.providers.postgres.hooks.postgres import PostgresHook  # noqa: PLC0415

    from airsql.backends.postgres import PostgresBackend  # noqa: PLC0415
    from airsql.sensors.postgres import PostgresSqlSensor  # noqa: PLC0415

    profile = PostgresHook(postgres_conn_id='compat_pg')
    positional = PostgresHook('compat_pg')
    _assert_condition(
        isinstance(profile, PostgresHook) and isinstance(positional, PostgresHook),
        'PostgresHook construction failed',
    )
    for method_name in ('get_conn', 'get_sqlalchemy_engine', 'get_records', 'run'):
        _assert_condition(
            callable(getattr(PostgresHook, method_name, None)),
            f'PostgresHook.{method_name} is missing',
        )
    validate_callable_kwargs(
        PostgresHook.get_records,
        {'sql': 'SELECT 1', 'parameters': None},
        label='PostgresHook.get_records',
    )
    validate_callable_kwargs(
        PostgresHook.run,
        {'sql': 'SELECT 1'},
        label='PostgresHook.run',
    )
    validate_callable_kwargs(
        PostgresHook.get_sqlalchemy_engine,
        {'engine_kwargs': None},
        label='PostgresHook.get_sqlalchemy_engine',
    )
    sensor = PostgresSqlSensor(
        task_id='compat_pg_sensor', conn_id='compat_pg', sql='SELECT 1'
    )
    sensor_hook = sensor._get_hook()
    backend_hook = PostgresBackend('compat_pg')._get_hook()
    _assert_condition(
        isinstance(sensor_hook, PostgresHook)
        and isinstance(backend_hook, PostgresHook),
        'PostgresSqlSensor/PostgresBackend _get_hook returned unexpected type',
    )
    return (
        'PostgresHook, PostgresSqlSensor._get_hook, PostgresBackend._get_hook validated'
    )


def _check_upstream_kwargs_postgres() -> str:
    if _module_missing('airflow.providers.postgres'):
        raise _SkipCheck(
            'apache-airflow-providers-postgres is not installed; '
            'install the postgres extra to run PostgreSQL upstream checks'
        )
    from airflow.providers.postgres.hooks.postgres import PostgresHook  # noqa: PLC0415

    validate_callable_kwargs(
        PostgresHook,
        {'options': None, 'enable_log_db_messages': False},
        label='PostgresHook.__init__',
    )
    try:
        inspect.signature(PostgresHook).bind('compat_pg')
    except TypeError as exc:
        raise AssertionError(
            f'PostgresHook.__init__ no longer accepts a positional conn id: {exc}'
        ) from exc
    with _temporary_env(
        'AIRFLOW_CONN_COMPAT_PG', 'postgres://user:pass@localhost:5432/db'
    ):
        return _probe_postgres_hooks()


def _probe_deferred_triggers() -> str:
    from airflow.providers.google.cloud.triggers.bigquery import (  # noqa: PLC0415
        BigQueryInsertJobTrigger,
        BigQueryTableExistenceTrigger,
    )
    from airflow.sdk.exceptions import TaskDeferred  # noqa: PLC0415

    from airsql.sensors.bigquery import (  # noqa: PLC0415
        BigQuerySqlSensor,
        BigQueryTableExistenceSensor,
    )

    bq_sensor = BigQuerySqlSensor(
        task_id='compat_bq_defer',
        conn_id='compat_gcp',
        sql='SELECT 1',
        deferrable=True,
        timeout=30,
        poke_interval=1,
    )
    bq_sensor._get_hook = lambda *_args, **_kwargs: _stub_hook()  # ty: ignore[invalid-assignment]
    bq_sensor._start_query_job = lambda _hook: _stub_job()  # ty: ignore[invalid-assignment]
    try:
        bq_sensor.execute({})
    except TaskDeferred as exc:
        _assert_condition(
            isinstance(exc.trigger, BigQueryInsertJobTrigger),
            f'BigQuerySqlSensor deferred wrong trigger: {type(exc.trigger).__name__}',
        )
    else:
        raise AssertionError('BigQuerySqlSensor did not defer')

    exists_sensor = BigQueryTableExistenceSensor(
        task_id='compat_bq_exists_defer',
        table='compat-proj.compat_ds.compat_tbl',
        gcp_conn_id='compat_gcp',
        deferrable=True,
        timeout=30,
    )
    exists_sensor.poke = lambda _context: False  # ty: ignore[invalid-assignment]
    try:
        exists_sensor.execute({})
    except TaskDeferred as exc:
        _assert_condition(
            isinstance(exc.trigger, BigQueryTableExistenceTrigger),
            'BigQueryTableExistenceSensor deferred wrong trigger: '
            f'{type(exc.trigger).__name__}',
        )
    else:
        raise AssertionError('BigQueryTableExistenceSensor did not defer')
    return 'deferred BigQuery triggers validated'


def _noop_execute(_self: object, _context: object) -> None:
    return None


def _stub_hook() -> object:
    return _StubNamespace(project_id='compat-proj', location='US')


def _stub_job() -> object:
    return _StubNamespace(job_id='compat-job', project='compat-proj', location='US')


class _StubNamespace:
    def __init__(self, **attributes: object) -> None:
        self.__dict__.update(attributes)


def _probe_transfer_kwargs() -> str:
    from airflow.providers.google.cloud.operators.bigquery import (  # noqa: PLC0415
        BigQueryInsertJobOperator,
    )
    from airflow.providers.google.cloud.transfers.bigquery_to_gcs import (  # noqa: PLC0415
        BigQueryToGCSOperator,
    )
    from airflow.providers.google.cloud.transfers.gcs_to_bigquery import (  # noqa: PLC0415
        GCSToBigQueryOperator,
    )

    from airsql.transfers.bigquery_postgres import BigQueryToPostgresOperator  # noqa: PLC0415
    from airsql.transfers.postgres_bigquery import PostgresToBigQueryOperator  # noqa: PLC0415

    validate_callable_kwargs(
        BigQueryInsertJobOperator,
        {
            'task_id': 'compat_extract',
            'configuration': {'query': {'query': 'SELECT 1', 'useLegacySql': False}},
            'gcp_conn_id': 'compat_gcp',
            'location': 'US',
            'deferrable': False,
        },
        label='BigQueryInsertJobOperator.__init__',
    )
    validate_callable_kwargs(
        BigQueryToGCSOperator,
        {
            'task_id': 'compat_extract',
            'source_project_dataset_table': 'compat-proj.compat_ds.compat_src',
            'destination_cloud_storage_uris': ['gs://compat-bucket/p/out.parquet'],
            'gcp_conn_id': 'compat_gcp',
            'export_format': 'PARQUET',
            'print_header': False,
            'location': 'US',
            'deferrable': False,
        },
        label='BigQueryToGCSOperator.__init__',
    )
    original_insert = BigQueryInsertJobOperator.execute
    original_gcs = BigQueryToGCSOperator.execute
    BigQueryInsertJobOperator.execute = _noop_execute  # ty: ignore[invalid-assignment]
    BigQueryToGCSOperator.execute = _noop_execute  # ty: ignore[invalid-assignment]
    try:
        query_op = BigQueryToPostgresOperator(
            task_id='compat_bq_query_extract',
            sql='SELECT 1 AS id',
            postgres_conn_id='compat_pg',
            destination_table='public.compat_dst',
            gcs_bucket='compat-bucket',
        )
        query_op._extract_to_gcs(
            {}, 'parquet', 'gs://compat-bucket/p/out.parquet', location='US'
        )
        table_op = BigQueryToPostgresOperator(
            task_id='compat_bq_table_extract',
            source_project_dataset_table='compat-proj.compat_ds.compat_src',
            postgres_conn_id='compat_pg',
            destination_table='public.compat_dst',
            gcs_bucket='compat-bucket',
        )
        table_op._extract_to_gcs(
            {}, 'parquet', 'gs://compat-bucket/p/out.parquet', location='US'
        )
    finally:
        BigQueryInsertJobOperator.execute = original_insert
        BigQueryToGCSOperator.execute = original_gcs

    loader = PostgresToBigQueryOperator(
        task_id='compat_pg_to_bq_loader',
        postgres_conn_id='compat_pg',
        sql='SELECT 1 AS id',
        destination_project_dataset_table='compat-proj.compat_ds.compat_dst',
        gcs_bucket='compat-bucket',
        export_format='csv',
        partition_by='updated_at',
        partition_type='DAY',
        cluster_fields=['status'],
        dataset_location='US',
    )
    parquet_kwargs = loader._load_kwargs('prefix/out.parquet', 'parquet', None)
    csv_kwargs = loader._load_kwargs('prefix/out.csv', 'csv', 'prefix/schema.json')
    for label, kwargs in (
        ('GCSToBigQueryOperator.__init__ (parquet)', parquet_kwargs),
        ('GCSToBigQueryOperator.__init__ (csv+schema)', csv_kwargs),
    ):
        validate_callable_kwargs(GCSToBigQueryOperator, kwargs, label=label)
        op = GCSToBigQueryOperator(**kwargs)
        _assert_condition(op is not None, f'{label} instantiation returned None')
    _assert_condition(
        parquet_kwargs.get('location') == 'US'
        and parquet_kwargs.get('time_partitioning')
        == {'type': 'DAY', 'field': 'updated_at'}
        and parquet_kwargs.get('cluster_fields') == ['status'],
        'PostgresToBigQueryOperator._load_kwargs parquet payload mismatch',
    )
    _assert_condition(
        csv_kwargs.get('schema_object') == 'prefix/schema.json'
        and csv_kwargs.get('skip_leading_rows') == 1,
        'PostgresToBigQueryOperator._load_kwargs csv+schema payload mismatch',
    )
    return (
        'BigQueryInsertJobOperator, BigQueryToGCSOperator, GCSToBigQueryOperator '
        'upstream kwargs validated'
    )


def _probe_google_hooks() -> str:
    from airflow.providers.google.cloud.hooks.bigquery import BigQueryHook  # noqa: PLC0415
    from airflow.providers.google.cloud.hooks.gcs import GCSHook  # noqa: PLC0415

    from airsql.sensors.bigquery import (  # noqa: PLC0415
        BigQuerySqlSensor,
        BigQueryTableExistenceSensor,
    )

    validate_callable_kwargs(
        BigQueryHook,
        {
            'gcp_conn_id': 'compat_gcp',
            'use_legacy_sql': False,
            'location': 'US',
            'impersonation_chain': None,
        },
        label='BigQueryHook.__init__',
    )
    hook = BigQueryHook(
        gcp_conn_id='compat_gcp',
        use_legacy_sql=False,
        location='US',
        impersonation_chain=None,
    )
    _assert_condition(isinstance(hook, BigQueryHook), 'BigQueryHook init failed')
    _assert_condition(hook.location == 'US', f'BigQueryHook location: {hook.location}')
    hook_default = BigQueryHook(gcp_conn_id='compat_gcp', use_legacy_sql=False)
    _assert_condition(
        isinstance(hook_default, BigQueryHook), 'BigQueryHook default init failed'
    )
    gcs_kwargs = {'gcp_conn_id': 'compat_gcp', 'impersonation_chain': None}
    validate_callable_kwargs(GCSHook, gcs_kwargs, label='GCSHook.__init__')
    gcs_hook = GCSHook(**gcs_kwargs)
    _assert_condition(isinstance(gcs_hook, GCSHook), 'GCSHook init failed')

    sensor = BigQuerySqlSensor(
        task_id='compat_bq_sensor',
        conn_id='compat_gcp',
        sql='SELECT 1',
        location='US',
    )
    _assert_condition(
        isinstance(sensor._get_hook(), BigQueryHook),
        'BigQuerySqlSensor._get_hook returned unexpected type',
    )
    exists_sensor = BigQueryTableExistenceSensor(
        task_id='compat_bq_exists',
        table='compat-proj.compat_ds.compat_tbl',
        gcp_conn_id='compat_gcp',
    )
    _assert_condition(
        isinstance(exists_sensor._get_hook(), BigQueryHook),
        'BigQueryTableExistenceSensor._get_hook returned unexpected type',
    )
    return (
        'BigQueryHook, GCSHook, BigQuerySqlSensor._get_hook, '
        'BigQueryTableExistenceSensor._get_hook validated'
    )


def _check_upstream_kwargs_google() -> str:
    if _module_missing('airflow.providers.google'):
        raise _SkipCheck(
            'apache-airflow-providers-google is not installed; '
            'install the bigquery extra to run Google upstream checks'
        )
    with _temporary_env('AIRFLOW_CONN_COMPAT_GCP', 'google-cloud-platform://'):
        hooks_detail = _probe_google_hooks()
        triggers_detail = _probe_deferred_triggers()
        transfers_detail = _probe_transfer_kwargs()
    return f'{hooks_detail}; {triggers_detail}; {transfers_detail}'


def _run_mutation_guard() -> None:
    result = subprocess.run(  # noqa: S603
        [sys.executable, '-c', _XCOM_MUTATION_GUARD],
        capture_output=True,
        text=True,
        timeout=120,
        check=False,
    )
    _assert_condition(
        result.returncode == 0 and 'XCOM_SERDE_MUTATION_GUARD_OK' in result.stdout,
        'airsql import mutated Airflow serde registries: '
        f'rc={result.returncode} stderr={result.stderr[-1000:]}',
    )


def _typed_dataframe(pd: Any) -> Any:  # noqa: ANN401
    return pd.DataFrame({
        'int_nullable': pd.Series([1, None, 3], dtype='Int64'),
        'pyarrow_int': pd.Series([10, None, 30], dtype='int64[pyarrow]'),
        'str_nullable': pd.Series(['alice', None, 'charlie'], dtype='string'),
        'float_nan': [1.5, float('nan'), 3.25],
        'bool_nullable': pd.Series([True, None, False], dtype='boolean'),
        'ts_utc': pd.to_datetime(
            ['2026-01-01T00:00:00Z', None, '2026-06-15T12:30:00Z'], utc=True
        ),
        'ts_sp': pd.Series(
            pd.to_datetime([
                '2026-01-01T00:00:00-03:00',
                None,
                '2026-06-15T12:30:00-03:00',
            ])
        ).dt.tz_convert('America/Sao_Paulo'),
    })


def _verify_serde_roundtrip(pd: Any) -> None:  # noqa: ANN401
    from airflow.sdk.serde import deserialize, serialize  # noqa: PLC0415

    df = _typed_dataframe(pd)
    serialized = serialize(df)
    _assert_condition(
        isinstance(serialized, dict)
        and serialized.get('__classname__') == 'pandas.DataFrame',
        f'unexpected serialized payload: {type(serialized).__name__}',
    )
    restored = deserialize(serialized)
    _assert_condition(
        isinstance(restored, pd.DataFrame), 'restored value not DataFrame'
    )
    pd.testing.assert_frame_equal(restored, df, check_dtype=True)

    empty = df.iloc[0:0]
    empty_serialized = serialize(empty)
    _assert_condition(isinstance(empty_serialized, dict), 'empty serialize failed')
    empty_restored = deserialize(empty_serialized)
    _assert_condition(
        isinstance(empty_restored, pd.DataFrame), 'empty deserialize failed'
    )
    pd.testing.assert_frame_equal(empty_restored, empty, check_dtype=True)

    legacy = dict(serialized)
    legacy['__classname__'] = 'pandas.core.frame.DataFrame'
    legacy_restored = deserialize(legacy)
    _assert_condition(
        isinstance(legacy_restored, pd.DataFrame), 'legacy qualname deserialize failed'
    )
    pd.testing.assert_frame_equal(legacy_restored, df, check_dtype=True)


def _verify_normalize_dtypes(pd: Any) -> None:  # noqa: ANN401
    from airsql.backends import normalize_dataframe_dtypes  # noqa: PLC0415

    df = pd.DataFrame({
        'i': pd.Series([1, None, 3], dtype='int64[pyarrow]'),
        'f': pd.Series([1.5, None], dtype='float64[pyarrow]'),
        'b': pd.Series([True, None], dtype='bool[pyarrow]'),
        's': pd.Series(['a', None], dtype='string[pyarrow]'),
        'ts': pd.Series(
            pd.to_datetime(['2026-01-01', None]), dtype='timestamp[ns][pyarrow]'
        ),
    })
    result = normalize_dataframe_dtypes(df)
    expected = {
        'i': 'Int64',
        'f': 'Float64',
        'b': 'boolean',
        's': 'string',
        'ts': 'datetime64[ns]',
    }
    for column, dtype in expected.items():
        _assert_condition(
            str(result[column].dtype) == dtype,
            f'normalize_dataframe_dtypes({column}) -> {result[column].dtype}, '
            f'expected {dtype}',
        )


def _check_xcom_serde_dataframe() -> str:
    missing = [name for name in ('pandas', 'pyarrow') if _module_missing(name)]
    if missing:
        raise _SkipCheck(
            f'dataframe dependencies missing ({", ".join(missing)}); '
            'install the dataframe extra to run XCom serde checks'
        )
    _run_mutation_guard()
    import pandas as pd  # noqa: PLC0415

    _verify_serde_roundtrip(pd)
    _verify_normalize_dtypes(pd)
    return 'serde mutation guard, round-trip, and normalize_dataframe_dtypes passed'


def _check_openlineage_facets() -> str:
    if _module_missing('airflow.providers.openlineage') or _module_missing(
        'openlineage'
    ):
        raise _SkipCheck(
            'apache-airflow-providers-openlineage is not installed; '
            'install the openlineage extra to verify OperatorLineage facets'
        )
    from airflow.providers.openlineage.extractors.base import OperatorLineage  # noqa: PLC0415  # ty: ignore[import-not-found]
    from airflow.sdk import Asset  # noqa: PLC0415

    from airsql._lineage import build_openlineage_facets  # noqa: PLC0415
    from airsql.operators import SQLQueryOperator  # noqa: PLC0415
    from airsql.table import Table  # noqa: PLC0415

    in_asset = Asset(uri='airsql://postgres/compat_pg/public.compat_src')
    out_asset = Asset(
        uri='airsql://bigquery/compat_gcp/compat-proj.compat_ds.compat_dst'
    )
    schemas = {
        in_asset.uri: {'id': 'INTEGER', 'name': 'TEXT'},
        out_asset.uri: {'id': 'INTEGER'},
    }
    lineage = build_openlineage_facets([in_asset], [out_asset], schemas=schemas)
    _assert_condition(
        isinstance(lineage, OperatorLineage),
        f'build_openlineage_facets returned {type(lineage).__name__}, '
        'expected OperatorLineage',
    )
    lineage_data = cast('Any', lineage)
    lineage_inputs = cast('list[Any]', getattr(lineage_data, 'inputs', []))
    lineage_outputs = cast('list[Any]', getattr(lineage_data, 'outputs', []))
    _assert_condition(
        len(lineage_inputs) == 1 and len(lineage_outputs) == 1,
        f'unexpected lineage datasets: {len(lineage_inputs)} in / '
        f'{len(lineage_outputs)} out',
    )
    in_facet = getattr(lineage_inputs[0], 'facets', {}).get('schema')
    out_facet = getattr(lineage_outputs[0], 'facets', {}).get('schema')
    _assert_condition(
        in_facet is not None and out_facet is not None,
        'SchemaDatasetFacet missing from lineage datasets',
    )
    fields = getattr(in_facet, 'fields', None)
    _assert_condition(
        fields is not None and len(fields) == _EXPECTED_SCHEMA_FIELDS,
        f'SchemaDatasetFacet fields unexpected: {fields}',
    )

    src = Table(conn_id='compat_pg', table_name='public.compat_src', db_type='postgres')
    dst = Table(conn_id='compat_pg', table_name='public.compat_dst', db_type='postgres')
    op = SQLQueryOperator(
        task_id='compat_lineage_query',
        sql='SELECT 1 AS id',
        output_table=dst,
        source_conn='compat_pg',
        source_table=src,
    )
    start = op.get_openlineage_facets_on_start()
    complete = op.get_openlineage_facets_on_complete()
    start_data = cast('Any', start)
    _assert_condition(
        isinstance(start, OperatorLineage)
        and len(getattr(start_data, 'inputs', ())) == 1
        and len(getattr(start_data, 'outputs', ())) == 1,
        'SQLQueryOperator.get_openlineage_facets_on_start unexpected result',
    )
    _assert_condition(
        isinstance(complete, OperatorLineage),
        'SQLQueryOperator.get_openlineage_facets_on_complete unexpected result',
    )
    return 'OperatorLineage + SchemaDatasetFacet emission validated'


def _verify_missing_extra_error_contract(
    *, package: str, extra: str, feature: str
) -> None:
    from airsql._extras import MissingExtraError  # noqa: PLC0415

    error = MissingExtraError(package=package, extra=extra, feature=feature)
    _assert_condition(
        isinstance(error, ImportError)
        and error.package == package
        and error.extra == extra,
        f'MissingExtraError attributes changed for {extra} extra',
    )
    for token in (
        f'airsql[{extra}]',
        f'uv add "airsql[{extra}]"',
        f'pip install "airsql[{extra}]"',
    ):
        _assert_condition(
            token in str(error), f'MissingExtraError guidance missing {token!r}'
        )


def _verify_extras_contract() -> None:
    from airsql._extras import (  # noqa: PLC0415
        CANONICAL_EXTRAS,
        CORE_DEPENDENCIES,
        EXTRA_ALIASES,
        OPTIONAL_EXTRAS,
    )

    _assert_condition(
        set(CANONICAL_EXTRAS)
        == {
            'postgres',
            'bigquery',
            'dataframe',
            'openlineage',
            'analysis',
            'trino',
            'duckdb',
            'datafusion',
            'polars',
        },
        f'CANONICAL_EXTRAS keys changed: {sorted(CANONICAL_EXTRAS)}',
    )
    _assert_condition(
        CANONICAL_EXTRAS['openlineage']
        == ('apache-airflow-providers-openlineage>=2.10.0',),
        f'openlineage floor changed: {CANONICAL_EXTRAS["openlineage"]}',
    )
    _assert_condition(
        CANONICAL_EXTRAS['analysis'] == ('sqlglot>=30.40.0',),
        f'analysis floor changed: {CANONICAL_EXTRAS["analysis"]}',
    )
    _assert_condition(
        CANONICAL_EXTRAS['trino'] == ('apache-airflow-providers-trino>=6.4.0',),
        f'trino floor changed: {CANONICAL_EXTRAS["trino"]}',
    )
    _assert_condition(
        CANONICAL_EXTRAS['duckdb'] == ('duckdb>=1.4.4',),
        f'duckdb floor changed: {CANONICAL_EXTRAS["duckdb"]}',
    )
    _assert_condition(
        CANONICAL_EXTRAS['datafusion'] == ('datafusion>=50.0.0',),
        f'datafusion floor changed: {CANONICAL_EXTRAS["datafusion"]}',
    )
    _assert_condition(
        CANONICAL_EXTRAS['polars'] == ('polars>=1.26.0',),
        f'polars floor changed: {CANONICAL_EXTRAS["polars"]}',
    )
    _assert_condition(
        EXTRA_ALIASES == {'google': 'bigquery', 'pandas': 'dataframe'},
        f'EXTRA_ALIASES changed: {EXTRA_ALIASES}',
    )
    _assert_condition(
        set(OPTIONAL_EXTRAS)
        == {
            'postgres',
            'bigquery',
            'google',
            'dataframe',
            'pandas',
            'openlineage',
            'analysis',
            'trino',
            'duckdb',
            'datafusion',
            'polars',
            'all',
        },
        f'OPTIONAL_EXTRAS keys changed: {sorted(OPTIONAL_EXTRAS)}',
    )
    _assert_condition(
        OPTIONAL_EXTRAS['all']
        == tuple(
            dict.fromkeys(dep for reqs in CANONICAL_EXTRAS.values() for dep in reqs)
        ),
        'OPTIONAL_EXTRAS["all"] is not the deduplicated union of canonical extras',
    )
    _assert_condition(
        any('common-sql' in req for req in CORE_DEPENDENCIES),
        f'CORE_DEPENDENCIES missing common-sql: {CORE_DEPENDENCIES}',
    )
    _verify_missing_extra_error_contract(
        package='pandas', extra='dataframe', feature='compatibility check'
    )
    _verify_missing_extra_error_contract(
        package='sqlglot', extra='analysis', feature='SQL analysis'
    )
    _verify_missing_extra_error_contract(
        package='apache-airflow-providers-trino',
        extra='trino',
        feature='Trino backend',
    )
    _verify_missing_extra_error_contract(
        package='duckdb', extra='duckdb', feature='DuckDB backend'
    )
    _verify_missing_extra_error_contract(
        package='datafusion',
        extra='datafusion',
        feature='File @sql.check DataFusion execution',
    )
    _verify_missing_extra_error_contract(
        package='polars',
        extra='polars',
        feature='Polars DataFrame execution',
    )


def _verify_missing_extra_guidance(profile: str) -> None:
    from airsql._extras import MissingExtraError, require_module  # noqa: PLC0415

    module_name = 'pandas' if profile == 'core' else '_airsql_compat_missing_package_'
    try:
        require_module(
            module_name,
            extra='dataframe',
            package='pandas',
            feature='compatibility check',
        )
    except MissingExtraError as exc:
        _assert_condition(
            exc.extra == 'dataframe' and 'airsql[dataframe]' in str(exc),
            f'MissingExtraError guidance mismatch: {exc}',
        )
    else:
        raise AssertionError(
            f'require_module({module_name!r}) did not raise MissingExtraError'
        )


def _verify_boundary_modules(profile: str) -> None:
    present, absent = _BOUNDARY_EXPECTATIONS[profile]
    for key in present:
        module_name = _EXTRAS_MODULES[key]
        _assert_condition(
            not _module_missing(module_name),
            f'{profile}: expected {module_name!r} to be installed',
        )
    for key in absent:
        module_name = _EXTRAS_MODULES[key]
        _assert_condition(
            _module_missing(module_name),
            f'{profile}: {module_name!r} leaked into this clean profile',
        )


def _expect_missing_extra(call: Callable[[], object], extra: str, label: str) -> None:
    from airsql._extras import MissingExtraError  # noqa: PLC0415

    try:
        call()
    except MissingExtraError as exc:
        _assert_condition(
            exc.extra == extra,
            f'{label} raised MissingExtraError with extra={exc.extra!r}, '
            f'expected {extra!r}',
        )
    else:
        raise AssertionError(f'{label} did not raise MissingExtraError')


def _verify_planner_missing_extra(profile: str) -> None:
    """Prove the planner degrades cleanly when the analysis extra is absent."""
    from airsql import Table  # noqa: PLC0415
    from airsql.planner.cross_engine import (  # noqa: PLC0415
        CrossEnginePlanRequest,
        plan_cross_engine_sql,
    )
    from airsql.planner.dialect import guard_dialect_translation  # noqa: PLC0415
    from airsql.planner.pushdown import optimize_query_pushdown  # noqa: PLC0415

    orders = Table(conn_id='pg', table_name='public.orders', db_type='postgres')
    native = guard_dialect_translation(
        'SELECT 1/2', authored_dialect='postgres', execution_dialect='postgres'
    )
    _assert_condition(
        native.preserved_verbatim is True,
        f'{profile}: same-dialect guard needs sqlglot: {native.status!r}',
    )
    _expect_missing_extra(
        lambda: guard_dialect_translation(
            'SELECT 1/2', authored_dialect='postgres', execution_dialect='bigquery'
        ),
        'analysis',
        f'{profile}: guard_dialect_translation (cross-dialect)',
    )
    _expect_missing_extra(
        lambda: optimize_query_pushdown(
            'SELECT id FROM public.orders', dialect='postgres'
        ),
        'analysis',
        f'{profile}: optimize_query_pushdown',
    )
    _expect_missing_extra(
        lambda: plan_cross_engine_sql(
            CrossEnginePlanRequest(
                sql='SELECT orders.id FROM orders',
                sources={'orders': orders},
                execution_engine='bigquery',
            )
        ),
        'analysis',
        f'{profile}: plan_cross_engine_sql',
    )


def _verify_absent_extra_entrypoints(profile: str) -> None:
    """Exercise real AirSQL runtime entry points for every absent extra."""
    _, absent = _BOUNDARY_EXPECTATIONS[profile]
    if 'postgres' in absent:
        from airsql.sensors.postgres import PostgresSqlSensor  # noqa: PLC0415

        postgres_sensor = PostgresSqlSensor(
            task_id='compat_missing_pg', conn_id='pg', sql='SELECT 1'
        )
        _expect_missing_extra(
            postgres_sensor._get_hook,
            'postgres',
            f'{profile}: PostgresSqlSensor._get_hook',
        )
    if 'google' in absent:
        from airsql.sensors.bigquery import BigQuerySqlSensor  # noqa: PLC0415

        bigquery_sensor = BigQuerySqlSensor(
            task_id='compat_missing_bq', conn_id='bq', sql='SELECT 1'
        )
        _expect_missing_extra(
            bigquery_sensor._get_hook,
            'bigquery',
            f'{profile}: BigQuerySqlSensor._get_hook',
        )
    if 'pandas' in absent:
        from airsql.backends import normalize_dataframe_dtypes  # noqa: PLC0415

        _expect_missing_extra(
            lambda: normalize_dataframe_dtypes(None),  # ty: ignore[invalid-argument-type]
            'dataframe',
            f'{profile}: normalize_dataframe_dtypes',
        )
    if 'openlineage' in absent:
        from airsql._lineage import build_openlineage_facets  # noqa: PLC0415

        _assert_condition(
            build_openlineage_facets([], []) is None,
            f'{profile}: build_openlineage_facets unexpectedly returned facets',
        )
    if 'sqlglot' in absent:
        from airsql.analysis import analyze_sql  # noqa: PLC0415

        _expect_missing_extra(
            lambda: analyze_sql('SELECT 1', dialect='postgres'),
            'analysis',
            f'{profile}: analyze_sql',
        )
        _verify_planner_missing_extra(profile)
    if 'trino' in absent:
        from airsql.backends.trino import TrinoBackend  # noqa: PLC0415

        _expect_missing_extra(
            lambda: TrinoBackend('trino').read_records('SELECT 1'),
            'trino',
            f'{profile}: TrinoBackend.read_records',
        )
    if 'duckdb' in absent:
        from airsql.backends.duckdb import (  # noqa: PLC0415
            DuckDBBackend,
            DuckDBExecutionPolicy,
        )

        with tempfile.TemporaryDirectory() as tmp:
            policy = DuckDBExecutionPolicy(
                allowed_directories=(Path(tmp),),
                available_os_memory_mb=1024,
            )
            _expect_missing_extra(
                lambda: DuckDBBackend('duckdb', policy=policy).read_records('SELECT 1'),
                'duckdb',
                f'{profile}: DuckDBBackend.read_records',
            )
    if 'datafusion' in absent:
        from airflow.sdk import ObjectStoragePath  # noqa: PLC0415

        from airsql.operators import SQLCheckOperator  # noqa: PLC0415

        with tempfile.TemporaryDirectory() as tmp:
            op = SQLCheckOperator(
                task_id='compat_missing_datafusion',
                sql='SELECT COUNT(*) > 0 FROM orders',
                file_sources={
                    'orders': ObjectStoragePath(f'file://{tmp}/orders.parquet')
                },
                allowed_directories=(Path(tmp),),
            )
            _expect_missing_extra(
                lambda: op.execute({}),
                'datafusion',
                f'{profile}: SQLCheckOperator file check',
            )
    if 'polars' in absent:
        _verify_polars_absent_entrypoint(profile)


def _verify_polars_absent_entrypoint(profile: str) -> None:
    from airsql._dataframe import read_backend_dataframe  # noqa: PLC0415
    from airsql.operators import SQLDataFrameOperator  # noqa: PLC0415

    op = SQLDataFrameOperator(
        task_id='compat_missing_polars',
        sql='SELECT 1',
        source_conn='pg',
        df_type='polars',
    )
    _assert_condition(
        op.df_type == 'polars' and 'polars' not in sys.modules,
        f'{profile}: SQLDataFrameOperator(df_type="polars") imported polars',
    )

    class _StubPolarsBackend:
        dialect = 'postgres'

        def read_dataframe(
            self,
            sql: str,
            *,
            params: Mapping[str, Any] | None = None,
            df_type: str = 'pandas',
        ) -> object:
            del sql, params, df_type
            raise AssertionError('stub backend should not execute without polars')

    _expect_missing_extra(
        lambda: read_backend_dataframe(
            _StubPolarsBackend(), 'SELECT 1', df_type='polars'
        ),
        'polars',
        f'{profile}: read_backend_dataframe (polars)',
    )


def _assert_no_sqlglot_types(value: object) -> None:
    stack: list[object] = [value]
    while stack:
        current = stack.pop()
        module_name = type(current).__module__
        _assert_condition(
            not module_name.startswith('sqlglot'),
            f'sqlglot type leaked into to_dict() payload: {type(current)!r}',
        )
        if isinstance(current, Mapping):
            stack.extend(current.keys())
            stack.extend(current.values())
        elif isinstance(current, list | tuple | set):
            stack.extend(current)


def _verify_sqlglot_lazy_import() -> None:
    script = (
        'import sys, airsql; '
        "assert 'sqlglot' not in sys.modules; "
        'import airsql.analysis; '
        "assert 'sqlglot' not in sys.modules; "
        'import airsql.planner, airsql.planner.dialect, airsql.planner.pushdown, '
        'airsql.planner.cross_engine; '
        "assert 'sqlglot' not in sys.modules; "
        'from airsql.planner.dialect import guard_dialect_translation; '
        "native = guard_dialect_translation('SELECT 1/2', "
        "authored_dialect='postgres', execution_dialect='postgres'); "
        'assert native.preserved_verbatim is True; '
        "assert 'sqlglot' not in sys.modules; "
        'import airsql.cli; '
        "assert airsql.main(['--version']) == 0; "
        "assert 'sqlglot' not in sys.modules; "
        "sys.stdout.write('SQLGLOT_LAZY_OK')"
    )
    result = subprocess.run(  # noqa: S603
        [sys.executable, '-c', script],
        capture_output=True,
        text=True,
        timeout=60,
        check=False,
    )
    _assert_condition(
        result.returncode == 0 and 'SQLGLOT_LAZY_OK' in result.stdout,
        'importing airsql or airsql.analysis eagerly loaded sqlglot: '
        f'rc={result.returncode} stderr={result.stderr[-1000:]}',
    )


def _verify_optional_engines_lazy_import() -> None:
    script = (
        'import sys\n'
        'import airsql.backends.trino, airsql.backends.duckdb\n'
        'import airsql.planner.trino_catalog, airsql.planner.local_duckdb\n'
        'import airsql._file_checks, airsql.checks, airsql.operators, airsql.decorators\n'
        'import airsql._dataframe\n'
        # Airflow 3's providers_discovery loads get_provider_info while the hook and client modules stay lazy.
        "for mod in ('trino', 'airflow.providers.trino.hooks', 'airflow.providers.trino.hooks.trino', 'duckdb', 'datafusion', 'polars', 'airflow.providers.common.sql.datafusion', 'airflow.providers.common.sql.datafusion.engine'):\n"
        "    assert mod not in sys.modules, f'eagerly imported {mod}'\n"
        "sys.stdout.write('OPTIONAL_ENGINES_LAZY_OK')\n"
    )
    result = subprocess.run(  # noqa: S603
        [sys.executable, '-c', script],
        capture_output=True,
        text=True,
        timeout=60,
        check=False,
    )
    _assert_condition(
        result.returncode == 0 and 'OPTIONAL_ENGINES_LAZY_OK' in result.stdout,
        'importing Trino/DuckDB modules eagerly loaded optional deps: '
        f'rc={result.returncode} stderr={result.stderr[-1000:]}',
    )


def _verify_trino_smoke() -> None:
    from airflow.providers.trino.hooks.trino import TrinoHook  # noqa: PLC0415  # ty: ignore[import-not-found]

    from airsql import Table, modes  # noqa: PLC0415
    from airsql.backends.trino import TrinoBackend  # noqa: PLC0415

    _assert_condition(
        TrinoHook.conn_type == 'trino',
        f'TrinoHook.conn_type mismatch: {TrinoHook.conn_type!r}',
    )
    _assert_condition(
        TrinoHook.conn_name_attr == 'trino_conn_id',
        f'TrinoHook.conn_name_attr mismatch: {TrinoHook.conn_name_attr!r}',
    )
    kw_hook = TrinoHook(trino_conn_id='compat_trino')
    pos_hook = TrinoHook('compat_trino')
    backend = TrinoBackend('compat_trino')
    backend_hook = backend._get_hook()
    _assert_condition(
        isinstance(kw_hook, TrinoHook)
        and isinstance(pos_hook, TrinoHook)
        and isinstance(backend_hook, TrinoHook),
        'TrinoHook construction failed',
    )
    _assert_condition(
        kw_hook.get_conn_id() == 'compat_trino'
        and pos_hook.get_conn_id() == 'compat_trino'
        and backend_hook.get_conn_id() == 'compat_trino',
        'TrinoHook.get_conn_id() mismatch',
    )
    _assert_condition(
        callable(getattr(TrinoHook, 'get_conn', None)),
        'TrinoHook.get_conn is missing',
    )
    validate_callable_kwargs(
        TrinoHook.get_records,
        {'sql': 'SELECT 1', 'parameters': None},
        label='TrinoHook.get_records',
    )
    target = Table(conn_id='compat_trino', table_name='cat.sch.tbl', db_type='trino')
    for unsupported in (
        modes.Replace(reader_safe=True),
        modes.Merge(conflict_columns=('id',)),
    ):
        try:
            backend.execute_sql_to_table('SELECT 1', target, unsupported)
        except ValueError:
            pass
        else:
            raise AssertionError(
                f'TrinoBackend did not reject unsupported mode {unsupported!r}'
            )


def _verify_duckdb_smoke() -> None:
    from airsql.backends.duckdb import (  # noqa: PLC0415
        DuckDBBackend,
        DuckDBExecutionPolicy,
        LocalFileSource,
    )

    with tempfile.TemporaryDirectory() as tmp:
        tmp_path = Path(tmp)
        approved_dir = tmp_path / 'approved'
        approved_dir.mkdir()
        csv_file = approved_dir / 'orders.csv'
        csv_file.write_text('id,amount\n1,10\n2,20\n', encoding='utf-8')
        outside_file = tmp_path / 'outside.csv'
        outside_file.write_text('id,amount\n99,999\n', encoding='utf-8')
        spill_dir = tmp_path / 'spill'
        policy = DuckDBExecutionPolicy(
            allowed_directories=(approved_dir,),
            memory_limit_mb=128,
            max_spill_mb=128,
            threads=1,
            spill_parent_dir=spill_dir,
            available_os_memory_mb=1024,
            max_rows=10,
        )
        backend = DuckDBBackend(
            'compat_duckdb',
            policy=policy,
            file_sources=(
                LocalFileSource(
                    name='orders',
                    paths=(str(csv_file),),
                    file_format='csv',
                ),
            ),
        )
        rows = backend.read_records(
            'SELECT SUM(amount) AS total FROM orders', as_dict=True
        )
        _assert_condition(
            rows == [{'total': 30}],
            f'DuckDB smoke query returned unexpected rows: {rows!r}',
        )
        stats = backend.last_spill_stats or {}
        _assert_condition(
            stats.get('residual_spill_files') == 0
            and stats.get('residual_spill_bytes') == 0,
            f'DuckDB smoke left residual spill files: {stats!r}',
        )
        outside_backend = DuckDBBackend(
            'compat_duckdb',
            policy=policy,
            file_sources=(
                LocalFileSource(
                    name='orders',
                    paths=(str(outside_file),),
                    file_format='csv',
                ),
            ),
        )
        try:
            outside_backend.read_records('SELECT * FROM orders')
        except PermissionError:
            pass
        else:
            raise AssertionError(
                'DuckDB smoke did not reject outside-root file with PermissionError'
            )


def _verify_datafusion_smoke() -> None:
    import pyarrow as pa  # noqa: PLC0415
    import pyarrow.parquet as pq  # noqa: PLC0415
    from airflow.exceptions import AirflowException  # noqa: PLC0415
    from airflow.sdk import ObjectStoragePath  # noqa: PLC0415

    from airsql.operators import SQLCheckOperator  # noqa: PLC0415

    with tempfile.TemporaryDirectory() as tmp:
        tmp_path = Path(tmp)
        approved_dir = tmp_path / 'approved'
        approved_dir.mkdir()
        parquet_path = approved_dir / 'orders.parquet'
        outside_path = tmp_path / 'outside.parquet'
        amounts = [10] * 125 + [-5] + [10] * 24
        table = pa.table({'id': list(range(150)), 'amount': amounts})
        pq.write_table(table, parquet_path)
        pq.write_table(table, outside_path)

        pass_op = SQLCheckOperator(
            task_id='compat_df_pass',
            sql='SELECT COUNT(*) = 150 FROM orders',
            file_sources={'orders': ObjectStoragePath(f'file://{parquet_path}')},
            allowed_directories=(approved_dir,),
        )
        pass_op.execute({})
        stats = pass_op.last_file_check_stats
        _assert_condition(
            stats is not None
            and stats.residual_spill_files == 0
            and stats.residual_spill_bytes == 0,
            f'DataFusion smoke left residual spill files: {stats!r}',
        )

        fail_op = SQLCheckOperator(
            task_id='compat_df_fail',
            sql='SELECT COUNT(*) = 0 FROM orders WHERE amount < 0',
            file_sources={'orders': ObjectStoragePath(f'file://{parquet_path}')},
            allowed_directories=(approved_dir,),
        )
        try:
            fail_op.execute({})
        except AirflowException:
            pass
        else:
            raise AssertionError(
                'DataFusion smoke did not fail on violation past row 100'
            )

        ddl_op = SQLCheckOperator(
            task_id='compat_df_ddl',
            sql=(
                f"CREATE EXTERNAL TABLE bad STORED AS PARQUET LOCATION '{parquet_path}'"
            ),
            file_sources={'orders': ObjectStoragePath(f'file://{parquet_path}')},
            allowed_directories=(approved_dir,),
        )
        ddl_rejected = False
        try:
            ddl_op.execute({})
        except Exception as exc:  # noqa: BLE001
            ddl_rejected = bool(str(exc))
        _assert_condition(ddl_rejected, 'DataFusion smoke did not reject DDL query')

        outside_op = SQLCheckOperator(
            task_id='compat_df_outside',
            sql='SELECT COUNT(*) > 0 FROM orders',
            file_sources={'orders': ObjectStoragePath(f'file://{outside_path}')},
            allowed_directories=(approved_dir,),
        )
        try:
            outside_op.execute({})
        except PermissionError:
            pass
        else:
            raise AssertionError(
                'DataFusion smoke did not reject outside-root file with PermissionError'
            )


def _verify_sql_analysis_smoke() -> None:
    from airsql.analysis import (  # noqa: PLC0415
        analyze_sql,
        extract_column_lineage,
        rewrite_sql_tables,
    )

    query = (
        'WITH orders AS ('
        'SELECT * FROM public.orders'
        ') '
        'SELECT o.id, o.amount FROM orders AS o'
    )
    schema: SchemaCatalogInput = {'public.orders': ('id', 'amount')}
    analysis = analyze_sql(query, dialect='postgres', schema=schema)
    _assert_condition(
        len(analysis.sources) == 1
        and analysis.sources[0].identifier.schema == 'public'
        and analysis.sources[0].identifier.name == 'orders',
        f'unexpected bound sources: {analysis.sources!r}',
    )
    _assert_condition(
        any(
            cte.name == 'orders' and cte.shadows_physical_source
            for cte in analysis.ctes
        ),
        f'CTE shadowing not detected: {analysis.ctes!r}',
    )
    _assert_condition(
        not analysis.has_unresolved_stars,
        f'unexpected unresolved star: {analysis.diagnostics!r}',
    )
    payload = analysis.to_dict()
    json.dumps(payload)
    _assert_no_sqlglot_types(payload)

    rewritten = rewrite_sql_tables(
        query, {'public.orders': 'analytics.orders'}, dialect='postgres'
    )
    _assert_condition(
        'orders' in rewritten.preserved_ctes
        and len(rewritten.rewrites) == 1
        and 'analytics.orders' in rewritten.rewritten_sql.lower(),
        f'unexpected rewrite result: {rewritten!r}',
    )

    edges = extract_column_lineage(query, dialect='postgres', schema=schema)
    observed = {
        (edge.output_column, edge.source.schema, edge.source.name, edge.source_column)
        for edge in edges
    }
    expected = {
        ('id', 'public', 'orders', 'id'),
        ('amount', 'public', 'orders', 'amount'),
    }
    _assert_condition(
        observed == expected,
        f'unexpected column lineage edges: {sorted(observed)!r}',
    )


def _verify_planner_smoke() -> None:
    from airflow.sdk import DAG  # noqa: PLC0415

    from airsql import Table, sql  # noqa: PLC0415
    from airsql.planner.cross_engine import CrossEnginePlanError  # noqa: PLC0415
    from airsql.planner.dialect import (  # noqa: PLC0415
        DialectCategory,
        TranslationStatus,
        guard_dialect_translation,
    )
    from airsql.planner.pushdown import (  # noqa: PLC0415
        PushdownRejectionCode,
        TableStatistics,
        optimize_query_pushdown,
    )

    native = guard_dialect_translation(
        'SELECT 1/2', authored_dialect='postgres', execution_dialect='postgres'
    )
    _assert_condition(
        native.status is TranslationStatus.PRESERVED_NATIVE
        and native.preserved_verbatim is True,
        f'planner: same-dialect guard rewrote SQL: {native.status!r}',
    )
    refused = guard_dialect_translation(
        'SELECT 1/2', authored_dialect='postgres', execution_dialect='bigquery'
    )
    categories = {divergence.category for divergence in refused.divergences}
    _assert_condition(
        refused.status is TranslationStatus.REFUSED
        and DialectCategory.INTEGER_DIVISION in categories,
        f'planner: cross-dialect integer division not refused: {refused.status!r}',
    )

    join_sql = (
        'SELECT o.id, u.email FROM public.orders o LEFT JOIN public.users u '
        "ON o.user_id = u.id WHERE o.status = 'paid' AND u.email = 'a'"
    )
    schema: SchemaCatalogInput = {
        'public.orders': ('id', 'user_id', 'status', 'amount', 'note'),
        'public.users': ('id', 'email', 'name'),
    }
    pushdown = optimize_query_pushdown(
        join_sql,
        dialect='postgres',
        schema=schema,
        source_stats={
            'public.orders': TableStatistics(total_bytes=1024),
            'public.users': TableStatistics(total_bytes=512),
        },
    )
    decisions = pushdown.predicate_decisions
    _assert_condition(
        any(decision.pushed and decision.target_alias == 'o' for decision in decisions),
        f'planner: preserved-side predicate was not pushed: {decisions!r}',
    )
    _assert_condition(
        any(
            not decision.pushed
            and decision.rejection_code
            is PushdownRejectionCode.NULLABLE_OUTER_JOIN_SIDE
            for decision in decisions
        ),
        f'planner: nullable-side predicate was not retained: {decisions!r}',
    )
    _assert_condition(
        pushdown.metrics.total_pruned_columns > 0
        and (pushdown.metrics.estimated_bytes_avoided or 0) > 0,
        f'planner: pushdown metrics not positive: {pushdown.metrics.to_dict()!r}',
    )
    pushdown_payload = pushdown.to_dict()
    json.dumps(pushdown_payload)
    _assert_no_sqlglot_types(pushdown_payload)

    pg_source = Table(
        conn_id='compat_pg', table_name='public.orders', db_type='postgres'
    )
    bq_source = Table(
        conn_id='compat_bq',
        table_name='ds.users',
        project='compat',
        location='us-central1',
        db_type='bigquery',
    )
    bq_destination = Table(
        conn_id='compat_bq',
        table_name='ds.compat_out',
        project='compat',
        location='us-central1',
        db_type='bigquery',
    )
    cross_sql = (
        'SELECT pg_orders.id, bq_users.email FROM pg_orders '
        'JOIN bq_users ON pg_orders.id = bq_users.id'
    )
    with DAG(
        'compat_planner_smoke',
        schedule=None,
        start_date=datetime(2026, 1, 1, tzinfo=UTC),
    ):

        @sql.query(
            output_table=bq_destination,
            sources={'pg_orders': pg_source, 'bq_users': bq_source},
            execution_engine='bigquery',
        )
        def compat_cross_engine() -> str:
            return cross_sql

        task = compat_cross_engine()

    operator = cast('Any', getattr(task, 'operator', None))
    _assert_condition(
        operator is not None, 'planner: @sql.query task exposed no operator'
    )
    plan = operator.explain(sql=cross_sql)
    _assert_condition(
        plan.is_allowed is False,
        f'planner: default policy did not fail closed: {plan.explain()}',
    )
    _assert_condition(
        plan.remote_facts_used is False and plan.remote_cost_estimated is False,
        f'planner: offline plan used remote facts: {plan.explain()}',
    )
    _assert_condition(
        bool(plan.fingerprint.digest),
        'planner: cross-engine plan fingerprint digest is empty',
    )
    plan_payload = plan.to_dict()
    json.dumps(plan_payload)
    _assert_no_sqlglot_types(plan_payload)
    try:
        operator.explain()
    except CrossEnginePlanError:
        pass
    else:
        raise AssertionError(
            'planner: explain() without sql= executed the callable despite '
            'allow_callable=False'
        )
    cli_buf = __import__('io').StringIO()
    _assert_condition(
        __import__('airsql.cli', fromlist=['main']).main(
            [
                'explain',
                '--sql',
                'SELECT id FROM public.orders',
                '--dialect',
                'postgres',
                '--format',
                'json',
            ],
            stdout=cli_buf,
        )
        == 0
        and json.loads(cli_buf.getvalue())['runtime_facts']['table_existence']
        == 'unknown',
        f'planner: CLI explain smoke failed: {cli_buf.getvalue()!r}',
    )


def _verify_default_sqlglot_boundary() -> None:
    if _module_missing('pytest'):
        _assert_condition(
            _module_missing('sqlglot'),
            'default: sqlglot leaked into clean wheel venv',
        )
        from airsql.analysis import analyze_sql  # noqa: PLC0415

        _expect_missing_extra(
            lambda: analyze_sql('SELECT 1', dialect='postgres'),
            'analysis',
            'default: analyze_sql',
        )
        _verify_planner_missing_extra('default')
        from airsql.cli.exit_codes import ExitCode  # noqa: PLC0415

        cli_buf = __import__('io').StringIO()
        cli_rc = __import__('airsql.cli', fromlist=['main']).main(
            [
                'validate',
                '--sql',
                'SELECT 1',
                '--dialect',
                'postgres',
                '--format',
                'json',
            ],
            stdout=cli_buf,
        )
        cli_out = cli_buf.getvalue()
        _assert_condition(
            cli_rc == ExitCode.MISSING_EXTRA and 'airsql[analysis]' in cli_out,
            f'default: CLI validate missing extra failed: rc={cli_rc} out={cli_out!r}',
        )
    else:
        _verify_sql_analysis_smoke()
        _verify_planner_smoke()


def _verify_polars_smoke() -> None:
    from decimal import Decimal  # noqa: PLC0415

    from airsql import sql  # noqa: PLC0415
    from airsql._dataframe import (  # noqa: PLC0415
        guard_polars_xcom_handoff,
        polars_from_rows,
        read_backend_dataframe,
    )
    from airsql.operators import SQLDataFrameOperator  # noqa: PLC0415

    lazy_script = (
        'import sys, airsql, airsql._dataframe, airsql.operators, airsql.decorators\n'
        "assert 'polars' not in sys.modules, 'polars imported eagerly'\n"
        "sys.stdout.write('POLARS_LAZY_OK')\n"
    )
    lazy = subprocess.run(  # noqa: S603
        [sys.executable, '-c', lazy_script],
        capture_output=True,
        text=True,
        timeout=60,
        check=False,
    )
    _assert_condition(
        lazy.returncode == 0 and 'POLARS_LAZY_OK' in lazy.stdout,
        f'importing AirSQL modules eagerly loaded polars: {lazy.stderr[-1000:]}',
    )

    @sql.dataframe(source_conn='compat_pg', df_type='polars')
    def _compat_polars_df() -> str:
        return 'SELECT 1'

    _assert_condition(callable(_compat_polars_df), 'polars decorator invalid')
    op = SQLDataFrameOperator(
        task_id='compat_polars_op',
        sql='SELECT 1',
        source_conn='compat_pg',
        df_type='polars',
    )
    _assert_condition(op.df_type == 'polars', 'SQLDataFrameOperator.df_type mismatch')
    try:
        SQLDataFrameOperator(
            task_id='compat_polars_bad',
            sql='SELECT 1',
            source_conn='compat_pg',
            df_type='invalid',  # ty: ignore[invalid-argument-type]
        )
    except ValueError:
        pass
    else:
        raise AssertionError('SQLDataFrameOperator did not reject df_type="invalid"')

    _verify_polars_rows_and_guards(
        Decimal, polars_from_rows, read_backend_dataframe, guard_polars_xcom_handoff
    )


def _verify_polars_rows_and_guards(
    decimal_cls: type,
    polars_from_rows: Callable[..., Any],
    read_backend_dataframe: Callable[..., Any],
    guard_polars_xcom_handoff: Callable[..., None],
) -> None:
    import polars as pl  # noqa: PLC0415  # ty: ignore[import-not-found]

    naive_dt = datetime(2026, 1, 2, 3, 4, 5)  # noqa: DTZ001
    utc_dt = datetime(2026, 1, 2, 3, 4, 5, tzinfo=UTC)
    rows = [
        (1, decimal_cls('12.34'), naive_dt, utc_dt),
        (None, None, None, None),
    ]
    frame = polars_from_rows(
        rows,
        ['id', 'amount', 'naive_ts', 'utc_ts'],
        feature='compatibility check',
    )
    _assert_condition(
        isinstance(frame, pl.DataFrame) and frame.height == len(rows),
        f'polars_from_rows returned unexpected frame: {frame!r}',
    )
    _assert_condition(
        frame['id'].to_list() == [1, None]
        and frame['amount'].to_list() == [decimal_cls('12.34'), None]
        and frame['naive_ts'].to_list() == [naive_dt, None]
        and frame['utc_ts'].to_list() == [utc_dt, None],
        f'polars_from_rows lost null/decimal/datetime fidelity: {frame.to_dict(as_series=False)!r}',
    )

    class _LegacyBackend:
        dialect = 'custom'

        def read_dataframe(
            self, sql: str, *, params: Mapping[str, Any] | None = None
        ) -> object:
            del sql, params
            return None

    try:
        read_backend_dataframe(_LegacyBackend(), 'SELECT 1', df_type='polars')
    except TypeError as exc:
        _assert_condition(
            'postgres, bigquery, trino, duckdb' in str(exc),
            f'unsupported backend TypeError missing supported list: {exc}',
        )
    else:
        raise AssertionError('read_backend_dataframe accepted backend without df_type')

    guard_polars_xcom_handoff(frame, do_xcom_push=False, context={'ti': object()})
    try:
        guard_polars_xcom_handoff(frame, do_xcom_push=True, context={'ti': object()})
    except TypeError as exc:
        for token in ('polars', 'Parquet', 'do_xcom_push=False', "df_type='pandas'"):
            _assert_condition(
                token in str(exc),
                f'guard_polars_xcom_handoff TypeError missing {token!r}: {exc}',
            )
    else:
        raise AssertionError(
            'guard_polars_xcom_handoff did not reject unsupported XCom push'
        )


def _check_optional_extras_boundaries(profile: str) -> str:
    _verify_extras_contract()
    _verify_missing_extra_guidance(profile)
    _verify_boundary_modules(profile)
    _verify_absent_extra_entrypoints(profile)
    _verify_sqlglot_lazy_import()
    _verify_optional_engines_lazy_import()
    present, absent = _BOUNDARY_EXPECTATIONS[profile]
    if 'sqlglot' in present:
        _verify_sql_analysis_smoke()
        _verify_planner_smoke()
    elif profile == 'default':
        _verify_default_sqlglot_boundary()
    if 'trino' in present and profile in {'trino', 'minimum', 'current', 'all'}:
        _verify_trino_smoke()
    if 'duckdb' in present and profile in {'duckdb', 'minimum', 'current', 'all'}:
        _verify_duckdb_smoke()
    if 'datafusion' in present and profile in {
        'datafusion',
        'minimum',
        'current',
        'all',
    }:
        _verify_datafusion_smoke()
    if 'polars' in present and profile in {'polars', 'minimum', 'current', 'all'}:
        _verify_polars_smoke()
    return (
        f'{profile}: {len(present)} module(s) present, '
        f'{len(absent)} module(s) absent; extras contract valid'
    )


def _run_check(name: str, category: str, function: Callable[[], str]) -> CheckResult:
    started = time.perf_counter()
    try:
        detail = function()
    except _SkipCheck as exc:
        return CheckResult(
            name=name,
            category=category,
            status='skipped',
            detail=f'Skipped: {exc.reason}',
            skip_reason=exc.reason,
            duration_ms=round((time.perf_counter() - started) * 1000, 2),
        )
    except Exception as exc:  # noqa: BLE001
        return CheckResult(
            name=name,
            category=category,
            status='failed',
            detail=f'{type(exc).__name__}: {exc}',
            duration_ms=round((time.perf_counter() - started) * 1000, 2),
        )
    return CheckResult(
        name=name,
        category=category,
        status='passed',
        detail=detail,
        duration_ms=round((time.perf_counter() - started) * 1000, 2),
    )


def _validate_result_item(
    result: CheckResult,
    by_name: dict[str, CheckResult],
    errors: list[str],
) -> None:
    if result.name in by_name:
        errors.append(f'duplicate check result: {result.name}')
    by_name[result.name] = result
    if result.status == 'skipped' and not (result.skip_reason or '').strip():
        errors.append(f'{result.name}: skipped without an explicit skip_reason')
    if result.name not in CHECK_NAMES:
        errors.append(f'unexpected check result: {result.name}')
        return
    if result.status == 'failed':
        errors.append(f'{result.name}: failed: {result.detail}')
    elif result.status not in {'passed', 'skipped'}:
        errors.append(f'{result.name}: unknown status {result.status!r}')


def _required_passed_errors(
    profile: str,
    required_passed: Sequence[str],
    by_name: Mapping[str, CheckResult],
) -> list[str]:
    errors: list[str] = []
    for name in required_passed:
        result = by_name.get(name)
        if result is not None and result.status != 'passed':
            errors.append(
                f'{profile}: required check {name} was {result.status}, expected passed'
            )
    return errors


def _required_skipped_errors(
    profile: str,
    required_skipped: Sequence[str],
    by_name: Mapping[str, CheckResult],
) -> list[str]:
    errors: list[str] = []
    for name in required_skipped:
        result = by_name.get(name)
        if result is not None and result.status == 'passed':
            errors.append(
                f'{profile}: check {name} unexpectedly passed; '
                'expected an explicit skip'
            )
    return errors


def _skip_semantics_errors(
    profile: str,
    required_passed: Sequence[str],
    required_skipped: Sequence[str],
    results: Sequence[CheckResult],
) -> list[str]:
    errors: list[str] = []
    for result in results:
        if result.name not in CHECK_NAMES or result.status != 'skipped':
            continue
        if result.name in required_passed:
            errors.append(f'{profile}: required check {result.name} was skipped')
        elif result.name not in required_skipped:
            errors.append(
                f'{profile}: unexpected skipped check {result.name}: '
                f'{result.skip_reason!r}'
            )
    return errors


def validate_report_results(profile: str, results: Sequence[CheckResult]) -> list[str]:
    """Return validation errors for profile expectations and silent skips."""
    if profile not in _PROFILE_EXPECTATIONS:
        return [f'unsupported compatibility profile: {profile!r}']
    required_passed, required_skipped = _PROFILE_EXPECTATIONS[profile]
    errors: list[str] = []
    by_name: dict[str, CheckResult] = {}
    for result in results:
        _validate_result_item(result, by_name, errors)
    errors.extend(
        f'missing check result: {name}' for name in CHECK_NAMES if name not in by_name
    )
    errors.extend(_required_passed_errors(profile, required_passed, by_name))
    errors.extend(_required_skipped_errors(profile, required_skipped, by_name))
    errors.extend(
        _skip_semantics_errors(profile, required_passed, required_skipped, results)
    )
    return errors


def run_compatibility_suite(
    profile: str,
    *,
    label: str | None = None,
    repo_root: Path | None = None,
) -> dict[str, Any]:
    """Run every compatibility check for profile and return a serializable report."""
    if profile not in _PROFILE_EXPECTATIONS:
        raise ValueError(
            f'Unsupported profile {profile!r}; expected one of {", ".join(PROFILES)}'
        )
    root = repo_root or Path(__file__).resolve().parent.parent
    checks: dict[str, Callable[[], str]] = {
        'environment_versions': lambda: _check_environment_versions(profile),
        'example_dags_parse': lambda: _check_example_dags_parse(root),
        'decorators_public_api': _check_decorators_public_api,
        'operators_public_api': _check_operators_public_api,
        'transfers_public_api': _check_transfers_public_api,
        'sensors_public_api': _check_sensors_public_api,
        'upstream_kwargs_core': _check_upstream_kwargs_core,
        'upstream_kwargs_postgres': _check_upstream_kwargs_postgres,
        'upstream_kwargs_google': _check_upstream_kwargs_google,
        'xcom_serde_dataframe': _check_xcom_serde_dataframe,
        'openlineage_facets': _check_openlineage_facets,
        'optional_extras_boundaries': lambda: _check_optional_extras_boundaries(
            profile
        ),
    }
    results = [
        _run_check(name, CHECK_CATEGORIES[name], function)
        for name, function in checks.items()
    ]
    errors = validate_report_results(profile, results)
    return {
        'profile': profile,
        'label': label or profile,
        'ok': not errors,
        'errors': errors,
        'python_version': _python_version_string(),
        'generated_at': datetime.now(UTC).isoformat(),
        'versions': _installed_versions(),
        'results': [asdict(result) for result in results],
        'documented_incompatibilities': [
            dict(item) for item in DOCUMENTED_INCOMPATIBILITIES
        ],
    }


def _report_field(item: object, field: str) -> object:
    if isinstance(item, Mapping):
        return item.get(field, '')
    return getattr(item, field, '')


def _markdown_cell(value: object) -> str:
    text = str(value).replace('|', '\\|').replace('\n', '<br>').strip()
    return text or '-'


def _render_versions_section(report: Mapping[str, Any]) -> list[str]:
    versions = report.get('versions') or {}
    lines = [
        '### Installed versions',
        '',
        '| Package | Version |',
        '| --- | --- |',
    ]
    for package in TRACKED_PACKAGES:
        value = (
            versions.get(package, 'missing')
            if isinstance(versions, Mapping)
            else 'missing'
        )
        lines.append(f'| `{package}` | `{_markdown_cell(value)}` |')
    return lines


def _render_checks_section(report: Mapping[str, Any]) -> list[str]:
    lines = [
        '',
        '### Checks',
        '',
        '| Check | Category | Status | Duration (ms) | Detail | Skip reason |',
        '| --- | --- | --- | --- | --- | --- |',
    ]
    results = report.get('results') or []
    for item in results:
        name = _markdown_cell(_report_field(item, 'name'))
        category = _markdown_cell(_report_field(item, 'category'))
        status = _markdown_cell(_report_field(item, 'status'))
        duration = _markdown_cell(_report_field(item, 'duration_ms'))
        detail = _markdown_cell(_report_field(item, 'detail'))
        skip_reason = _markdown_cell(_report_field(item, 'skip_reason') or '-')
        lines.append(
            f'| `{name}` | {category} | **{status}** | {duration} | '
            f'{detail} | {skip_reason} |'
        )
    return lines


def _render_incompatibilities_section(
    report: Mapping[str, Any],
) -> list[str]:
    items = report.get('documented_incompatibilities') or DOCUMENTED_INCOMPATIBILITIES
    lines = [
        '',
        '### Documented incompatibilities',
        '',
        '| Combination | Status | Reason | Remediation |',
        '| --- | --- | --- | --- |',
    ]
    lines.extend(
        '| '
        + ' | '.join(
            _markdown_cell(_report_field(item, key))
            for key in ('combination', 'status', 'reason', 'remediation')
        )
        + ' |'
        for item in items
    )
    return lines


def render_markdown_report(report: Mapping[str, Any]) -> str:
    """Render a compatibility report as a Markdown document."""
    label = _markdown_cell(report.get('label', report.get('profile', 'unknown')))
    profile = _markdown_cell(report.get('profile', 'unknown'))
    status = 'OK' if report.get('ok') else 'FAILED'
    lines = [
        f'## AirSQL Compatibility Matrix: `{label}` (profile `{profile}`)',
        '',
        f'- Status: **{status}**',
        f'- Python: `{_markdown_cell(report.get("python_version", "unknown"))}`',
        f'- Generated: `{_markdown_cell(report.get("generated_at", ""))}`',
        '',
    ]
    lines.extend(_render_versions_section(report))
    lines.extend(_render_checks_section(report))
    lines.extend(_render_incompatibilities_section(report))
    errors = report.get('errors') or []
    if errors:
        lines.extend(['', '### Errors', ''])
        lines.extend(f'- {_markdown_cell(error)}' for error in errors)
    return '\n'.join(lines) + '\n'


def _parse_args(argv: Sequence[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--profile', required=True, choices=PROFILES)
    parser.add_argument('--label')
    parser.add_argument('--json-out', type=Path)
    parser.add_argument('--markdown-out', type=Path)
    parser.add_argument('--github-step-summary', action='store_true')
    return parser.parse_args(argv)


def main(argv: Sequence[str] | None = None) -> int:
    """Run the compatibility matrix CLI and return a process exit code."""
    args = _parse_args(argv)
    report = run_compatibility_suite(args.profile, label=args.label)
    json_text = json.dumps(report, indent=2, sort_keys=True) + '\n'
    markdown = render_markdown_report(report)
    if args.json_out is not None:
        Path(args.json_out).write_text(json_text, encoding='utf-8')
    if args.markdown_out is not None:
        Path(args.markdown_out).write_text(markdown, encoding='utf-8')
    if args.github_step_summary:
        summary_path = os.environ.get('GITHUB_STEP_SUMMARY', '').strip()
        if summary_path:
            with Path(summary_path).open('a', encoding='utf-8') as handle:
                handle.write(markdown)
                if not markdown.endswith('\n'):
                    handle.write('\n')
    sys.stdout.write(markdown)
    if not markdown.endswith('\n'):
        sys.stdout.write('\n')
    return 0 if report['ok'] else 1


if __name__ == '__main__':
    raise SystemExit(main())
