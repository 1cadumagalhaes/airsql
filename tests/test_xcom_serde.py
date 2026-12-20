"""Tests for Airflow XCom serde integration of pandas DataFrames."""

from __future__ import annotations

import os
import subprocess
import sys
from typing import TYPE_CHECKING

import pandas as pd
import pytest
from airflow.sdk.serde import deserialize, serialize

if TYPE_CHECKING:
    from pathlib import Path

_DAG_ID = 'xcom_roundtrip_dag'

_MUTATION_GUARD_SCRIPT = """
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

import airsql

assert 'pandas.DataFrame' not in serde._serializers
assert 'pandas.DataFrame' not in serde._deserializers
assert 'pandas.DataFrame' not in serde._extra_allowed
assert conf.get('core', 'allowed_deserialization_classes') == allowed_before
assert conf.get('core', 'allowed_deserialization_classes_regexp') == regexp_before
print('XCOM_SERDE_MUTATION_GUARD_OK')
"""

_DAG_MODULE = '''"""Real Airflow DAG exercising pandas DataFrame XCom roundtrips."""

from __future__ import annotations

import json
import os
from pathlib import Path
from types import SimpleNamespace

import pandas as pd
from airflow.sdk import DAG, task
from airflow.sdk.bases.hook import BaseHook

from airsql import sql
from airsql.backends.postgres import PostgresBackend
from airsql.modes import OperationSummary
from airsql.operators import DataFrameLoadOperator
from airsql.table import Table


def _expected_df() -> pd.DataFrame:
    return pd.DataFrame(
        {
            'int_nullable': pd.Series([1, None, 3], dtype='Int64'),
            'str_nullable': pd.Series(['alice', None, 'charlie'], dtype='string'),
            'float_nan': [1.5, float('nan'), 3.25],
            'bool_nullable': pd.Series([True, None, False], dtype='boolean'),
            'ts_utc': pd.to_datetime(
                ['2026-01-01T00:00:00Z', None, '2026-06-15T12:30:00Z'], utc=True
            ),
            'ts_sp': pd.Series(
                pd.to_datetime(
                    ['2026-01-01T00:00:00-03:00', None, '2026-06-15T12:30:00-03:00']
                )
            ).dt.tz_convert('America/Sao_Paulo'),
        }
    )


EXPECTED_DF = _expected_df()
RESULT_PATH = Path(os.environ['XCOM_ROUNDTRIP_RESULT'])


def _record(name: str) -> None:
    data = json.loads(RESULT_PATH.read_text()) if RESULT_PATH.exists() else {}
    data[name] = True
    RESULT_PATH.write_text(json.dumps(data))


def _fake_get_connection(cls, conn_id):
    return SimpleNamespace(conn_id=conn_id, conn_type='postgres')


def _fake_read_dataframe(self, sql, *, params=None):
    return EXPECTED_DF.copy()


def _fake_write_dataframe(self, df, target, mode, **kwargs):
    assert isinstance(df, pd.DataFrame)
    pd.testing.assert_frame_equal(df, EXPECTED_DF, check_dtype=True)
    _record('load_df')
    return OperationSummary('dataframe', len(df), format_used='dataframe')


BaseHook.get_connection = classmethod(_fake_get_connection)
PostgresBackend.read_dataframe = _fake_read_dataframe
PostgresBackend.write_dataframe = _fake_write_dataframe


@sql.dataframe(source_conn='postgres_conn')
def extract_df():
    return 'SELECT * FROM public.src'


@task
def consume_df(df):
    assert isinstance(df, pd.DataFrame)
    pd.testing.assert_frame_equal(df, EXPECTED_DF, check_dtype=True)
    _record('consume_df')
    return 'consumed'


with DAG(dag_id='xcom_roundtrip_dag', schedule=None, catchup=False) as dag:
    extracted = extract_df()
    consume_df(extracted)
    load_df = DataFrameLoadOperator(
        task_id='load_df',
        dataframe=extracted,
        output_table=Table(conn_id='postgres_conn', table_name='public.dst'),
    )
'''

_WORKER_SCRIPT = """
import json
import os
import sqlite3
from pathlib import Path

import airflow.sdk.execution_time.xcom as sdk_xcom
from airflow.models import DagBag
from airflow.sdk import DagRunState
from airflow.utils.db import initdb

MODE = os.environ['XCOM_ROUNDTRIP_MODE']

initdb()

dags_dir = Path(os.environ['AIRFLOW__CORE__DAGS_FOLDER'])
bag = DagBag(dag_folder=str(dags_dir))
assert not bag.import_errors, bag.import_errors
dag = bag.get_dag('xcom_roundtrip_dag')
assert dag is not None

if MODE == 'default':
    from airflow.sdk.bases.xcom import BaseXCom as expected_backend
else:
    from airflow.providers.common.io.xcom.backend import (
        XComObjectStorageBackend as expected_backend,
    )

assert sdk_xcom.XCom is expected_backend, (sdk_xcom.XCom, expected_backend)

dr = dag.test()
assert dr.state == DagRunState.SUCCESS, dr.state

results = json.loads(Path(os.environ['XCOM_ROUNDTRIP_RESULT']).read_text())
assert results == {'consume_df': True, 'load_df': True}, results

states = {ti.task_id: str(getattr(ti.state, 'value', ti.state)) for ti in dr.get_task_instances()}
assert set(states) == {'extract_df', 'consume_df', 'load_df'}, states
assert all(state == 'success' for state in states.values()), states

db_path = os.environ['XCOM_SQLITE_PATH']
conn = sqlite3.connect(db_path)
try:
    row = conn.execute(
        "SELECT x.value FROM xcom_v2 AS x "
        "JOIN task_instance AS ti ON ti.id = x.task_instance_id "
        "WHERE ti.dag_id = ? AND ti.task_id = ? AND x.key = ? "
        "ORDER BY x.timestamp DESC LIMIT 1",
        ('xcom_roundtrip_dag', 'extract_df', 'return_value'),
    ).fetchone()
finally:
    conn.close()
assert row is not None, 'missing extract_df return_value XCom row'
raw = row[0]
assert isinstance(raw, str), type(raw)

if MODE == 'default':
    payload = json.loads(raw)
    assert payload['__classname__'] == 'pandas.DataFrame', payload.get('__classname__')
    assert '"__classname__": "pandas.DataFrame"' in raw
else:
    stored = json.loads(raw)
    assert isinstance(stored, str), type(stored)
    assert stored.startswith('file://'), stored[:80]
    xcom_dir = Path(os.environ['XCOM_STORAGE_DIR']).resolve()
    stored_path = Path(stored.removeprefix('file://')).resolve()
    assert stored_path.is_relative_to(xcom_dir), (stored_path, xcom_dir)
    json_files = sorted(xcom_dir.rglob('*.json'))
    extract_files = [p for p in json_files if 'extract_df' in p.parts]
    assert extract_files, json_files
    file_payload = json.loads(extract_files[0].read_text())
    assert file_payload.get('__classname__') == 'pandas.DataFrame'

print('XCOM_ROUNDTRIP_OK')
"""


def _run_python_subprocess(
    code: str,
    *,
    env: dict[str, str] | None = None,
    timeout: int = 120,
) -> subprocess.CompletedProcess[str]:
    merged_env = os.environ.copy()
    merged_env.update(env or {})
    result = subprocess.run(  # noqa: S603
        [sys.executable, '-c', code],
        capture_output=True,
        text=True,
        env=merged_env,
        timeout=timeout,
        check=False,
    )
    if result.returncode != 0:
        pytest.fail(
            f'Subprocess exited with {result.returncode}\n'
            f'STDOUT tail:\n{result.stdout[-2000:]}\n'
            f'STDERR tail:\n{result.stderr[-4000:]}'
        )
    return result


def _typed_dataframe() -> pd.DataFrame:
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


def test_import_airsql_does_not_mutate_airflow_serde_registries() -> None:
    result = _run_python_subprocess(_MUTATION_GUARD_SCRIPT)
    assert 'XCOM_SERDE_MUTATION_GUARD_OK' in result.stdout


def test_native_airflow_serde_roundtrip_pandas3_nulls_timezones_and_legacy_qualname() -> (
    None
):
    assert int(pd.__version__.split('.')[0]) >= 3
    df = _typed_dataframe()

    serialized = serialize(df)
    assert isinstance(serialized, dict)
    assert serialized['__classname__'] == 'pandas.DataFrame'
    restored = deserialize(serialized)
    assert isinstance(restored, pd.DataFrame)
    pd.testing.assert_frame_equal(restored, df, check_dtype=True)

    empty = df.iloc[0:0]
    empty_serialized = serialize(empty)
    assert isinstance(empty_serialized, dict)
    empty_restored = deserialize(empty_serialized)
    assert isinstance(empty_restored, pd.DataFrame)
    pd.testing.assert_frame_equal(empty_restored, empty, check_dtype=True)

    legacy_payload = dict(serialized)
    legacy_payload['__classname__'] = 'pandas.core.frame.DataFrame'
    legacy_restored = deserialize(legacy_payload)
    assert isinstance(legacy_restored, pd.DataFrame)
    pd.testing.assert_frame_equal(legacy_restored, df, check_dtype=True)


def _run_roundtrip_dag(
    tmp_path: Path,
    *,
    mode: str,
    extra_env: dict[str, str] | None = None,
) -> subprocess.CompletedProcess[str]:
    dags_dir = tmp_path / 'dags'
    dags_dir.mkdir(parents=True, exist_ok=True)
    (dags_dir / 'xcom_roundtrip_dag.py').write_text(_DAG_MODULE)
    env = {
        'AIRFLOW_HOME': str(tmp_path),
        'AIRFLOW__DATABASE__SQL_ALCHEMY_CONN': f'sqlite:///{tmp_path}/airflow.db',
        'AIRFLOW__CORE__DAGS_FOLDER': str(dags_dir),
        'AIRFLOW__CORE__LOAD_EXAMPLES': 'False',
        'AIRFLOW__CORE__UNIT_TEST_MODE': 'True',
        'XCOM_ROUNDTRIP_MODE': mode,
        'XCOM_ROUNDTRIP_RESULT': str(tmp_path / 'result.json'),
        'XCOM_SQLITE_PATH': str(tmp_path / 'airflow.db'),
    }
    env.update(extra_env or {})
    result = _run_python_subprocess(_WORKER_SCRIPT, env=env, timeout=240)
    assert 'XCOM_ROUNDTRIP_OK' in result.stdout
    return result


def test_real_airflow_tasks_dataframe_roundtrip_default_xcom(tmp_path: Path) -> None:
    _run_roundtrip_dag(tmp_path, mode='default')


def test_real_airflow_tasks_dataframe_roundtrip_common_io_xcom(
    tmp_path: Path,
) -> None:
    xcom_dir = tmp_path / 'xcom_objects'
    xcom_dir.mkdir()
    env = {
        'AIRFLOW__CORE__XCOM_BACKEND': (
            'airflow.providers.common.io.xcom.backend.XComObjectStorageBackend'
        ),
        'AIRFLOW__COMMON_IO__XCOM_OBJECTSTORAGE_PATH': f'file://{xcom_dir}',
        'AIRFLOW__COMMON_IO__XCOM_OBJECTSTORAGE_THRESHOLD': '0',
        'XCOM_STORAGE_DIR': str(xcom_dir),
    }
    _run_roundtrip_dag(tmp_path, mode='common_io', extra_env=env)
