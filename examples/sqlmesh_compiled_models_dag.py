"""Example Airflow 3 DAG consuming a compiled SQLMesh contract artifact (#90).

Demonstrates an offline-importable AirSQL SQLMesh interoperability workflow
with zero ``sqlmesh``, ``sqlglot``, database, network, or Airflow metadata I/O
at import or DAG-parse time:

1. Consumes the versioned ``airsql_sqlmesh_contract_v1`` artifact exported in
   a separate CI/build environment.
2. Builds supported ``FULL`` SQL models as native AirSQL
   ``SQLReplaceOperator`` tasks (``SQLMeshModelOperator``) grouped inside a
   ``TaskGroup`` with read-only access to SQLMesh-managed
   ``analytics.customer_segments``.
3. Wires task dependencies and canonical AirSQL asset URIs purely from the
   validated contract metadata.
"""

from __future__ import annotations

from datetime import UTC, datetime
from pathlib import Path
from typing import Final

from airflow.sdk import DAG, TaskGroup

from airsql.sqlmesh import SQLMeshBuildOptions, build_sqlmesh_tasks

CONTRACT_PATH: Final[Path] = (
    Path(__file__).resolve().parents[1]
    / 'tests'
    / 'fixtures'
    / 'sqlmesh_project'
    / 'exported'
    / 'sqlmesh_contract.json'
)
GATEWAY_CONNECTIONS: Final[dict[str, str]] = {
    'postgres_analytics': 'pg_analytics',
}

with (
    DAG(
        dag_id='sqlmesh_compiled_models_example',
        start_date=datetime(2026, 1, 1, tzinfo=UTC),
        schedule='@daily',
        catchup=False,
        tags=['airsql', 'sqlmesh', 'example'],
    ) as dag,
    TaskGroup(group_id='sqlmesh_models') as sqlmesh_group,
):
    sqlmesh_graph = build_sqlmesh_tasks(
        CONTRACT_PATH,
        gateway_connections=GATEWAY_CONNECTIONS,
        dag=dag,
        task_group=sqlmesh_group,
        options=SQLMeshBuildOptions(operator_kwargs={'retries': 2}),
    )
