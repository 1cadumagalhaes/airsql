"""Example Airflow 3 DAGs showing dlt ingestion feeding AirSQL transforms (#75).

Demonstrates two offline-parseable patterns with zero eager imports of ``dlt``
or any optional AirSQL extra at DAG parse time:

1. Same-DAG orchestration (``dlt_to_airsql_same_dag_example``): calls
   :func:`build_dlt_pipeline_tasks_group` to wire ``dlt``'s
   ``PipelineTasksGroup.add_run(...)`` when ``dlt`` is installed (falling back
   to a lazy ``@task`` ``TaskGroup`` when parsing offline), emits the canonical
   AirSQL Asset outlet on the terminal operator, and chains directly into
   ``@sql.check.not_null``, ``@sql.merge``, and ``@sql.check.freshness``.
2. Asset-scheduled consumer (``dlt_to_airsql_asset_consumer_example``):
   decouples transformation from ingestion by scheduling ``@sql.replace`` on
   the canonical ``airsql://database/pg_warehouse/raw_crm.orders`` Asset.
"""

from __future__ import annotations

import importlib.util
from datetime import UTC, datetime, timedelta
from typing import Any, Final

from airflow.sdk import DAG, TaskGroup, task

from airsql import Table, sql

RAW_CRM_ORDERS: Final[Table] = Table(
    conn_id='pg_warehouse',
    table_name='raw_crm.orders',
    db_type='postgres',
)
ORDERS_SILVER: Final[Table] = Table(
    conn_id='pg_warehouse',
    table_name='analytics.orders_silver',
    db_type='postgres',
)
CUSTOMER_ORDERS_MART: Final[Table] = Table(
    conn_id='pg_warehouse',
    table_name='analytics.customer_orders_mart',
    db_type='postgres',
)


def _load_crm_orders_source() -> list[dict[str, Any]]:
    """Return sample CRM order records for illustrating a dlt resource."""
    return [
        {
            'order_id': 'ord-1001',
            'customer_id': 'cust-42',
            'amount_cents': 4900,
            'updated_at': '2026-01-01T00:00:00+00:00',
        }
    ]


def _attach_terminal_asset_outlet(
    created_tasks: list[Any],
    target_table: Table,
) -> None:
    if not created_tasks:
        raise ValueError('PipelineTasksGroup.add_run returned no operators.')
    terminal = created_tasks[-1]
    asset = target_table.as_asset()
    existing_outlets = list(terminal.outlets or ())
    if asset.uri not in {getattr(outlet, 'uri', None) for outlet in existing_outlets}:
        terminal.outlets = [*existing_outlets, asset]


def _build_offline_dlt_fallback_group(
    dag: DAG,
    *,
    target_table: Table,
    pipeline_name: str,
) -> TaskGroup:
    with TaskGroup(group_id=pipeline_name, dag=dag) as fallback_group:

        @task(outlets=[target_table.as_asset()])
        def run_dlt_crm_orders() -> str:
            """Run the dlt pipeline lazily on the Airflow worker."""
            import dlt  # noqa: PLC0415  # ty: ignore[import-not-found]

            schema_name, table_name = target_table.split_postgres_name()
            pipeline = dlt.pipeline(
                pipeline_name=pipeline_name,
                destination='postgres',
                dataset_name=schema_name,
            )
            load_info = pipeline.run(
                _load_crm_orders_source(),
                table_name=table_name,
                write_disposition='merge',
            )
            return str(load_info)

        run_dlt_crm_orders()
    return fallback_group


def build_dlt_pipeline_tasks_group(
    dag: DAG,
    *,
    target_table: Table = RAW_CRM_ORDERS,
    pipeline_name: str = 'crm_orders_ingest',
    dlt_module: Any | None = None,  # noqa: ANN401
    pipeline_tasks_group_cls: type[Any] | None = None,
    allow_offline_fallback: bool = True,
) -> TaskGroup:
    """Build a ``dlt`` Airflow ``PipelineTasksGroup`` lazily at runtime.

    When ``dlt`` is installed (or injected for testing), this wires
    ``PipelineTasksGroup.add_run(...)`` and attaches ``target_table.as_asset()``
    to the terminal operator's ``outlets``. Keeping ``dlt`` imports inside this
    helper ensures DAG parsing succeeds in environments without ``dlt`` when
    ``allow_offline_fallback`` is ``True``.
    """
    has_injected = dlt_module is not None or pipeline_tasks_group_cls is not None
    has_dlt = has_injected or importlib.util.find_spec('dlt') is not None
    if not has_dlt:
        if not allow_offline_fallback:
            raise ModuleNotFoundError(
                "Optional package 'dlt' is not installed; install dlt on workers "
                'to build PipelineTasksGroup.'
            )
        return _build_offline_dlt_fallback_group(
            dag,
            target_table=target_table,
            pipeline_name=pipeline_name,
        )

    if dlt_module is None:
        import dlt  # noqa: PLC0415  # ty: ignore[import-not-found]

        dlt_mod: Any = dlt
    else:
        dlt_mod = dlt_module

    if pipeline_tasks_group_cls is None:
        from dlt.helpers.airflow_helper import (  # noqa: PLC0415  # ty: ignore[import-not-found]
            PipelineTasksGroup,
        )

        group_cls: type[Any] = PipelineTasksGroup
    else:
        group_cls = pipeline_tasks_group_cls

    schema_name, table_name = target_table.split_postgres_name()
    pipeline = dlt_mod.pipeline(
        pipeline_name=pipeline_name,
        destination='postgres',
        dataset_name=schema_name,
    )
    with dag:
        tasks = group_cls(
            pipeline_name,
            use_data_folder=False,
            wipe_local_data=True,
        )
        created_tasks = tasks.add_run(
            pipeline,
            _load_crm_orders_source,
            decompose='serialize',
            table_name=table_name,
            write_disposition='merge',
        )
    _attach_terminal_asset_outlet(created_tasks, target_table)
    return tasks


with DAG(
    dag_id='dlt_to_airsql_same_dag_example',
    schedule='@daily',
    start_date=datetime(2026, 1, 1, tzinfo=UTC),
    catchup=False,
    tags=['airsql', 'dlt', 'example'],
) as same_dag:
    dlt_group = build_dlt_pipeline_tasks_group(
        same_dag,
        target_table=RAW_CRM_ORDERS,
    )

    @sql.check.not_null(
        table=RAW_CRM_ORDERS,
        columns=['order_id', 'customer_id'],
        allow_empty=False,
    )
    def check_raw_orders_not_null() -> None:
        """Verify ingested order keys contain no NULL values."""

    @sql.merge(
        output_table=ORDERS_SILVER,
        source_table=RAW_CRM_ORDERS,
        conflict_columns=['order_id'],
    )
    def merge_orders_silver() -> str:
        """Merge validated raw CRM orders into the silver analytics table."""
        return """
        SELECT
            order_id,
            customer_id,
            amount_cents,
            updated_at
        FROM raw_crm.orders
        """

    @sql.check.freshness(
        table=ORDERS_SILVER,
        timestamp_column='updated_at',
        max_age=timedelta(hours=2),
    )
    def check_orders_silver_freshness() -> None:
        """Verify the silver orders table meets its freshness SLA."""

    (
        dlt_group
        >> check_raw_orders_not_null()
        >> merge_orders_silver()
        >> check_orders_silver_freshness()
    )


with DAG(
    dag_id='dlt_to_airsql_asset_consumer_example',
    schedule=[RAW_CRM_ORDERS.as_asset()],
    start_date=datetime(2026, 1, 1, tzinfo=UTC),
    catchup=False,
    tags=['airsql', 'dlt', 'assets', 'example'],
) as asset_consumer_dag:

    @sql.replace(
        output_table=CUSTOMER_ORDERS_MART,
        source_table=RAW_CRM_ORDERS,
    )
    def build_customer_orders_mart() -> str:
        """Rebuild the customer orders mart when raw CRM orders update."""
        return """
        SELECT
            customer_id,
            COUNT(*) AS order_count,
            SUM(amount_cents) AS gross_revenue_cents,
            MAX(updated_at) AS last_order_at
        FROM raw_crm.orders
        GROUP BY customer_id
        """

    build_customer_orders_mart()
