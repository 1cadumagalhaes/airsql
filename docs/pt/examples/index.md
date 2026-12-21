---
icon: lucide/code
description: "Exemplos completos de DAGs do Airflow: operações de consulta, transferências entre bancos e verificações de qualidade de dados."
---

# Exemplos

Exemplos completos de fluxos de trabalho demonstrando o AirSQL em ação.

## Pipeline Baseado em Arquivos Parquet (`@sql.export` e `@sql.load`)

Esta DAG transmite resultados de consulta SQL para arquivos Parquet particionados com `@sql.export`, envia apenas uma referência compacta de caminho via XCom para `@sql.load` e também demonstra uma carga com caminho glob explícito na qual o corpo da função decorada não é invocado:

```python
from airflow.sdk import ObjectStoragePath, dag

from airsql import Table, sql


@dag(schedule='@daily')
def parquet_file_pipeline():
    orders_src = Table(conn_id='postgres_conn', table_name='public.orders')
    orders_dst = Table(
        conn_id='bigquery_default', table_name='my-project.analytics.orders'
    )
    archive_dst = Table(
        conn_id='bigquery_default', table_name='my-project.analytics.orders_archive'
    )

    @sql.export(
        path=ObjectStoragePath('s3://analytics-staging/orders/{{ ds }}/orders.parquet'),
        source_conn='postgres_conn',
        source_table=orders_src,
        storage_conn_id='aws_default',
        batch_size=50_000,
        max_rows_per_file=250_000,
    )
    def export_orders():
        return """
        SELECT order_id, status, total_amount, updated_at
        FROM public.orders
        WHERE updated_at >= '{{ ds }}'
          AND updated_at < '{{ tomorrow_ds }}'
        """

    @sql.load(output_table=orders_dst, if_exists='replace')
    def load_orders(export_ref):
        return export_ref

    @sql.load(
        output_table=archive_dst,
        path=ObjectStoragePath(
            's3://analytics-staging/orders/{{ ds }}/manual-*.parquet'
        ),
        storage_conn_id='aws_default',
        if_exists='append',
    )
    def load_manual_archive():
        pass

    orders_ref = export_orders()
    load_orders(orders_ref)
    load_manual_archive()


parquet_file_pipeline()
```

## Modelos Compilados do SQLMesh

[`examples/sqlmesh_compiled_models_dag.py`](https://github.com/1cadumagalhaes/airsql/blob/main/examples/sqlmesh_compiled_models_dag.py) demonstra o consumo de um artefato versionado `airsql_sqlmesh_contract_v1` (`tests/fixtures/sqlmesh_project/exported/sqlmesh_contract.json`) no Apache Airflow 3 com zero `sqlmesh`, `sqlglot` ou I/O de banco de dados no momento do parsing da DAG:

- Mapeia o gateway `postgres_analytics` do SQLMesh para a conexão `pg_analytics` do Airflow via `gateway_connections`.
- Usa `build_sqlmesh_tasks` e `SQLMeshBuildOptions(operator_kwargs={'retries': 2})` dentro de um `TaskGroup` para instanciar tasks nativas `SQLMeshModelOperator` (`SQLReplaceOperator`) para `analytics.stg_orders` e `analytics.daily_customer_revenue`.
- Expõe `analytics.customer_segments` gerenciada pelo SQLMesh estritamente como relação de entrada somente leitura e conecta `Asset` URIs canônicas do AirSQL (`airsql://database/<conn_id>/<fq_table>`).

Veja o [Guia de Uso do SQLMesh](../usage/sqlmesh.md) para o fluxo de exportação na CI e DAGs no Airflow 3, e o [Contrato de Interoperabilidade com o SQLMesh](../architecture/sqlmesh-interop.md) para o schema, regras de propriedade e paridade.

## Mais Recursos

- [Primeiros Passos](../getting-started.md) para instalação e primeiras tasks
- [Guia de Consultas](../usage/query/index.md) para todos os decorators `@sql.*`
- [Guia de Uso do SQLMesh](../usage/sqlmesh.md) para exportação isolada de contrato na CI e integração com DAGs do Airflow 3
- [Contrato de Interoperabilidade com o SQLMesh](../architecture/sqlmesh-interop.md) para o schema, fronteiras de propriedade e regras de paridade fail-closed
- [Referência da API](../reference/index.md) para documentação detalhada da API
