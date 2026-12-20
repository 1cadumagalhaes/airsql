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

## Mais Recursos

- [Primeiros Passos](../getting-started.md) para instalação e primeiras tasks
- [Guia de Consultas](../usage/query/index.md) para todos os decorators `@sql.*`
- [Referência da API](../reference/index.md) para documentação detalhada da API
