---
icon: lucide/arrow-right-left
description: "Mova dados entre PostgreSQL, BigQuery e Google Cloud Storage — quatro rotas, um operador para cada."
---

# Guia de Operadores de Transferência

O AirSQL fornece operadores para transferir dados entre diferentes sistemas, especialmente BigQuery, PostgreSQL e Google Cloud Storage.

## Visão Geral

Os operadores de transferência lidam com fluxos de ETL com validação integrada, conversão automática de formatos e tratamento de erros.

## Operadores Disponíveis

| Operador | Origem | Destino | Descrição |
|----------|--------|---------|-----------|
| [`BigQueryToPostgresOperator`](bigquery-to-postgres.md) | BigQuery | PostgreSQL | Transferência via GCS |
| [`PostgresToBigQueryOperator`](postgres-to-bigquery.md) | PostgreSQL | BigQuery | Transferência via GCS |
| [`PostgresToGCSOperator`](postgres-to-gcs.md) | PostgreSQL | GCS | Exportação para arquivos |
| [`GCSToPostgresOperator`](gcs-to-postgres.md) | GCS | PostgreSQL | Importação de arquivos |
| [`BigQueryCopyTableOperator`](bigquery-copy-load.md) | BigQuery | BigQuery | Cópia direta de tabelas no BigQuery |
| [`BigQueryLoadRecordsOperator`](bigquery-copy-load.md) | Registros / GCS | BigQuery | Carga de registros em memória ou URIs do GCS |
| `MultiTransferOperator` | Múltiplas | Múltiplas | Executa um lote heterogêneo de transferências em uma task |

## Exemplo Rápido

```python
from airsql.transfers import PostgresToBigQueryOperator

transfer = PostgresToBigQueryOperator(
    task_id='export_to_bq',
    sql='SELECT * FROM orders WHERE date = {{ ds }}',
    destination_project_dataset_table='my-project.staging.orders',
    postgres_conn_id='postgres_default',
    gcs_bucket='temp-bucket',
)
```

## Recursos Comuns

### Modo Dry Run

Todos os operadores de transferência oferecem suporte ao modo dry run:

```python
transfer = PostgresToBigQueryOperator(
    task_id='test_transfer',
    sql='SELECT * FROM large_table',
    destination_project_dataset_table='project.staging.data',
    postgres_conn_id='postgres_default',
    gcs_bucket='temp-bucket',
    dry_run=True,
)
```

### Limpeza Automática

Arquivos temporários no GCS são removidos automaticamente:

```python
transfer = BigQueryToPostgresOperator(
    task_id='transfer',
    source_project_dataset_table='project.dataset.table',
    destination_table='staging.table',
    postgres_conn_id='postgres_default',
    gcs_bucket='temp-bucket',
    cleanup_temp_files=True,
)
```

### Tratamento de Erros

Lógica integrada de retentativas:

```python
from datetime import timedelta

transfer = PostgresToGCSOperator(
    task_id='export',
    sql='SELECT * FROM data',
    postgres_conn_id='postgres_default',
    bucket_name='export-bucket',
    object_name='data.csv',
    retries=3,
    retry_delay=timedelta(minutes=5),
)
```

Todos os operadores de transferência emitem Airflow `Asset`s por padrão (`emit_asset=True`) usando URIs no formato `airsql://{dialect}/{conn_id}/{fq_table}`.

### Operadores Complementares e Helpers

- `BigQueryCopyTableOperator`: copia uma ou mais tabelas (`source_tables`) diretamente para `destination_table` no BigQuery.
- `BigQueryLoadRecordsOperator`: carrega `records` em memória ou `source_uris` do GCS diretamente para `destination_table` no BigQuery.
- `MultiTransferOperator`: executa uma lista de transferências (`transfers`) em sequência em uma única task, com `on_item_failure='fail_fast' | 'continue'` e `**shared_defaults`.
- `lookback_where`: helper em `airsql` / `airsql.transfers` que gera predicados `WHERE` seguros para janelas incrementais em PostgreSQL e BigQuery.

## Padrões de Transferência

### Pipeline Completo: PostgreSQL para BigQuery

```python
from airflow.sdk import dag
from airsql.transfers import PostgresToBigQueryOperator
from airsql.sensors import BigQuerySqlSensor


@dag(schedule='@daily')
def etl_pipeline():

    export = PostgresToBigQueryOperator(
        task_id='export_to_bq',
        sql='SELECT * FROM source WHERE date = {{ ds }}',
        destination_project_dataset_table='project.staging.data_{{ ds_nodash }}',
        postgres_conn_id='postgres_default',
        gcs_bucket='temp-bucket',
    )

    validate = BigQuerySqlSensor(
        task_id='validate_data',
        sql='SELECT COUNT(*) > 0 FROM project.staging.data_{{ ds_nodash }}',
        conn_id='bigquery_default',
    )

    export >> validate


etl_pipeline()
```

### Pipeline Completo: BigQuery para PostgreSQL

```python
from airflow.sdk import dag
from airsql.transfers import BigQueryToPostgresOperator
from airsql.sensors import PostgresSqlSensor


@dag(schedule='@daily')
def bq_to_pg_pipeline():

    transfer = BigQueryToPostgresOperator(
        task_id='bq_to_pg',
        source_project_dataset_table='project.analytics.data_{{ ds_nodash }}',
        destination_table='warehouse.daily_data',
        postgres_conn_id='postgres_default',
        gcs_bucket='temp-bucket',
    )

    validate = PostgresSqlSensor(
        task_id='validate_transfer',
        sql='SELECT COUNT(*) > 0 FROM warehouse.daily_data WHERE date = {{ ds }}',
        conn_id='postgres_default',
    )

    transfer >> validate


bq_to_pg_pipeline()
```
