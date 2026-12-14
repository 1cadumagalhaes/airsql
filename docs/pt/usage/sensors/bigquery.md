---
description: "O BigQuerySqlSensor consulta uma query até que ela retorne um valor verdadeiro, com retentativas e intervalo de verificação configuráveis."
---

# Sensor BigQuery

O `BigQuerySqlSensor` executa consultas SQL no BigQuery e é concluído com sucesso quando os resultados são verdadeiros (truthy).

## Uso do Operador

```python
from airsql.sensors import BigQuerySqlSensor

wait_for_data = BigQuerySqlSensor(
    task_id='wait_for_user_data',
    sql="SELECT COUNT(*) FROM analytics.user_events WHERE dt = '{{ ds }}'",
    conn_id='bigquery_default',
    location='us-central1',
)
```

### Parâmetros

| Parâmetro | Tipo | Obrigatório | Descrição |
|-----------|------|-------------|-----------|
| `task_id` | `str` | Sim | Identificador único da task |
| `sql` | `str` | Sim | Consulta SQL para verificar a condição |
| `conn_id` | `str` | Sim | ID da conexão BigQuery |
| `location` | `str` | Não | Localização do BigQuery (resolução: `location` → `extra.location` da conexão → `'us-central1'`) |
| `poke_retries` | `int` | Não | Tentativas por task antes de pular a execução (padrão: valor de `retries` ou `1`) |
| `retries` | `int` | Não | Número de retentativas do operador no Airflow |
| `deferrable` | `bool` | Não | Executa em modo deferrable com `BigQueryInsertJobTrigger` e backoff via `TimeDeltaTrigger` (padrão: `False`) |
| `maximum_bytes_billed` | `int` | Não | Limite máximo de bytes faturados por consulta no BigQuery |
| `poke_interval` | `int` | Não | Segundos entre verificações (padrão: `60`) |
| `timeout` | `int` | Não | Tempo máximo de espera em segundos |

## Exemplos

### Aguardar Contagem de Linhas

```python
wait_for_rows = BigQuerySqlSensor(
    task_id='wait_for_min_rows',
    sql="""
        SELECT COUNT(*) >= 1000
        FROM `project.dataset.daily_data`
        WHERE date = '{{ ds }}'
    """,
    conn_id='bigquery_default',
    location='US',
)
```

### Aguardar Conclusão do ETL

```python
wait_for_etl = BigQuerySqlSensor(
    task_id='wait_for_etl_completion',
    sql="""
        SELECT COUNT(*) > 0
        FROM etl_status
        WHERE job_name = 'daily_import'
          AND status = 'complete'
          AND date = '{{ ds }}'
    """,
    conn_id='bigquery_default',
    retries=5,
    poke_interval=300,
)
```

### Verificação de Partição

```python
wait_for_partition = BigQuerySqlSensor(
    task_id='wait_for_partition',
    sql="""
        SELECT COUNT(*) > 0
        FROM `project.dataset.events`
        WHERE DATE(event_time) = '{{ ds }}'
    """,
    conn_id='bigquery_default',
)
```

### Validação de Qualidade de Dados

```python
validate_data = BigQuerySqlSensor(
    task_id='validate_data_quality',
    sql="""
        SELECT
            COUNT(*) > 0
            AND COUNT(CASE WHEN user_id IS NULL THEN 1 END) = 0
        FROM `project.analytics.users`
        WHERE date = '{{ ds }}'
    """,
    conn_id='bigquery_default',
)
```

### Consulta de Validação Complexa

```python
validate_completeness = BigQuerySqlSensor(
    task_id='validate_completeness',
    sql="""
        SELECT
            (SELECT COUNT(*) FROM source_a WHERE date = '{{ ds }}')
            =
            (SELECT COUNT(*) FROM source_b WHERE date = '{{ ds }}')
    """,
    conn_id='bigquery_default',
    location='us-central1',
)
```

## Com Retentativas e Timeout

```python
from datetime import timedelta

sensor = BigQuerySqlSensor(
    task_id='robust_wait',
    sql="SELECT processed = true FROM etl_status WHERE date = '{{ ds }}'",
    conn_id='bigquery_default',
    location='US',
    retries=5,
    poke_interval=180,
    timeout=5400,
    retry_delay=timedelta(minutes=3),
)
```

## Integração na DAG

```python
from airflow.sdk import dag
from airsql.sensors import BigQuerySqlSensor
from airsql.transfers import BigQueryToPostgresOperator


@dag(schedule='@daily')
def bq_to_pg_pipeline():

    wait_for_source = BigQuerySqlSensor(
        task_id='wait_for_source',
        sql="""
            SELECT COUNT(*) > 0
            FROM `project.staging.data_{{ ds_nodash }}`
        """,
        conn_id='bigquery_default',
        location='US',
    )

    transfer = BigQueryToPostgresOperator(
        task_id='transfer_to_pg',
        source_project_dataset_table='project.staging.data_{{ ds_nodash }}',
        destination_table='warehouse.daily_data',
        postgres_conn_id='postgres_default',
        gcs_bucket='temp-bucket',
    )

    wait_for_source >> transfer


bq_to_pg_pipeline()
```

## Suporte a Múltiplas Localizações

```python
# US multi-region
sensor_us = BigQuerySqlSensor(
    task_id='check_us',
    sql='SELECT COUNT(*) > 0 FROM `project.us_dataset.table`',
    conn_id='bigquery_default',
    location='US',
)

# EU region
sensor_eu = BigQuerySqlSensor(
    task_id='check_eu',
    sql='SELECT COUNT(*) > 0 FROM `project.eu_dataset.table`',
    conn_id='bigquery_default',
    location='EU',
)

# Specific region
sensor_regional = BigQuerySqlSensor(
    task_id='check_regional',
    sql='SELECT COUNT(*) > 0 FROM `project.dataset.table`',
    conn_id='bigquery_default',
    location='us-central1',
)
```

## BigQueryTableExistenceSensor

Use `BigQueryTableExistenceSensor` para aguardar a criação de uma tabela no BigQuery passando um objeto `Table`, uma string de 3 partes (`project.dataset.table`) ou `project_id`, `dataset_id` e `table_id`. Quando `table` é uma instância de `Table`, `gcp_conn_id` é herdado de `Table.conn_id` salvo sobrescrita explícita:

```python
from airsql import Table
from airsql.sensors import BigQueryTableExistenceSensor

wait_for_table = BigQueryTableExistenceSensor(
    task_id='wait_for_table',
    table=Table(
        conn_id='bigquery_default',
        table_name='analytics.user_events',
        project='my-project',
    ),
    deferrable=True,
)
```
