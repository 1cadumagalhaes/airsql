---
description: "O PostgresSqlSensor consulta uma query até que ela retorne um valor verdadeiro, com retentativas e intervalo de verificação configuráveis."
---

# Sensor PostgreSQL

O `PostgresSqlSensor` executa consultas SQL no PostgreSQL e é concluído com sucesso quando os resultados são verdadeiros (truthy).

## Uso do Operador

```python
from airsql.sensors import PostgresSqlSensor

wait_for_data = PostgresSqlSensor(
    task_id='wait_for_processing',
    sql="SELECT COUNT(*) FROM processing_queue WHERE status = 'complete'",
    conn_id='postgres_default',
    retries=2,
)
```

### Parâmetros

| Parâmetro | Tipo | Obrigatório | Descrição |
|-----------|------|-------------|-----------|
| `task_id` | `str` | Sim | Identificador único da task |
| `sql` | `str` | Sim | Consulta SQL para verificar a condição |
| `conn_id` | `str` | Sim | ID da conexão PostgreSQL |
| `poke_retries` | `int` | Não | Tentativas por task antes de pular a execução (padrão: valor de `retries` ou `1`) |
| `retries` | `int` | Não | Número de retentativas do operador no Airflow |
| `poke_interval` | `int` | Não | Segundos entre verificações (padrão: `60`) |
| `timeout` | `int` | Não | Tempo máximo de espera em segundos |

## Exemplos

### Aguardar Contagem de Linhas

```python
wait_for_rows = PostgresSqlSensor(
    task_id='wait_for_min_rows',
    sql="""
        SELECT COUNT(*) >= 1000
        FROM daily_data
        WHERE date = '{{ ds }}'
    """,
    conn_id='postgres_default',
)
```

### Aguardar Task Pai

```python
wait_for_parent = PostgresSqlSensor(
    task_id='wait_for_upstream',
    sql="""
        SELECT EXISTS (
            SELECT 1 FROM job_status
            WHERE job_name = 'parent_job'
              AND status = 'success'
              AND run_date = '{{ ds }}'
        )
    """,
    conn_id='postgres_default',
    poke_interval=30,
)
```

### Aguardar Conclusão do Processamento

```python
wait_for_queue = PostgresSqlSensor(
    task_id='wait_for_queue_empty',
    sql='SELECT COUNT(*) = 0 FROM processing_queue',
    conn_id='postgres_default',
    retries=10,
    poke_interval=60,
)
```

### Verificação de Qualidade de Dados

```python
check_no_nulls = PostgresSqlSensor(
    task_id='check_no_nulls',
    sql="""
        SELECT COUNT(*) = 0
        FROM staging_data
        WHERE id IS NULL OR created_at IS NULL
    """,
    conn_id='postgres_default',
)
```

### Validação Complexa

```python
validate_data = PostgresSqlSensor(
    task_id='validate_data',
    sql="""
        SELECT
            COUNT(*) > 0
            AND COUNT(CASE WHEN user_id IS NULL THEN 1 END) = 0
            AND COUNT(CASE WHEN email IS NULL THEN 1 END) = 0
        FROM users
        WHERE created_at >= '{{ ds }}'
    """,
    conn_id='postgres_default',
    timeout=3600,
)
```

## Com Retentativas e Timeout

```python
from datetime import timedelta

sensor = PostgresSqlSensor(
    task_id='robust_wait',
    sql="SELECT processed = true FROM etl_status WHERE date = '{{ ds }}'",
    conn_id='postgres_default',
    retries=5,
    poke_interval=120,
    timeout=7200,
    retry_delay=timedelta(minutes=2),
)
```

## Integração na DAG

```python
from airflow.sdk import dag
from airsql.sensors import PostgresSqlSensor
from airsql import sql, Table


@dag(schedule='@daily')
def pipeline():

    wait_for_source = PostgresSqlSensor(
        task_id='wait_for_source',
        sql="SELECT COUNT(*) > 0 FROM raw_data WHERE date = '{{ ds }}'",
        conn_id='postgres_default',
    )

    @sql.query(
        output_table=Table(conn_id='postgres_conn', table_name='warehouse.processed')
    )
    def process():
        return "SELECT * FROM raw_data WHERE date = '{{ ds }}'"

    wait_for_source >> process()


pipeline()
```
