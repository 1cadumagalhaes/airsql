---
icon: lucide/radar
description: "Sensors baseados em SQL para PostgreSQL e BigQuery: consulte uma condição até que ela seja atendida, com retentativas em vez de sleeps."
---

# Guia de Sensors

O AirSQL fornece sensors baseados em SQL que estendem os sensors nativos do Airflow com lógica adicional de retentativas para bancos de dados BigQuery e PostgreSQL.

## Visão Geral

Sensors aguardam que uma condição seja atendida antes de prosseguir. Os sensors do AirSQL executam consultas SQL e são concluídos com sucesso quando a consulta retorna resultados verdadeiros (truthy).

## Sensors Disponíveis

| Sensor | Banco de Dados | Descrição |
|--------|----------------|-----------|
| [`PostgresSqlSensor`](postgres.md) | PostgreSQL | Sensor SQL com lógica de retentativas |
| [`BigQuerySqlSensor`](bigquery.md) | BigQuery | Sensor SQL para tabelas do BigQuery |
| [`BigQueryTableExistenceSensor`](bigquery.md#bigquerytableexistencesensor) | BigQuery | Verifica existência de tabela usando `Table` ou referência de 3 partes |

## Exemplo Rápido

```python
from airsql.sensors import PostgresSqlSensor

wait_for_data = PostgresSqlSensor(
    task_id='wait_for_data',
    sql="SELECT COUNT(*) > 0 FROM daily_data WHERE date = '{{ ds }}'",
    conn_id='postgres_default',
)
```

## Condições de Sucesso

Os sensors são concluídos com sucesso quando:

1. A consulta retorna pelo menos uma linha
2. Todos os valores na(s) linha(s) retornada(s) são verdadeiros (não são `0`, `NULL` ou `FALSE`)

Padrões comuns de SQL:

```sql
SELECT COUNT(*) > 0 FROM table

SELECT COUNT(*) = 0 FROM table WHERE error_condition

SELECT EXISTS (SELECT 1 FROM table WHERE condition)

SELECT COUNT(*) >= threshold FROM table
```

## Lógica de Retentativas

Ambos os sensors SQL incluem lógica integrada de retentativas com escopo por task (`poke_retries`, rastreado por `task_id` via XCom) que pula a execução (`AirflowSkipException`) após esgotar as tentativas:

```python
from datetime import timedelta

sensor = PostgresSqlSensor(
    task_id='wait_with_retries',
    sql='SELECT COUNT(*) > 0 FROM late_arriving_data',
    conn_id='postgres_default',
    poke_retries=3,
    poke_interval=60,
    retry_delay=timedelta(minutes=5),
)
```
