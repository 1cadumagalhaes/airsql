---
icon: lucide/radar
description: "SQL-based sensors for PostgreSQL and BigQuery: poll a condition until it passes, with retries instead of sleeps."
---

# Sensors Guide

AirSQL provides SQL-based sensors that extend Airflow's built-in sensors with additional retry logic for BigQuery and PostgreSQL databases.

## Overview

Sensors wait for a condition to be met before proceeding. AirSQL sensors execute SQL queries and succeed when the query returns truthy results.

## Available Sensors

| Sensor | Database | Description |
|--------|----------|-------------|
| [`PostgresSqlSensor`](postgres.md) | PostgreSQL | SQL sensor with retry-before-skip logic |
| [`BigQuerySqlSensor`](bigquery.md) | BigQuery | SQL sensor with `maximum_bytes_billed` and deferrable support |
| [`BigQueryTableExistenceSensor`](bigquery.md#table-existence-sensor) | BigQuery | Table existence sensor accepting `Table` or 3-part strings |

## Quick Example

```python
from airsql.sensors import PostgresSqlSensor

wait_for_data = PostgresSqlSensor(
    task_id='wait_for_data',
    sql="SELECT COUNT(*) > 0 FROM daily_data WHERE date = '{{ ds }}'",
    conn_id='postgres_default',
)
```

## Success Conditions

Sensors succeed when:

1. The query returns at least one row
2. All values in the returned row(s) are truthy (not 0, NULL, or FALSE)

Common SQL patterns:

```sql
SELECT COUNT(*) > 0 FROM table

SELECT COUNT(*) = 0 FROM table WHERE error_condition

SELECT EXISTS (SELECT 1 FROM table WHERE condition)

SELECT COUNT(*) >= threshold FROM table
```

## Retry Logic

`PostgresSqlSensor` and `BigQuerySqlSensor` share `RetryingSqlSensor` retry-before-skip semantics:

- `poke_retries` controls how many failed pokes are tolerated before raising `AirflowSkipException` (defaults to `retries` if set, otherwise `1`). Poke counts are stored in task-scoped XCom (`_airsql_poke_count:{task_id}`) so concurrent or repeated pokes remain isolated per task.
- `retries` configures standard Airflow task retries.
- `BigQuerySqlSensor` also supports `deferrable=True`, deferring query execution to `BigQueryInsertJobTrigger` and sleeping between failed pokes via `TimeDeltaTrigger` (`poke_interval`).

```python
from datetime import timedelta

sensor = PostgresSqlSensor(
    task_id='wait_with_retries',
    sql='SELECT COUNT(*) > 0 FROM late_arriving_data',
    conn_id='postgres_default',
    poke_retries=3,
    retries=2,
    poke_interval=60,
    retry_delay=timedelta(minutes=5),
)
```