---
description: "PostgresSqlSensor polls a query until it returns a truthy value, with configurable retries and poke interval."
---

# PostgreSQL Sensor

The `PostgresSqlSensor` executes SQL queries against PostgreSQL and succeeds when results are truthy.

## Operator Usage

```python
from airsql.sensors import PostgresSqlSensor

wait_for_data = PostgresSqlSensor(
    task_id='wait_for_processing',
    sql="SELECT COUNT(*) FROM processing_queue WHERE status = 'complete'",
    conn_id='postgres_default',
    retries=2,
)
```

### Parameters

| Parameter | Type | Required | Description |
|-----------|------|----------|-------------|
| `task_id` | `str` | Yes | Unique task identifier |
| `sql` | `str` | Yes | SQL query to check condition |
| `conn_id` | `str` | No | PostgreSQL connection ID (default: `'postgres_default'`) |
| `poke_retries` | `int` | No | Failed pokes before skipping with `AirflowSkipException` (defaults to `retries` or `1`, tracked via task-scoped XCom) |
| `retries` | `int` | No | Airflow task retries |
| `poke_interval` | `int` | No | Seconds between checks (default: 60) |
| `timeout` | `int` | No | Maximum seconds to wait |
| `mode` | `str` | No | Sensor execution mode: `'poke'` or `'reschedule'` (default: `'poke'`) |
| `deferrable` | `bool` | No | Opt-in non-blocking polling via `PostgresSqlSensorTrigger` (default: `False`, even if Airflow's `operators.default_deferrable` is enabled) |
| `soft_fail` | `bool` | No | Skip with `AirflowSkipException` on sensor timeout instead of failing with `AirflowSensorTimeout` |
| `parameters` | `dict \| list \| tuple \| None` | No | SQL query parameters; must be JSON-serializable for `deferrable=True` |
| `hook_params` | `dict \| None` | No | Extra parameters forwarded to `PostgresHook` / connection lookup (`database`/`schema` and `options` in deferrable mode); must be JSON-serializable for `deferrable=True` |
| `fail_on_empty` | `bool` | No | Raise an error when the query returns no rows instead of treating the result as falsy |

## Choosing an Execution Mode

| Mode | Worker slot usage | Triggerer required | Supported features | Retry and timeout behavior | Transaction / session semantics |
|------|-------------------|--------------------|--------------------|----------------------------|---------------------------------|
| `mode='poke'` (default) | Occupies a worker slot for the full wait | No | All `SqlSensor` options, custom callables, and subclass overrides | `poke_retries` tracked via task-scoped XCom; timeout raises `AirflowSensorTimeout` (or skips with `soft_fail=True`) | Fresh check per poke; session state is not guaranteed across checks |
| `mode='reschedule'` | Releases the worker slot between pokes | No | All `SqlSensor` options, custom callables, and subclass overrides | `poke_retries` and deadline persisted in task-scoped XCom across reschedules; timeout raises `AirflowSensorTimeout` (or skips with `soft_fail=True`) | Fresh connection per reschedule; transactions and sessions never span reschedules |
| `deferrable=True` | Releases the worker slot until the trigger completes | Yes | Core SQL polling with JSON-serializable `parameters`/`hook_params` and default `selector`; unsupported options fall back to `self.mode` | `poke_retries` and UTC deadline persisted in XCom (`deadline_iso`); Triggerer restarts do not reset timeout; pre-deadline network `TimeoutError` surfaces as an error preserving task retries | Each poll opens a short-lived `psycopg.AsyncConnection`, rolls back, and closes immediately |

## Reschedule Mode (`mode='reschedule'`)

Use `mode='reschedule'` when you want to free worker slots between checks without running a Triggerer:

```python
from airsql.sensors import PostgresSqlSensor

wait_for_data = PostgresSqlSensor(
    task_id='wait_for_processing',
    sql="SELECT COUNT(*) > 0 FROM processing_queue WHERE status = 'complete'",
    conn_id='postgres_default',
    mode='reschedule',
    poke_retries=5,
    poke_interval=60,
    timeout=3600,
)
```

Failed poke counts are persisted in task-scoped XCom across worker reschedules (`_airsql_poke_count:{task_id}:try_{try_number}`), isolated by `task_id`, `map_index`, and `try_number`.

## Non-Blocking Deferrable Mode (`deferrable=True`)

Enable `deferrable=True` to run polling inside the Airflow Triggerer using non-blocking async PostgreSQL connections instead of occupying a worker slot. Combining `mode='reschedule'` with `deferrable=True` ensures that any automatic fallback also releases worker slots between checks:

```python
from airsql.sensors import PostgresSqlSensor

wait_for_data = PostgresSqlSensor(
    task_id='wait_for_processing',
    sql='SELECT COUNT(*) > 0 FROM processing_queue WHERE status = %(status)s',
    conn_id='postgres_default',
    parameters={'status': 'complete'},
    mode='reschedule',
    deferrable=True,
    poke_retries=5,
    poke_interval=60,
    timeout=3600,
)
```

### Requirements

- `airsql[postgres]` installed (`psycopg[binary,pool]>=3.3.0`, `apache-airflow-providers-postgres>=6.5.4`)
- A running Airflow Triggerer
- Airflow 3 `BaseHook.aget_connection` support
- `psycopg.AsyncConnection` on the triggerer event loop (no blocking SQL executes on the event loop)

### Connection Security

- Credentials and connection extras are resolved at poll time inside the triggerer via `BaseHook.aget_connection`. When IAM authentication (`extra['iam']`) is enabled, token generation via `PostgresHook.get_iam_token` is offloaded to a worker thread (`asyncio.to_thread`).
- `PostgresSqlSensorTrigger.serialize()` stores only query configuration (`sql`, `conn_id`, `poke_interval`, `parameters`, `hook_params`, `fail_on_empty`, `deadline_iso`, `max_checks`) and **never** stores passwords, URIs, DSNs, IAM tokens, or `extra` secrets.
- SSL/TLS and connection options from connection extras (`sslmode`, `sslrootcert`, `sslcert`, `sslkey`, `sslpassword`, `channel_binding`, `connect_timeout`, etc.) are forwarded to `psycopg.AsyncConnection.connect`. Hook-only extras (such as `iam`, `cursor`, `autocommit`, `sqlalchemy_scheme`, and `row_factory`) are excluded.
- `password`, `extra['password']`, and `extra['sslpassword']` values are redacted as `'***'` from trigger error logs and events. Trigger error logs also omit tracebacks so secrets are not leaked through stack traces.

### Parameter Binding

`PostgresSqlSensorTrigger` uses `psycopg` v3 server-side parameter binding rather than legacy psycopg2 client-side binding. SQL placeholders in deferrable mode must be valid PostgreSQL value parameters (`%s` or `%(name)s` in value positions, not SQL identifiers).

### Trigger Restarts and Deadlines

The absolute UTC deadline is persisted in XCom (`_airsql_sensor_deadline:{task_id}:try_{try_number}`) and serialized into trigger kwargs as `deadline_iso`, so Triggerer restarts do **not** reset the sensor timeout.

- If a network `TimeoutError` occurs *before* the deadline, the trigger reports an error event so task retries remain intact rather than treating it as a sensor timeout.
- Once the deadline is reached, the trigger emits a timeout event; `execute_complete` raises `AirflowSkipException` when `soft_fail=True` and `AirflowSensorTimeout` otherwise.

## Session and Transaction Boundaries

Each check opens a short-lived connection (`autocommit=False`), executes the query, rolls it back (never commits), and closes it immediately (attempting `cancel_safe()` first on task cancellation). Active transactions, `CREATE TEMP TABLE`, session `SET` variables, and advisory locks do **not** migrate between workers or triggerer polls.

## Automatic Fallbacks

When `deferrable=True` is set with an option the triggerer cannot reproduce, `PostgresSqlSensor` logs a warning and falls back to `self.mode` (`BaseSensorOperator.execute`):

- `success` callable, `failure` callable, or custom `selector` callable (the default `operator.itemgetter(0)` still defers)
- Subclass overriding `poke` or `_get_hook`
- `silent_fail=True`, `never_fail=True`, or `exponential_backoff=True`
- Non-JSON-serializable `parameters` or `hook_params`

Set `mode='reschedule', deferrable=True` when fallbacks might trigger so the sensor still frees worker slots between checks.

## Examples

### Wait for Row Count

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

### Wait for Parent Task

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

### Wait for Processing Completion

```python
wait_for_queue = PostgresSqlSensor(
    task_id='wait_for_queue_empty',
    sql='SELECT COUNT(*) = 0 FROM processing_queue',
    conn_id='postgres_default',
    retries=10,
    poke_interval=60,
)
```

### Data Quality Check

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

### Complex Validation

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

## With Retries and Timeout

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

## Integration in DAG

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
        output_table=Table(conn_id='postgres_conn', table_name='warehouse.processed'),
        source_conn='postgres_conn',
    )
    def process():
        return "SELECT * FROM raw_data WHERE date = '{{ ds }}'"

    wait_for_source >> process()


pipeline()
```
