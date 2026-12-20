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
| `conn_id` | `str` | Não | ID da conexão PostgreSQL (padrão: `'postgres_default'`) |
| `poke_retries` | `int` | Não | Pokes com falha antes de pular com `AirflowSkipException` (padrão: `retries` ou `1`, rastreado via XCom com escopo da task) |
| `retries` | `int` | Não | Número de retentativas do operador no Airflow |
| `poke_interval` | `int` | Não | Segundos entre verificações (padrão: `60`) |
| `timeout` | `int` | Não | Tempo máximo de espera em segundos |
| `mode` | `str` | Não | Modo de execução do sensor: `'poke'` ou `'reschedule'` (padrão: `'poke'`) |
| `deferrable` | `bool` | Não | Polling assíncrono não bloqueante (opt-in) via `PostgresSqlSensorTrigger` (padrão: `False`, mesmo que `operators.default_deferrable` do Airflow esteja habilitado) |
| `soft_fail` | `bool` | Não | Pula com `AirflowSkipException` no timeout do sensor em vez de falhar com `AirflowSensorTimeout` |
| `parameters` | `dict \| list \| tuple \| None` | Não | Parâmetros da consulta SQL; devem ser serializáveis em JSON para `deferrable=True` |
| `hook_params` | `dict \| None` | Não | Parâmetros extras repassados ao `PostgresHook` / lookup da conexão (`database`/`schema` e `options` no modo deferrable); devem ser serializáveis em JSON para `deferrable=True` |
| `fail_on_empty` | `bool` | Não | Lança um erro quando a consulta não retorna linhas em vez de tratar o resultado como falso (falsy) |

## Escolha do Modo de Execução

| Modo | Uso de slot do worker | Triggerer necessário | Recursos suportados | Comportamento de retry e timeout | Semântica de transação / sessão |
|------|-----------------------|----------------------|---------------------|----------------------------------|---------------------------------|
| `mode='poke'` (padrão) | Ocupa um slot do worker durante toda a espera | Não | Todas as opções de `SqlSensor`, callables customizados e sobrescritas de subclasse | `poke_retries` rastreado via XCom com escopo da task; timeout lança `AirflowSensorTimeout` (ou pula com `soft_fail=True`) | Nova verificação a cada poke; o estado da sessão não é garantido entre verificações |
| `mode='reschedule'` | Libera o slot do worker entre pokes | Não | Todas as opções de `SqlSensor`, callables customizados e sobrescritas de subclasse | `poke_retries` e deadline persistidos em XCom com escopo da task entre reagendamentos; timeout lança `AirflowSensorTimeout` (ou pula com `soft_fail=True`) | Nova conexão a cada reagendamento; transações e sessões nunca atravessam reagendamentos |
| `deferrable=True` | Libera o slot do worker até o trigger concluir | Sim | Polling SQL principal com `parameters`/`hook_params` serializáveis em JSON e `selector` padrão; opções não suportadas fazem fallback para `self.mode` | `poke_retries` e deadline em UTC persistidos em XCom (`deadline_iso`); reinicializações do Triggerer não resetam o timeout; `TimeoutError` de rede antes do deadline é reportado como erro preservando as retentativas da task | Cada poll abre uma `psycopg.AsyncConnection` de curta duração, faz rollback e fecha imediatamente |

## Modo Reschedule (`mode='reschedule'`)

Use `mode='reschedule'` quando você quiser liberar slots do worker entre verificações sem executar um Triggerer:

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

A contagem de pokes com falha é persistida em XCom com escopo da task entre reagendamentos de workers (`_airsql_poke_count:{task_id}:try_{try_number}`), isolada por `task_id`, `map_index` e `try_number`.

## Modo Deferrable Não Bloqueante (`deferrable=True`)

Habilite `deferrable=True` para executar o polling dentro do Triggerer do Airflow usando conexões PostgreSQL assíncronas não bloqueantes em vez de ocupar um slot do worker. Combinar `mode='reschedule'` com `deferrable=True` garante que qualquer fallback automático também libere slots do worker entre verificações:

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

### Requisitos

- `airsql[postgres]` instalado (`psycopg[binary,pool]>=3.3.0`, `apache-airflow-providers-postgres>=6.5.4`)
- Um Triggerer do Airflow ativo
- Suporte a `BaseHook.aget_connection` do Airflow 3
- `psycopg.AsyncConnection` no event loop do triggerer (nenhum SQL bloqueante é executado no event loop)

### Segurança de Conexão

- Credenciais e extras de conexão são resolvidos no momento do poll dentro do triggerer via `BaseHook.aget_connection`. Quando a autenticação IAM (`extra['iam']`) está habilitada, a geração de token via `PostgresHook.get_iam_token` é delegada para uma thread de trabalho (`asyncio.to_thread`).
- `PostgresSqlSensorTrigger.serialize()` armazena apenas a configuração da consulta (`sql`, `conn_id`, `poke_interval`, `parameters`, `hook_params`, `fail_on_empty`, `deadline_iso`, `max_checks`) e **nunca** armazena senhas, URIs, DSNs, tokens IAM ou segredos de `extra`.
- Opções de SSL/TLS e de conexão vindas dos extras da conexão (`sslmode`, `sslrootcert`, `sslcert`, `sslkey`, `sslpassword`, `channel_binding`, `connect_timeout`, etc.) são repassadas para `psycopg.AsyncConnection.connect`. Extras exclusivos do hook (como `iam`, `cursor`, `autocommit`, `sqlalchemy_scheme` e `row_factory`) são excluídos.
- Os valores de `password`, `extra['password']` e `extra['sslpassword']` são redigidos como `'***'` nos logs de erro e eventos do trigger. Os logs de erro do trigger também omitem tracebacks para evitar vazamento de segredos em stack traces.

### Binding de Parâmetros

`PostgresSqlSensorTrigger` usa binding de parâmetros no servidor do `psycopg` v3 em vez do binding legado no cliente do psycopg2. Os placeholders SQL no modo deferrable devem ser parâmetros de valor válidos do PostgreSQL (`%s` ou `%(name)s` em posições de valor, não identificadores SQL).

### Reinicializações do Trigger e Deadlines

O deadline absoluto em UTC é persistido em XCom (`_airsql_sensor_deadline:{task_id}:try_{try_number}`) e serializado nos kwargs do trigger como `deadline_iso`, de modo que reinicializações do Triggerer **não** resetam o timeout do sensor.

- Se um `TimeoutError` de rede ocorrer *antes* do deadline, o trigger reporta um evento de erro para que as retentativas da task permaneçam intactas em vez de tratá-lo como timeout do sensor.
- Quando o deadline é atingido, o trigger emite um evento de timeout; `execute_complete` lança `AirflowSkipException` quando `soft_fail=True` e `AirflowSensorTimeout` caso contrário.

## Limites de Sessão e Transação

Cada verificação abre uma conexão de curta duração (`autocommit=False`), executa a consulta, faz rollback (nunca commit) e fecha imediatamente (tentando `cancel_safe()` primeiro no cancelamento da task). Transações ativas, `CREATE TEMP TABLE`, variáveis `SET` de sessão e advisory locks **não** migram entre workers ou polls do triggerer.

## Fallbacks Automáticos

Quando `deferrable=True` é definido com uma opção que o triggerer não consegue reproduzir, o `PostgresSqlSensor` registra um aviso e faz fallback para `self.mode` (`BaseSensorOperator.execute`):

- Callable `success`, callable `failure` ou callable `selector` customizado (o padrão `operator.itemgetter(0)` continua usando defer)
- Subclasse que sobrescreve `poke` ou `_get_hook`
- `silent_fail=True`, `never_fail=True` ou `exponential_backoff=True`
- `parameters` ou `hook_params` não serializáveis em JSON

Defina `mode='reschedule', deferrable=True` quando houver chance de fallback para que o sensor continue liberando slots do worker entre verificações.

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
