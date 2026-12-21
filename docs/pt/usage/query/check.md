---
description: "@sql.check transforma uma condição SQL em um portão de qualidade de dados: a task falha quando a consulta indica."
---

# Verificações de Qualidade de Dados

O decorator `@sql.check` e o `SQLCheckOperator` executam verificações de qualidade de dados em SQL que passam se todos os valores retornados forem verdadeiros (*truthy*). Ambos compartilham a mesma definição lógica (`op.definition` / `op.inspect_static()`) e aceitam SQL inline, um objeto `File` ou `sql_file`, resolvido de forma preguiçosa (*lazy*) em tempo de execução da task.

## Uso com Operador

```python
from airsql.operators import SQLCheckOperator

check_task = SQLCheckOperator(
    task_id='check_no_nulls',
    sql='SELECT COUNT(*) = 0 FROM users WHERE id IS NULL',
    source_conn='postgres_conn',
    retries=2,
)

check_task.execute(context)
```

### Parâmetros

| Parâmetro | Tipo | Obrigatório | Descrição |
|-----------|------|-------------|-----------|
| `task_id` | `str` | Sim | Identificador único da task |
| `sql` | `str \| File` | Não | Consulta SQL de verificação ou referência `File`, lida de forma preguiçosa em tempo de execução (obrigatória a menos que `sql_file` seja informado) |
| `sql_file` | `str \| Path` | Não | Caminho para um arquivo SQL lido de forma preguiçosa em tempo de execução (alternativa a `sql`) |
| `source_conn` | `str` | Sim | ID de conexão do banco de dados |
| `retries` | `int` | Não | Número de tentativas (padrão: 1) |
| `conn_id` | `str` | Não | Parâmetro alternativo de conexão |
| `query_params` | `Mapping[str, Any]` | Não | Parâmetros vinculados encaminhados à execução da consulta |
| `location` | `str` | Não | Localização do job no BigQuery (resolução: `location` → `hook_params['location']` → `Table.location` de entrada correspondente → `extra.location` da conexão → `'us-central1'`) |
| `maximum_bytes_billed` | `int` | Não | Limite máximo de bytes faturados no BigQuery |
| `lock_timeout` | `int \| str` | Não | `lock_timeout` da sessão no PostgreSQL |
| `statement_timeout` | `int \| str` | Não | `statement_timeout` da sessão no PostgreSQL |
| `timeout_seconds` | `float` | Não | Timeout em segundos (número finito positivo); deriva o menor `statement_timeout` no PostgreSQL e `job_timeout_ms` no BigQuery, roteando checks do PostgreSQL pelo `PostgresBackend` |

## Uso com Decorator

```python
from airsql import sql


@sql.check(conn_id='postgres_conn')
def check_no_nulls():
    return 'SELECT COUNT(*) = 0 FROM users WHERE id IS NULL'


check_task = check_no_nulls()
```

Chamar a função decorada retorna um `XComArg` do Airflow encapsulando um `SQLCheckOperator` (use `.operator` para inspecionar o operador encapsulado). O corpo da função ou `sql_file` é avaliado uma vez por tentativa da task em tempo de execução, nunca durante o parsing da DAG; a função pode retornar uma string SQL ou um `airsql.File`.

### Parâmetros

| Parâmetro | Tipo | Obrigatório | Descrição |
|-----------|------|-------------|-----------|
| `conn_id` | `str` | Não | ID de conexão do banco de dados |
| `source_conn` | `str` | Não | Parâmetro alternativo de conexão |
| `sql_file` | `str` | Não | Caminho para um arquivo SQL lido de forma preguiçosa em tempo de execução |
| `query_params` | `Mapping[str, Any]` | Não | Parâmetros vinculados encaminhados à execução da consulta |
| `location` | `str` | Não | Localização do job no BigQuery (resolução: `location` → `Table.location` de entrada correspondente → `extra.location` da conexão → `'us-central1'`) |
| `maximum_bytes_billed` | `int` | Não | Limite máximo de bytes faturados no BigQuery |
| `lock_timeout` | `int \| str` | Não | `lock_timeout` da sessão no PostgreSQL |
| `statement_timeout` | `int \| str` | Não | `statement_timeout` da sessão no PostgreSQL |
| `timeout_seconds` | `float` | Não | Timeout em segundos (número finito positivo); deriva o menor `statement_timeout` no PostgreSQL e `job_timeout_ms` no BigQuery, roteando checks do PostgreSQL pelo `PostgresBackend` |
| `**template_vars` | `Any` | Não | Variáveis passadas para o template Jinja |

## Exemplos

### Verificação de Nulos

```python
@sql.check(conn_id='postgres_conn')
def test_no_null_ids():
    return 'SELECT COUNT(*) = 0 FROM users WHERE id IS NULL'
```

### Verificação de Contagem de Linhas

```python
@sql.check(conn_id='postgres_conn')
def test_has_data():
    return "SELECT COUNT(*) > 0 FROM daily_data WHERE date = '{{ ds }}'"
```

### Verificação de Faixa de Valores

```python
@sql.check(conn_id='bigquery_conn')
def test_value_range():
    return """
    SELECT COUNT(*) = 0 
    FROM metrics 
    WHERE value < 0 OR value > 1000
    """
```

### Verificação de Unicidade

```python
@sql.check(conn_id='postgres_conn')
def test_unique_emails():
    return """
    SELECT COUNT(*) = COUNT(DISTINCT email)
    FROM users
    """
```

### Verificação de Integridade Referencial

```python
@sql.check(conn_id='postgres_conn')
def test_foreign_keys():
    return """
    SELECT COUNT(*) = 0
    FROM orders o
    LEFT JOIN users u ON o.user_id = u.id
    WHERE u.id IS NULL
    """
```

### Múltiplas Verificações

```python
@sql.check(conn_id='postgres_conn')
def test_data_quality():
    return """
    SELECT 
        (SELECT COUNT(*) > 0 FROM users) as has_users,
        (SELECT COUNT(*) = 0 FROM users WHERE email IS NULL) as no_null_emails,
        (SELECT COUNT(*) = COUNT(DISTINCT email) FROM users) as unique_emails
    """
```

### Usando Referências a Tabelas

```python
from airsql import sql, Table


@sql.check(conn_id='postgres_conn')
def test_table_quality(table):
    return f"""
    SELECT COUNT(*) = 0 
    FROM {{ table }} 
    WHERE id IS NULL OR created_at IS NULL
    """


check = test_table_quality(
    table=Table(conn_id='postgres_conn', table_name='public.orders')
)
```

### Usando Arquivos SQL

```python
@sql.check(conn_id='postgres_conn', sql_file='checks/daily_quality_check.sql')
def daily_quality_check(date_param):
    pass
```

### Com Variáveis de Template

```python
@sql.check(conn_id='bigquery_conn', min_rows=1000)
def test_min_rows(date_filter):
    return """
    SELECT COUNT(*) >= {{ min_rows }}
    FROM events
    WHERE DATE(event_time) = '{{ date_filter }}'
    """
```

## Compatibilidade com Testes dbt

As verificações do AirSQL são compatíveis com padrões de teste do dbt:

### Teste Not Null

```python
@sql.check(conn_id='postgres_conn')
def test_id_not_null(table):
    return 'SELECT COUNT(*) = 0 FROM {{ table }} WHERE id IS NULL'
```

### Teste Unique

```python
@sql.check(conn_id='postgres_conn')
def test_id_unique(table):
    return 'SELECT COUNT(*) = COUNT(DISTINCT id) FROM {{ table }}'
```

### Teste Accepted Values

```python
@sql.check(conn_id='postgres_conn')
def test_status_values(table):
    return """
    SELECT COUNT(*) = 0 
    FROM {{ table }} 
    WHERE status NOT IN ('active', 'inactive', 'pending')
    """
```

## Comportamento

A verificação passa quando:
1. A consulta retorna pelo menos uma linha
2. Todos os valores na(s) linha(s) retornada(s) são verdadeiros (*truthy* — avaliam como `True` em Python)

A verificação falha quando:
1. A consulta não retorna nenhuma linha
2. Qualquer valor na(s) linha(s) retornada(s) é falso (`0`, `NULL`, `FALSE`, string vazia)

## Backends Airflow 3 e Campos de Template

- **BigQuery (`google_cloud_platform`)**: `SQLCheckOperator` e `@sql.check` suportam nativamente conexões `google_cloud_platform` do BigQuery no Airflow 3 sem chamar `get_pandas_df`, encaminhando `location`, `query_params` e `maximum_bytes_billed`. A localização do BigQuery é resolvida na ordem: `location` → `hook_params['location']` → `Table.location` de entrada correspondente (de `source_table` ou de argumentos de tabela) → `extra.location` da conexão do Airflow → `'us-central1'`; localizações conflitantes entre tabelas de entrada emitem aviso e caem para a conexão/padrão.
- **PostgreSQL**: Suporta `lock_timeout`, `statement_timeout` e `timeout_seconds` (número finito positivo) por sessão de verificação; quando qualquer um desses timeouts é informado, a execução é roteada pelo `PostgresBackend` usando o menor timeout efetivo entre `timeout_seconds` e `statement_timeout`.
- **`template_fields`**: `sql`, `conn_id`, `database`, `hook_params`, `parameters`, `template_vars`, `query_params`.

## Reutilizando `@sql.check` em Substituições em Staging

Você pode reutilizar qualquer função decorada com `@sql.check` — **sem invocá-la** (passe a referência `meu_check`, não `meu_check()`) — diretamente em `@sql.replace` ou `SQLReplaceOperator`:

- **`@sql.replace(..., checks=[meu_check])`**: executa o check na fase **pré-publicação** contra a tabela candidata isolada antes de promover os dados para a tabela de destino. Referências ao destino (ou `{{ table }}` / `{{ source_table }}` / `{{ candidate }}`) são redirecionadas para a candidata.
- **`@sql.replace(..., post_publish_checks=[meu_check])`**: executa o check explicitamente na fase **pós-publicação** após a promoção, contra a tabela viva de destino.

Você também pode usar os helpers `pre_publish_check` e `post_publish_check` de `airsql.staging` para fixar a fase de um check; misturar fases entre `checks` e `post_publish_checks` lança `ValueError`. Essa integração reutiliza `@sql.check` sem adicionar nenhum novo decorator `@sql.*` (o total permanece em 17 decorators). Veja todos os detalhes em [`replace.md`](replace.md).

## Retries

Adicione lógica de retry para falhas transitórias passando kwargs do Airflow para `@sql.check(...)`:

```python
from datetime import timedelta


@sql.check(
    conn_id='postgres_conn',
    retries=3,
    retry_delay=timedelta(minutes=5),
)
def check_with_retry():
    return 'SELECT COUNT(*) > 0 FROM late_arriving_data'


check_task = check_with_retry()
```

Você também pode sobrescrever kwargs da task por chamada com `.override(...)`, por exemplo `check_with_retry.override(retries=3, retry_delay=timedelta(minutes=5))()`. Como a função decorada retorna um `XComArg`, use `check_task.operator` (em vez de mutar atributos) quando precisar inspecionar ou ajustar o operador encapsulado.

## Operações Relacionadas

- Sensors para monitorar disponibilidade de dados: [Guia de Sensors](../sensors/index.md)
