---
description: "@sql.dataframe executa uma consulta e entrega um DataFrame pandas para a próxima task da DAG."
---

# Retornar DataFrame

O decorator `@sql.dataframe` e o `SQLDataFrameOperator` executam consultas SQL e retornam os resultados como um DataFrame pandas.

## Uso com Operador

```python
from airsql.operators import SQLDataFrameOperator

df_task = SQLDataFrameOperator(
    task_id='get_active_users',
    sql='SELECT * FROM users WHERE active = true',
    source_conn='postgres_conn',
)

df_task.execute(context)
```

O decorator e o operador direto compartilham a mesma definição lógica (`op.definition` / `op.inspect_static()`); o `SQLDataFrameOperator` também aceita `sql_file=...` ou `sql=File(...)`, lidos de forma preguiçosa (*lazy*) em tempo de execução da task.

### Parâmetros

| Parâmetro | Tipo | Obrigatório | Descrição |
|-----------|------|-------------|-----------|
| `task_id` | `str` | Sim | Identificador único da task |
| `sql` | `str \| File` | Não | Consulta SQL a ser executada ou referência `File` lida de forma preguiçosa em tempo de execução (obrigatória a menos que `sql_file` seja informado) |
| `sql_file` | `str \| Path` | Não | Caminho para um arquivo SQL lido de forma preguiçosa em tempo de execução (alternativa a `sql`) |
| `source_conn` | `str` | Sim | ID de conexão do banco de dados de origem |
| `location` | `str` | Não | Localização do job no BigQuery (resolução: `location` → `Table.location` de entrada correspondente → `extra.location` da conexão → `'us-central1'`) |
| `query_params` | `Mapping[str, Any]` | Não | Parâmetros vinculados passados para a consulta |
| `dynamic_params` | `dict` | Não | Parâmetros para mapeamento dinâmico de tasks |

## Uso com Decorator

```python
from airsql import sql


@sql.dataframe(source_conn='postgres_conn')
def get_active_users():
    return 'SELECT * FROM users WHERE active = true'


df_task = get_active_users()
```

Chamar a função decorada retorna um `XComArg` do Airflow encapsulando um `SQLDataFrameOperator`. O corpo da função ou `sql_file` é avaliado uma vez por tentativa da task em tempo de execução, nunca durante o parsing da DAG; a função pode retornar uma string SQL ou um `airsql.File`.

### Parâmetros

| Parâmetro | Tipo | Obrigatório | Descrição |
|-----------|------|-------------|-----------|
| `source_conn` | `str` | Não | ID de conexão para consultas simples |
| `sql_file` | `str` | Não | Caminho para um arquivo SQL lido de forma preguiçosa em tempo de execução |
| `location` | `str` | Não | Localização do job no BigQuery (resolução: `location` → `Table.location` de entrada correspondente → `extra.location` da conexão → `'us-central1'`) |
| `query_params` | `Mapping[str, Any]` | Não | Parâmetros vinculados passados para a consulta |
| `**template_vars` | `Any` | Não | Variáveis passadas para o template Jinja |

## Exemplos

### Consulta Básica de DataFrame

```python
from airsql import sql


@sql.dataframe(source_conn='postgres_conn')
def get_active_users():
    return 'SELECT * FROM users WHERE active = true'


# Uso na DAG
with DAG('example_dag', ...) as dag:
    df_task = get_active_users()
```

### Consulta com Referências a Tabelas

```python
from airsql import sql, Table


@sql.dataframe
def analyze_user_behavior(users_table, events_table):
    return """
    SELECT 
        u.id,
        u.name,
        COUNT(e.event_id) as event_count
    FROM {{ users_table }} u
    LEFT JOIN {{ events_table }} e ON u.id = e.user_id
    GROUP BY u.id, u.name
    """


# Uso com tabelas de bancos de dados diferentes
analysis = analyze_user_behavior(
    users_table=Table(conn_id='postgres_conn', table_name='public.users'),
    events_table=Table(conn_id='bigquery_conn', table_name='analytics.user_events'),
)
```

### Usando Arquivos SQL

```python
@sql.dataframe(source_conn='postgres_conn', sql_file='queries/complex_analysis.sql')
def complex_analysis(start_date, end_date):
    pass
```

### Uso na TaskFlow API

```python
from airflow.sdk import dag, task
from airsql import sql


@dag(schedule='@daily')
def my_dag():

    @sql.dataframe(source_conn='postgres_conn')
    def extract_users():
        return "SELECT * FROM users WHERE created_at >= '{{ ds }}'"

    @task
    def process_users(df):
        return df.groupby('region').size().to_dict()

    @task
    def save_results(results):
        print(f'Users by region: {results}')

    users_df = extract_users()
    processed = process_users(users_df)
    save_results(processed)


my_dag()
```

### Consultas Entre Bancos de Dados

```python
@sql.dataframe
def compare_databases(source_a, source_b):
    return """
    WITH a_data AS (
        SELECT 'source_a' as source, COUNT(*) as count FROM {{ source_a }}
    ),
    b_data AS (
        SELECT 'source_b' as source, COUNT(*) as count FROM {{ source_b }}
    )
    SELECT * FROM a_data
    UNION ALL
    SELECT * FROM b_data
    """


result = compare_databases(
    source_a=Table(conn_id='postgres_prod', table_name='public.orders'),
    source_b=Table(conn_id='postgres_staging', table_name='public.orders'),
)
```

## Retorno

`@sql.dataframe` retorna um `XComArg` do Airflow encapsulando o `SQLDataFrameOperator`, que produz um `pandas.DataFrame` contendo os resultados da consulta em tempo de execução.

## Notas Importantes

- O parâmetro `source_conn` é obrigatório para consultas sem parâmetros de tabela
- Ao usar parâmetros de tabela, a conexão é inferida a partir das referências `Table`
- Em conexões BigQuery, a localização é resolvida na ordem: `location` explícito → `Table.location` de entrada correspondente (de `source_table` ou de argumentos de tabela; localizações conflitantes emitem aviso e caem para o padrão) → `extra.location` da conexão do Airflow → `'us-central1'`
- O `SQLDataFrameOperator` suporta `sql_file` e `sql=File(...)` com resolução preguiçosa em tempo de execução; `inspect_static()` reporta `sql_status='file'` antes da execução
- O DataFrame usa PyArrow como backend de tipos (`dtype backend`) para melhor desempenho
- Os resultados não são cacheados; cada execução roda a consulta novamente
