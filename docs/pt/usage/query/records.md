---
description: "@sql.records executa uma consulta SQL e retorna linhas como dicionários ou tuplas sem overhead do pandas."
---

# Retornar Registros

O decorator `@sql.records` e o `SQLRecordsOperator` executam consultas SQL e retornam as linhas como `list[dict[str, Any]]` (ou `list[tuple[Any, ...]]` com `as_dict=False`) sem construir um DataFrame do pandas.

## Uso com Operador

```python
from airsql.operators import SQLRecordsOperator

records_task = SQLRecordsOperator(
    task_id='get_active_users',
    sql='SELECT id, email FROM users WHERE active = true',
    source_conn='postgres_conn',
    as_dict=True,
)

rows = records_task.execute(context)
```

### Parâmetros

| Parâmetro | Tipo | Obrigatório | Descrição |
|-----------|------|-------------|-----------|
| `task_id` | `str` | Sim | Identificador único da task |
| `sql` | `str` | Sim | Consulta SQL a ser executada |
| `source_conn` | `str` | Sim | ID de conexão do banco de dados de origem |
| `as_dict` | `bool` | Não | Retorna linhas como `dict` em vez de `tuple` (padrão: `True`) |
| `source_table` | `Table \| Sequence[Table]` | Não | Tabela(s) de origem para `inlets` de Asset e linhagem |
| `location` | `str` | Não | Localização do job no BigQuery (resolução: `Table.location` / `location` → `extra.location` da conexão → `'us-central1'`) |
| `query_params` | `Mapping[str, Any]` | Não | Parâmetros vinculados passados para a consulta |
| `lock_timeout` | `int \| str` | Não | `lock_timeout` da sessão no PostgreSQL |
| `statement_timeout` | `int \| str` | Não | `statement_timeout` da sessão no PostgreSQL |
| `job_timeout_ms` | `int` | Não | Timeout do job no BigQuery em milissegundos |
| `priority` | `'INTERACTIVE' \| 'BATCH'` | Não | Prioridade do job de consulta no BigQuery |
| `maximum_bytes_billed` | `int` | Não | Limite máximo de bytes faturados no BigQuery |
| `dynamic_params` | `dict` | Não | Parâmetros para mapeamento dinâmico de tasks |

## Uso com Decorator

```python
from airsql import sql


@sql.records(source_conn='postgres_conn', as_dict=True)
def get_active_users():
    return 'SELECT id, email FROM users WHERE active = true'


records_task = get_active_users()
```

### Parâmetros

| Parâmetro | Tipo | Obrigatório | Descrição |
|-----------|------|-------------|-----------|
| `source_conn` | `str` | Não | ID de conexão do banco de dados de origem |
| `sql_file` | `str` | Não | Caminho para o arquivo SQL |
| `as_dict` | `bool` | Não | Retorna linhas como `dict` em vez de `tuple` (padrão: `True`) |
| `source_table` | `Table \| Sequence[Table]` | Não | Tabela(s) de origem para `inlets` de Asset e linhagem |
| `location` | `str` | Não | Localização do job no BigQuery (resolução: `Table.location` / `location` → `extra.location` da conexão → `'us-central1'`) |
| `query_params` | `Mapping[str, Any]` | Não | Parâmetros vinculados passados para a consulta |
| `**template_vars` | `Any` | Não | Variáveis passadas para o template Jinja |

## Exemplos

### Registros do BigQuery com Referência a Table

```python
from airsql import sql, Table


@sql.records(source_conn='bigquery_conn', location='EU')
def fetch_recent_events(events_table):
    return """
    SELECT id, event_type
    FROM {{ events_table }}
    WHERE DATE(event_time) = '{{ ds }}'
    """


task = fetch_recent_events(
    events_table=Table(
        conn_id='bigquery_conn',
        table_name='analytics.events',
        location='EU',
    )
)
```

## Notas Importantes

- Evita o custo de conversão para pandas/PyArrow em payloads leves da TaskFlow API
- Em conexões BigQuery, a localização é resolvida na ordem: `Table.location` / `location` → `extra.location` da conexão → `'us-central1'`
- **`template_fields`**: `sql`, `template_vars`, `query_params`
