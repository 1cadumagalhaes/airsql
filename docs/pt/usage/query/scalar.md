---
description: "@sql.scalar executa uma consulta SQL e retorna um único valor escalar sem overhead do pandas."
---

# Retornar Escalar

O decorator `@sql.scalar` e o `SQLScalarOperator` executam consultas SQL e retornam a primeira coluna da primeira linha (ou `None` se não houver linhas) sem construir um DataFrame do pandas.

## Uso com Operador

```python
from airsql.operators import SQLScalarOperator

scalar_task = SQLScalarOperator(
    task_id='count_active_users',
    sql='SELECT COUNT(*) FROM users WHERE active = true',
    source_conn='postgres_conn',
)

total = scalar_task.execute(context)
```

### Parâmetros

| Parâmetro | Tipo | Obrigatório | Descrição |
|-----------|------|-------------|-----------|
| `task_id` | `str` | Sim | Identificador único da task |
| `sql` | `str` | Sim | Consulta SQL a ser executada |
| `source_conn` | `str` | Sim | ID de conexão do banco de dados de origem |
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


@sql.scalar(source_conn='bigquery_conn', location='US')
def max_event_date():
    return 'SELECT MAX(event_date) FROM analytics.events'


scalar_task = max_event_date()
```

### Parâmetros

| Parâmetro | Tipo | Obrigatório | Descrição |
|-----------|------|-------------|-----------|
| `source_conn` | `str` | Não | ID de conexão do banco de dados de origem |
| `sql_file` | `str` | Não | Caminho para o arquivo SQL |
| `source_table` | `Table \| Sequence[Table]` | Não | Tabela(s) de origem para `inlets` de Asset e linhagem |
| `location` | `str` | Não | Localização do job no BigQuery (resolução: `Table.location` / `location` → `extra.location` da conexão → `'us-central1'`) |
| `query_params` | `Mapping[str, Any]` | Não | Parâmetros vinculados passados para a consulta |
| `**template_vars` | `Any` | Não | Variáveis passadas para o template Jinja |

## Exemplos

### Consulta Parametrizada de Watermark

```python
from airsql import sql, Table


@sql.scalar(
    source_conn='bigquery_conn',
    query_params={'env': 'prod'},
)
def latest_watermark(events_table):
    return """
    SELECT MAX(updated_at)
    FROM {{ events_table }}
    WHERE env = @env
    """


task = latest_watermark(
    events_table=Table(
        conn_id='bigquery_conn',
        table_name='analytics.events',
        location='EU',
    )
)
```

## Notas Importantes

- Retorna `None` quando a consulta retorna um conjunto vazio de resultados
- Em conexões BigQuery, a localização é resolvida na ordem: `Table.location` / `location` → `extra.location` da conexão → `'us-central1'`
- **`template_fields`**: `sql`, `template_vars`, `query_params`
