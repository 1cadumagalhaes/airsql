---
description: "@sql.replace troca o conteúdo da tabela de destino em uma única etapa, mantendo o schema que você já tem."
---

# Substituir Tabela

O decorator `@sql.replace` e o `SQLReplaceOperator` executam SQL e substituem completamente o conteúdo da tabela de destino.

## Uso com Operador

```python
from airsql.operators import SQLReplaceOperator
from airsql import Table

replace_task = SQLReplaceOperator(
    task_id='refresh_daily_report',
    sql='SELECT DATE(created_at) as date, COUNT(*) as total FROM orders GROUP BY 1',
    output_table=Table(conn_id='postgres_conn', table_name='reports.daily_summary'),
    source_conn='postgres_conn',
)

replace_task.execute(context)
```

### Parâmetros

| Parâmetro | Tipo | Obrigatório | Descrição |
|-----------|------|-------------|-----------|
| `task_id` | `str` | Sim | Identificador único da task |
| `sql` | `str` | Sim | Consulta SQL a ser executada |
| `output_table` | `Table` | Sim | Referência da tabela de destino |
| `source_conn` | `str` | Sim | ID de conexão do banco de dados de origem |
| `dry_run` | `bool` | Não | Se True, simula sem gravar |
| `dynamic_params` | `dict` | Não | Parâmetros para mapeamento dinâmico de tasks |

## Uso com Decorator

```python
from airsql import sql, Table


@sql.replace(
    output_table=Table(conn_id='postgres_conn', table_name='reports.daily_summary'),
    source_conn='postgres_conn',
)
def refresh_daily_report():
    return """
    SELECT DATE(created_at) as date, COUNT(*) as total
    FROM orders
    GROUP BY DATE(created_at)
    """


report_task = refresh_daily_report()
```

## Exemplos

### Atualização de Cache

```python
@sql.replace(
    output_table=Table(conn_id='postgres_conn', table_name='cache.active_users_cache'),
    source_conn='postgres_conn',
)
def refresh_user_cache():
    return """
    SELECT id, name, email, last_login
    FROM users 
    WHERE last_login > CURRENT_DATE - INTERVAL '30 days'
    """
```

### Substituição de View Materializada

```python
@sql.replace(
    output_table=Table(
        conn_id='bigquery_conn', table_name='reporting.mart_user_metrics'
    )
)
def rebuild_user_metrics():
    return """
    SELECT 
        user_id,
        COUNT(*) as total_orders,
        SUM(amount) as total_spent,
        MAX(order_date) as last_order_date
    FROM orders
    GROUP BY user_id
    """
```

### Substituição Entre Bancos de Dados

```python
@sql.replace(
    output_table=Table(conn_id='postgres_conn', table_name='warehouse.external_data')
)
def sync_from_bigquery(source_table):
    return 'SELECT * FROM {{ source_table }}'


task = sync_from_bigquery(
    source_table=Table(conn_id='bigquery_conn', table_name='analytics.user_scores')
)
```

### Atualização Particionada por Data

```python
@sql.replace(
    output_table=Table(
        conn_id='postgres_conn', table_name='reports.current_month_summary'
    )
)
def monthly_summary():
    return """
    SELECT 
        DATE_TRUNC('month', created_at) as month,
        COUNT(*) as total_orders,
        SUM(amount) as revenue
    FROM orders
    WHERE created_at >= DATE_TRUNC('month', CURRENT_DATE)
    GROUP BY 1
    """
```

### Usando Arquivos SQL

```python
@sql.replace(
    output_table=Table(conn_id='postgres_conn', table_name='analytics.kpi_dashboard'),
    sql_file='sql/kpi_dashboard.sql',
)
def refresh_kpis(report_date):
    pass
```

## Replace vs Truncate

| Operação | Comportamento | Caso de Uso |
|----------|---------------|-------------|
| `replace` | Remove a tabela e a recria com os novos dados (`method='replace'`, padrão) | O schema pode mudar; atualização completa |
| `truncate` | Trunca a tabela, preserva a estrutura (`method='truncate'`) | Mesmo schema; apenas dados novos |

A operação `replace`:

1. Remove completamente a tabela existente
2. Cria uma nova tabela com os resultados da consulta
3. NÃO preserva índices, constraints ou valores padrão (*defaults*)

## Comportamento

1. Executa a consulta SQL contra o banco de dados de origem
2. Carrega os resultados em um DataFrame pandas
3. Remove a tabela existente
4. Cria uma nova tabela com os dados do DataFrame
5. Retorna a referência da tabela como string

## Notas Importantes

- A tabela é **removida e recriada** — todos os índices, constraints e defaults são perdidos
- Use `@sql.truncate` se quiser preservar a estrutura da tabela
- A operação é atômica — ou sucesso completo ou nenhuma alteração

## Operações Relacionadas

- [`@sql.truncate`](truncate.md) - Truncar preservando a estrutura
- [`@sql.query`](query.md) - Modo append com pré-truncate opcional
- [`@sql.append`](append.md) - Adicionar aos dados existentes
