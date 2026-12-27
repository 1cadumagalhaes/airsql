---
description: "@sql.query cria uma tabela de destino a partir de uma consulta — sem DDL para escrever, sem boilerplate de operador."
---

# Consulta para Tabela

O decorator `@sql.query` e o `SQLQueryOperator` executam SQL e gravam os resultados em uma tabela de destino.

## Uso com Operador

```python
from airsql.operators import SQLQueryOperator
from airsql import Table

query_task = SQLQueryOperator(
    task_id='create_daily_report',
    sql='SELECT DATE(created_at) as date, COUNT(*) as total FROM orders GROUP BY 1',
    output_table=Table(conn_id='postgres_conn', table_name='reports.daily_summary'),
    source_conn='postgres_conn',
    pre_truncate=False,
)

query_task.execute(context)
```

### Parâmetros

| Parâmetro | Tipo | Obrigatório | Descrição |
|-----------|------|-------------|-----------|
| `task_id` | `str` | Sim | Identificador único da task |
| `sql` | `str` | Sim | Consulta SQL a ser executada |
| `output_table` | `Table` | Sim | Referência da tabela de destino |
| `source_conn` | `str` | Sim | ID de conexão do banco de dados de origem |
| `dry_run` | `bool` | Não | Se True, simula sem gravar |
| `pre_truncate` | `bool` | Não | Se True, trunca o destino antes de gravar |
| `mode` | `modes.WriteMode \| None` | Não | Modo de escrita *keyword-only* opcional (padrão: `None`, que usa `modes.Append()`, ou `modes.Replace(truncate=True)` quando `pre_truncate=True`; ex.: `modes.SCD2`, `modes.DeleteInsert`, `modes.Replace`, `modes.Merge`). Mutuamente exclusivo com `pre_truncate=True` (`ValueError`); valores não-`WriteMode` levantam `TypeError` |
| `dynamic_params` | `dict` | Não | Parâmetros para mapeamento dinâmico de tasks |

## Uso com Decorator

```python
from airsql import sql, Table


@sql.query(
    output_table=Table(conn_id='postgres_conn', table_name='reports.daily_summary'),
    source_conn='postgres_conn',
)
def create_daily_report():
    return """
    SELECT DATE(created_at) as date, SUM(amount) as total
    FROM orders
    GROUP BY DATE(created_at)
    """


report_task = create_daily_report()
```

### Parâmetros

| Parâmetro | Tipo | Obrigatório | Descrição |
|-----------|------|-------------|-----------|
| `output_table` | `Table` | Sim | Referência da tabela de destino |
| `source_conn` | `str` | Sim | ID de conexão do banco de dados de origem |
| `sql_file` | `str` | Não | Caminho para o arquivo SQL |
| `dry_run` | `bool` | Não | Se True, simula sem gravar |
| `pre_truncate` | `bool` | Não | Se True, trunca antes de gravar |
| `mode` | `modes.WriteMode \| None` | Não | Modo de escrita *keyword-only* opcional (padrão: `None`, que usa `modes.Append()`, ou `modes.Replace(truncate=True)` quando `pre_truncate=True`; ex.: `modes.SCD2`, `modes.DeleteInsert`, `modes.Replace`, `modes.Merge`). Mutuamente exclusivo com `pre_truncate=True` (`ValueError`); valores não-`WriteMode` levantam `TypeError` |
| `**template_vars` | `Any` | Não | Variáveis passadas para o template Jinja |

## Exemplos

### Consulta Básica

```python
from airsql import sql, Table


@sql.query(
    output_table=Table(conn_id='postgres_conn', table_name='analytics.user_stats'),
    source_conn='postgres_conn',
)
def get_user_statistics():
    return """
    SELECT 
        u.id,
        u.name,
        COUNT(o.id) as order_count,
        SUM(o.amount) as total_spent
    FROM users u
    LEFT JOIN orders o ON u.id = o.user_id
    GROUP BY u.id, u.name
    """
```

### Consulta com Referências a Tabelas

```python
@sql.query(
    output_table=Table(conn_id='postgres_conn', table_name='reports.cross_db_analysis'),
    source_conn='postgres_conn',
)
def analyze_cross_source(users_table, orders_table):
    return """
    SELECT 
        u.id,
        u.name,
        COUNT(o.id) as order_count
    FROM {{ users_table }} u
    LEFT JOIN {{ orders_table }} o ON u.id = o.user_id
    GROUP BY u.id, u.name
    """


task = analyze_cross_source(
    users_table=Table(conn_id='postgres_conn', table_name='public.users'),
    orders_table=Table(conn_id='bigquery_conn', table_name='analytics.orders'),
)
```

### Usando Arquivos SQL

```python
@sql.query(
    output_table=Table(conn_id='postgres_conn', table_name='reports.monthly_summary'),
    source_conn='postgres_conn',
    sql_file='queries/monthly_report.sql',
)
def monthly_report(start_date, end_date):
    pass
```

### Pré-Truncate Antes de Gravar

```python
@sql.query(
    output_table=Table(conn_id='postgres_conn', table_name='cache.user_cache'),
    source_conn='postgres_conn',
    pre_truncate=True,
)
def refresh_user_cache():
    return """
    SELECT id, name, email, last_login
    FROM users 
    WHERE last_login > CURRENT_DATE - INTERVAL '30 days'
    """
```

### Modos de Escrita Explícitos (`mode=`)

Passe o parâmetro *keyword-only* `mode` para selecionar explicitamente o modo de escrita — incluindo SCD2 declarativo via `modes.SCD2`, além de `modes.DeleteInsert`, `modes.Replace` e `modes.Merge` (`mode` é mutuamente exclusivo com `pre_truncate=True`, levantando `ValueError`; valores que não sejam `WriteMode` levantam `TypeError`):

```python
from airsql import Table, modes, sql


@sql.query(
    output_table=Table(conn_id='postgres_conn', table_name='analytics.dim_customers'),
    source_conn='postgres_conn',
    mode=modes.SCD2(
        business_keys=('customer_id',),
        tracked_columns=('segment', 'email'),
        effective_at_column='updated_at',
    ),
)
def build_dim_customers():
    return """
    SELECT customer_id, segment, email, updated_at
    FROM staging.customers
    """
```

Consulte [Slowly Changing Dimension Tipo 2 (SCD2)](merge.md#slowly-changing-dimension-tipo-2-scd2) para todos os parâmetros de `modes.SCD2` e suporte por backend.

### Modo Dry Run

```python
@sql.query(
    output_table=Table(conn_id='postgres_conn', table_name='reports.test_report'),
    source_conn='postgres_conn',
    dry_run=True,
)
def test_query():
    return 'SELECT * FROM large_table LIMIT 1000000'
```

### Templates Jinja

```python
@sql.query(
    output_table=Table(conn_id='postgres_conn', table_name='reports.custom_report'),
    source_conn='postgres_conn',
    region='us-west',
)
def custom_report(date_filter, status_filter):
    return """
    SELECT *
    FROM orders 
    WHERE created_at >= '{{ date_filter }}'
      AND status = '{{ status_filter }}'
      AND region = '{{ region }}'
    """
```

## Comportamento

1. Resolve o modo de escrita a partir de `mode` quando informado (assumindo `modes.Append()` quando `mode=None` e `pre_truncate=False`, ou `modes.Replace(truncate=True)` quando `pre_truncate=True`; combinar `mode` com `pre_truncate=True` levanta `ValueError`, e valores que não sejam `WriteMode` levantam `TypeError`)
2. Executa a consulta SQL contra o banco de dados de origem (ou aplica a estratégia nativa no warehouse para modos como `modes.SCD2`, `modes.DeleteInsert`, `modes.Replace` e `modes.Merge`)
3. Grava os resultados na tabela de destino conforme o `WriteMode` resolvido
4. Retorna a referência da tabela como string

## Joins Cross-Database e Federação

Para consultas que combinam tabelas de bancos distintos (por exemplo PostgreSQL ou AlloyDB com BigQuery), use `sources={...}` em `SQLReplaceOperator`/`SQLQueryOperator` ou nos decorators `@sql.replace`/`@sql.query`:

- **Staging mínimo (`#62`):** move apenas as fontes remotas usadas para tabelas de staging por tentativa (`_airsql_xjoin_*`) com poda de projeção, pushdown de predicados literais e limites em `PlannerPolicy`.
- **Federação BigQuery `EXTERNAL_QUERY` (`#63`):** exige `FederationMapping` explícito com `projects/<project>/locations/<location>/connections/<id>` e `FederationSourceType` simétrico (`CLOUD_SQL_POSTGRES` ou `ALLOYDB_POSTGRES`), sem fallback silencioso para staging.

Consulte o guia prático em [Joins Cross-Database com `sources={...}`](index.md#joins-cross-database-com-sources), o exemplo executável `examples/cross_db_join_revenue_dag.py` e a [Referência da API do Planejador](../../reference/planner.md).

```python
from airsql import Table
from airsql.decorators import sql
from airsql.planner import (
    ConnectorCapabilities,
    EngineKind,
    MovementMode,
    PlannerPolicy,
    StagingRoute,
)

bq_caps = ConnectorCapabilities(
    conn_id='bq_analytics', engine=EngineKind.BIGQUERY, region='us-central1'
)


@sql.replace(
    Table(
        conn_id='bq_analytics',
        table_name='analytics.customer_revenue',
        project='example-analytics',
        location='us-central1',
        db_type='bigquery',
    ),
    sources={
        'customers': Table(
            conn_id='pg_crm', table_name='public.customers', db_type='postgres'
        ),
        'orders': Table(
            conn_id='bq_analytics',
            table_name='analytics.orders',
            project='example-analytics',
            location='us-central1',
            db_type='bigquery',
        ),
    },
    execution_engine=bq_caps,
    authored_dialect='postgres',
    execution_dialect='bigquery',
    planner_policy=PlannerPolicy(
        movement=MovementMode.ALLOW, allow_federation=False, allow_staging=True
    ),
    staging_routes=(
        StagingRoute(
            bucket='example-airsql-staging',
            scheme='gs',
            region='us-central1',
            formats=('parquet',),
            conn_id='bq_analytics',
        ),
    ),
)
def customer_revenue():
    return """
    SELECT c.customer_id, SUM(o.amount_usd) AS total_revenue_usd
    FROM customers AS c
    INNER JOIN orders AS o ON c.customer_id = o.customer_id
    WHERE c.country = 'BR' AND o.status = 'paid'
    GROUP BY c.customer_id
    """
```

## Operações Relacionadas

- [`@sql.append`](append.md) - Adicionar a uma tabela existente (sem truncar)
- [`@sql.replace`](replace.md) - Substituir todo o conteúdo da tabela
- [`@sql.truncate`](truncate.md) - Truncar preservando a estrutura da tabela
