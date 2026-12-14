---
description: "@sql.ddl executa CREATE, ALTER e DROP com o mesmo gerenciamento de conexão de todas as outras operações."
---

# Operações DDL

O decorator `@sql.ddl` executa instruções DDL (*Data Definition Language*), como `CREATE`, `ALTER` e `DROP`.

## Uso

```python
from airsql import sql


@sql.ddl(source_conn='postgres_conn')
def create_view():
    return """
    CREATE OR REPLACE VIEW active_users AS
    SELECT * FROM users WHERE active = true
    """


ddl_task = create_view()
```

### Parâmetros

| Parâmetro | Tipo | Obrigatório | Descrição |
|-----------|------|-------------|-----------|
| `source_conn` | `str` | Sim | ID de conexão do banco de dados |
| `output_table` | `Table` | Não | Tabela opcional para rastreamento de linhagem |
| `sql_file` | `str` | Não | Caminho para o arquivo SQL |
| `location` | `str` | Não | Localização do job no BigQuery (resolução: `Table.location` / `location` → `extra.location` da conexão → `'us-central1'`) |
| `query_params` | `Mapping[str, Any]` | Não | Parâmetros vinculados para instruções DDL |
| `dry_run` | `bool` | Não | Simula a execução sem aplicar o DDL |
| `**template_vars` | `Any` | Não | Variáveis passadas para o template Jinja |

## Exemplos

### Criar View

```python
@sql.ddl(source_conn='postgres_conn')
def create_user_summary_view():
    return """
    CREATE OR REPLACE VIEW v_user_summary AS
    SELECT 
        u.id,
        u.name,
        COUNT(o.id) as order_count,
        COALESCE(SUM(o.amount), 0) as total_spent
    FROM users u
    LEFT JOIN orders o ON u.id = o.user_id
    GROUP BY u.id, u.name
    """
```

### Criar Tabela

```python
@sql.ddl(source_conn='postgres_conn')
def create_partitioned_table():
    return """
    CREATE TABLE IF NOT EXISTS events (
        event_id BIGSERIAL,
        event_type VARCHAR(50),
        event_data JSONB,
        event_time TIMESTAMP
    ) PARTITION BY RANGE (event_time)
    """
```

### Criar Índice

```python
@sql.ddl(source_conn='postgres_conn')
def create_index():
    return """
    CREATE INDEX IF NOT EXISTS idx_orders_user_date 
    ON orders (user_id, created_at)
    """
```

### Remover Tabela

```python
@sql.ddl(source_conn='postgres_conn')
def drop_temp_table():
    return 'DROP TABLE IF EXISTS temp_staging'
```

### Alterar Tabela

```python
@sql.ddl(source_conn='postgres_conn')
def add_column():
    return """
    ALTER TABLE users 
    ADD COLUMN IF NOT EXISTS last_login TIMESTAMP
    """
```

### Usando Referências a Tabelas

```python
from airsql import sql, Table


@sql.ddl(source_conn='postgres_conn')
def create_view_from_table(source_table):
    return f"""
    CREATE OR REPLACE VIEW active_users AS
    SELECT * FROM {{ source_table }} WHERE active = true
    """


task = create_view_from_table(
    source_table=Table(conn_id='postgres_conn', table_name='public.users')
)
```

### Com Variáveis de Template

```python
@sql.ddl(source_conn='bigquery_conn', dataset='analytics')
def create_partitioned_view():
    return """
    CREATE OR REPLACE VIEW {{ dataset }}.daily_events AS
    SELECT * FROM events
    WHERE DATE(event_time) = CURRENT_DATE()
    """
```

### Usando Arquivos SQL

```python
@sql.ddl(source_conn='postgres_conn', sql_file='ddl/create_schema.sql')
def create_schema():
    pass
```

### DDL no BigQuery

```python
@sql.ddl(source_conn='bigquery_conn')
def create_bigquery_table():
    return """
    CREATE TABLE IF NOT EXISTS `project.dataset.events` (
        event_id INT64,
        event_type STRING,
        event_time TIMESTAMP
    )
    PARTITION BY DATE(event_time)
    CLUSTER BY event_type
    """
```

## Rastreamento de Linhagem

Opcionalmente, rastreie saídas para linhagem de dados (*data lineage*):

```python
@sql.ddl(
    source_conn='postgres_conn',
    output_table=Table(conn_id='postgres_conn', table_name='views.active_users'),
)
def create_tracked_view():
    return """
    CREATE OR REPLACE VIEW active_users AS
    SELECT * FROM users WHERE active = true
    """
```

## DDL Dinâmico

```python
from datetime import datetime


@sql.ddl(source_conn='postgres_conn')
def create_partition(date_value):
    return f"""
    CREATE TABLE IF NOT EXISTS events_{date_value.replace('-', '_')}
    PARTITION OF events
    FOR VALUES FROM ('{date_value}') TO ('{date_value}'::date + INTERVAL '1 day')
    """


task = create_partition(date_value='{{ ds }}')
```

## Notas Importantes

- Operações DDL são executadas diretamente contra o banco de dados de origem
- Nenhuma validação de resultado é realizada
- Tenha cuidado com instruções `DROP` e `ALTER`
- Considere encapsular em transações quando houver suporte
- Em conexões BigQuery, a localização é resolvida na ordem: `Table.location` / `location` → `extra.location` da conexão → `'us-central1'`

## Operações Relacionadas

- [`@sql.query`](query.md) - Executar consultas que gravam em tabelas
- [`@sql.check`](check.md) - Executar verificações de qualidade de dados
