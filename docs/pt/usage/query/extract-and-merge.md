---
description: "@sql.extract_and_merge faz a mesma travessia entre conexões, mas com merge no destino em vez de substituição."
---

# Extrair e Fazer Merge

O decorator `@sql.extract_and_merge` combina a extração via SQL e o merge de DataFrame em uma única task compatível com a TaskFlow API.

## Uso

```python
from airsql import sql, Table


@sql.extract_and_merge(
    output_table=Table(conn_id='postgres_conn', table_name='public.users'),
    conflict_columns=['id'],
    source_conn='bigquery_conn',
)
def sync_users():
    return """
    SELECT id, name, email, updated_at
    FROM staging_users
    WHERE processed = true
    """


merge_task = sync_users()
```

### Parâmetros

| Parâmetro | Tipo | Obrigatório | Descrição |
|-----------|------|-------------|-----------|
| `output_table` | `Table` | Sim | Referência da tabela de destino |
| `conflict_columns` | `List[str]` | Sim | Colunas para detecção de conflito |
| `update_columns` | `List[str]` | Não | Colunas a atualizar (padrão: todas exceto as de conflito) |
| `source_conn` | `str` | Sim | ID de conexão do banco de dados de origem |
| `timestamp_column` | `str` | Não | Coluna a preencher com o timestamp atual |
| `sql_file` | `str` | Não | Caminho para o arquivo SQL |
| `update_where` | `str` | Não | Predicado opcional no `DO UPDATE ... WHERE` para filtrar atualizações |
| `dry_run` | `bool` | Não | Se True, simula sem gravar |
| `**template_vars` | `Any` | Não | Variáveis passadas para o template Jinja |

## Exemplos

### Conflito em Coluna Única

```python
@sql.extract_and_merge(
    output_table=Table(conn_id='postgres_conn', table_name='inventory.products'),
    conflict_columns=['sku'],
    source_conn='bigquery_conn',
)
def sync_products():
    return """
    SELECT sku, name, quantity, price
    FROM product_updates
    WHERE DATE(updated_at) = '{{ ds }}'
    """
```

### Conflito em Chave Composta

```python
@sql.extract_and_merge(
    output_table=Table(conn_id='postgres_conn', table_name='analytics.daily_metrics'),
    conflict_columns=['metric_date', 'metric_name'],
    update_columns=['metric_value'],
    source_conn='bigquery_conn',
)
def update_daily_metrics():
    return """
    SELECT
        metric_date,
        metric_name,
        metric_value
    FROM metrics_source
    WHERE metric_date = '{{ ds }}'
    """
```

### Atualização Seletiva de Colunas

Atualize apenas colunas específicas em caso de conflito:

```python
@sql.extract_and_merge(
    output_table=Table(conn_id='postgres_conn', table_name='public.users'),
    conflict_columns=['user_id', 'event_date'],
    update_columns=['event_count', 'last_updated'],
    source_conn='bigquery_conn',
)
def merge_user_events():
    return """
    SELECT
        user_id,
        event_date,
        COUNT(*) as event_count,
        CURRENT_TIMESTAMP() as last_updated
    FROM raw_events
    WHERE event_date = '{{ ds }}'
    GROUP BY user_id, event_date
    """
```

### Com Rastreamento de Timestamp

```python
@sql.extract_and_merge(
    output_table=Table(conn_id='postgres_conn', table_name='audit.change_log'),
    conflict_columns=['change_id'],
    timestamp_column='loaded_at',
    source_conn='bigquery_conn',
)
def sync_changes():
    return """
    SELECT change_id, entity, action
    FROM change_events
    WHERE processed = false
    """
```

### Usando Arquivos SQL

```python
@sql.extract_and_merge(
    output_table=Table(conn_id='postgres_conn', table_name='public.users'),
    conflict_columns=['id'],
    sql_file='sql/user_merge.sql',
    source_conn='bigquery_conn',
)
def merge_users(run_date):
    pass
```

### Modo Dry Run

```python
@sql.extract_and_merge(
    output_table=Table(conn_id='postgres_conn', table_name='test.preview'),
    conflict_columns=['id'],
    source_conn='bigquery_conn',
    dry_run=True,
)
def preview_merge():
    return 'SELECT * FROM updates LIMIT 100'
```

## Como Funciona

1. Extrai os dados do banco de dados de origem usando SQL
2. Carrega os resultados em um DataFrame pandas
3. Executa uma operação de merge/upsert:
   - Se as colunas de conflito coincidirem: faz UPDATE das colunas especificadas
   - Se não houver correspondência: faz INSERT da nova linha
4. Retorna a referência da tabela de destino como string

## Integração com a TaskFlow API

```python
from airflow.sdk import dag
from airsql import sql, Table


@dag(schedule='@daily')
def my_dag():

    @sql.extract_and_merge(
        output_table=Table(conn_id='postgres_conn', table_name='warehouse.dimensions'),
        conflict_columns=['dim_id'],
        source_conn='bigquery_conn',
    )
    def sync_dimensions():
        return "SELECT * FROM dim_updates WHERE date = '{{ ds }}'"

    @sql.query(
        output_table=Table(conn_id='postgres_conn', table_name='reports.fact_table')
    )
    def process_facts():
        return "SELECT * FROM source_facts WHERE date = '{{ ds }}'"

    dimensions = sync_dimensions()
    facts = process_facts()
    facts.set_upstream(dimensions)


my_dag()
```

## Operações Relacionadas

- [`@sql.extract_and_load`](extract-and-load.md) - Extrair e carregar (sem merge)
- [`@sql.merge`](merge.md) - Fazer merge de resultados de consulta SQL
- [`@sql.merge_dataframe`](merge-dataframe.md) - Fazer merge de DataFrame diretamente
