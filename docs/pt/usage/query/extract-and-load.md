---
description: "@sql.extract_and_load copia o resultado de uma consulta de uma conexão para uma tabela em outra, em uma única task."
---

# Extrair e Carregar

O decorator `@sql.extract_and_load` combina a extração via SQL e o carregamento de DataFrame em uma única task compatível com a TaskFlow API.

## Uso

```python
from airsql import sql, Table


@sql.extract_and_load(
    output_table=Table(conn_id='postgres_conn', table_name='analytics.daily_summary'),
    source_conn='bigquery_conn',
    if_exists='replace',
)
def extract_daily_summary():
    return """
    SELECT
        DATE(created_at) as summary_date,
        COUNT(*) as total_records,
        AVG(amount) as avg_amount
    FROM transactions
    WHERE DATE(created_at) = '{{ ds }}'
    GROUP BY 1
    """


load_task = extract_daily_summary()
```

### Parâmetros

| Parâmetro | Tipo | Obrigatório | Descrição |
|-----------|------|-------------|-----------|
| `output_table` | `Table` | Sim | Referência da tabela de destino |
| `source_conn` | `str` | Sim | ID de conexão do banco de dados de origem |
| `if_exists` | `str` | Não | Comportamento: `'append'`, `'replace'`, `'fail'`, `'truncate'` |
| `timestamp_column` | `str` | Não | Coluna a preencher com o timestamp atual |
| `sql_file` | `str` | Não | Caminho para o arquivo SQL |
| `dry_run` | `bool` | Não | Se True, simula sem gravar |
| `**template_vars` | `Any` | Não | Variáveis passadas para o template Jinja |

## Exemplos

### Carregamento Entre Bancos de Dados

```python
@sql.extract_and_load(
    output_table=Table(conn_id='postgres_conn', table_name='warehouse.events'),
    source_conn='bigquery_conn',
    if_exists='replace',
)
def sync_events():
    return """
    SELECT *
    FROM analytics.events
    WHERE DATE(event_time) = '{{ ds }}'
    """
```

### Adicionar Dados Diários

```python
@sql.extract_and_load(
    output_table=Table(conn_id='postgres_conn', table_name='archive.all_orders'),
    source_conn='postgres_staging',
    if_exists='append',
)
def archive_orders():
    return """
    SELECT * FROM orders
    WHERE created_at >= '{{ ds }}'
      AND created_at < '{{ tomorrow_ds }}'
    """
```

### Com Rastreamento de Timestamp

```python
@sql.extract_and_load(
    output_table=Table(conn_id='postgres_conn', table_name='audit.sync_log'),
    source_conn='bigquery_conn',
    if_exists='append',
    timestamp_column='loaded_at',
)
def log_sync():
    return """
    SELECT
        table_name,
        row_count,
        CURRENT_TIMESTAMP() as sync_time
    FROM metadata.table_stats
    """
```

### Usando Arquivos SQL

```python
@sql.extract_and_load(
    output_table=Table(conn_id='postgres_conn', table_name='reports.complex_report'),
    source_conn='bigquery_conn',
    sql_file='sql/complex_report.sql',
    if_exists='replace',
)
def generate_report(report_date):
    pass
```

### Com Variáveis de Template

```python
@sql.extract_and_load(
    output_table=Table(
        conn_id='postgres_conn', table_name='reports.{{ region }}_metrics'
    ),
    source_conn='bigquery_conn',
    if_exists='replace',
    region='us-west',
)
def regional_metrics(date_filter):
    return """
    SELECT * FROM metrics
    WHERE region = '{{ region }}'
      AND date = '{{ date_filter }}'
    """
```

### Modo Dry Run

```python
@sql.extract_and_load(
    output_table=Table(conn_id='postgres_conn', table_name='test.preview'),
    source_conn='bigquery_conn',
    dry_run=True,
)
def preview_data():
    return 'SELECT * FROM large_table LIMIT 1000'
```

## Como Funciona

1. Extrai os dados do banco de dados de origem usando a consulta SQL
2. Carrega os resultados em um DataFrame pandas
3. Grava o DataFrame na tabela de destino
4. Retorna uma string de resumo com a contagem de linhas

## Integração com a TaskFlow API

Este decorator é compatível com a TaskFlow API e pode ser usado em dependências:

```python
from airflow.sdk import dag
from airsql import sql, Table


@dag(schedule='@daily')
def my_dag():

    @sql.extract_and_load(
        output_table=Table(conn_id='postgres_conn', table_name='staging.raw_data'),
        source_conn='bigquery_conn',
        if_exists='replace',
    )
    def extract_raw():
        return "SELECT * FROM source WHERE date = '{{ ds }}'"

    @sql.query(output_table=Table(conn_id='postgres_conn', table_name='reports.final'))
    def process(raw_data):
        return f'SELECT * FROM {raw_data} WHERE valid = true'

    raw_data = extract_raw()
    process(raw_data)


my_dag()
```

## Operações Relacionadas

- [`@sql.extract_and_merge`](extract-and-merge.md) - Extrair e fazer merge/upsert
- [`@sql.query`](query.md) - Executar SQL e gravar em tabela
- [`@sql.load_dataframe`](load-dataframe.md) - Carregar DataFrame diretamente
