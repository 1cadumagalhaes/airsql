---
icon: lucide/replace
description: "Migre DAGs do Astronomer astro-sdk para o AirSQL no Apache Airflow 3 com mapeamento completo de decorators, Table, File, checks, modos de escrita, limpeza e transferências entre bancos."
---

# Migração do `astro-sdk` para o AirSQL

A Astronomer descontinuou o `astro-sdk` em **maio de 2025**. O AirSQL foi construído especificamente para o **Task SDK do Apache Airflow 3 (`airflow.sdk`)** como um sucessor baseado em decorators que preserva índices, chaves estrangeiras, permissões e constraints existentes no PostgreSQL em vez de recriar tabelas a cada escrita.

Se você mantém pipelines `astro-sdk` no Airflow 2.x, atualize primeiro o runtime para **Apache Airflow `>= 3.3.1`** e **Python `>= 3.12`** — veja a [Matriz de Compatibilidade](../compatibility.md).

## Principais Diferenças Arquiteturais

| Área | `astro-sdk` | AirSQL (`airflow.sdk`) |
| --- | --- | --- |
| Versão do Airflow | Airflow 2.x (descontinuado em maio de 2025) | Airflow 3 Task SDK (`>= 3.3.1`, Python `>= 3.12`) |
| Identidade da tabela | `astro.sql.table.Table(name=..., conn_id=..., metadata=Metadata(...))` | `airsql.Table(conn_id=..., table_name=..., project=..., location=..., db_type=...)` |
| Arquivos de dados | `astro.files.File` | `airflow.sdk.ObjectStoragePath` + `@sql.export` / `@sql.load` (`airsql.File` é para **templates SQL**!) |
| URIs de linhagem | Datasets próprios do Astro | `Asset` URIs canônicas do Airflow 3: `airsql://database/<conn_id>/<fq_table>` |
| Preservação de índices / FKs | Frequentemente perdidos ao recriar tabelas | Preservados via `method='reader_safe'`, `truncate=True` e validação em staging *in-place* |
| Dependências opcionais | Extras pesados acoplados | Extras modulares (`postgres`, `bigquery`, `dataframe`, `polars`, `duckdb`, `datafusion`, `trino`, `analysis`, `openlineage`) |

!!! warning "`astro.files.File` NÃO é `airsql.File`"
    - **`airsql.File`** representa um **arquivo de consulta SQL** com templates MiniJinja/Jinja (passado para `sql=File('sql/query.sql')` ou `sql_file=`).
    - Para **arquivos de staging de dados** (Parquet, CSV, JSONL em disco local, GCS, S3 ou Azure Blob), use **`airflow.sdk.ObjectStoragePath`** em conjunto com [`@sql.export` / `@sql.load`](../usage/query/extract-and-load.md).

## Mapeamento Completo da API

### Decorators

| `astro-sdk` | Equivalente no AirSQL | Observações |
| --- | --- | --- |
| `@aql.transform` | `@sql.query` ou `@sql.replace` | Use `@sql.query` para escritas gerais ou `@sql.replace` (com `method='reader_safe'` no PostgreSQL) para substituir conteúdo preservando índices e FKs. |
| `@aql.transform_file` | `@sql.query(sql_file=...)` / `@sql.replace(sql_file=...)` | `sql_file` e `airsql.File` são lidos de forma *lazy* em runtime, nunca durante o parsing da DAG. |
| `@aql.dataframe` | `@sql.dataframe` | Retorna `pandas.DataFrame` por padrão (`df_type='pandas'`); `df_type='polars'` opcional via `airsql[polars]`. |
| `@aql.raw_sql` | `@sql.ddl` | Executa DDL ou SQL arbitrário sem materializar tabela de destino. |
| `@aql.run_raw_sql` | `@sql.ddl` | Mesmo uso acima; informe `source_conn=` ou uma referência `output_table=`. |
| `aql.append` | `@sql.append` | Adiciona linhas na tabela de destino. |
| `aql.merge` | `@sql.merge` | Faz upsert com `conflict_columns`, `update_columns` e `update_where` opcional. |
| `aql.truncate` | `@sql.truncate` | Trunca a tabela de destino. |
| `aql.check_column` / `aql.check_table` | `@sql.check`, `@sql.check.not_null`, `@sql.check.unique`, `@sql.check.freshness` | Suporta checks em banco, checks pré-carga em arquivo com DataFusion (`file_sources=...`) e validação em staging pré-publicação. |
| `aql.load_file` | `@sql.load` / `GCSToPostgresOperator` / `BigQueryLoadRecordsOperator` | Faz streaming de Parquet/CSV/JSONL a partir de `ObjectStoragePath` ou GCS. |
| `aql.export_to_file` / `aql.export_file` | `@sql.export` / `PostgresToGCSOperator` | Faz streaming de resultados SQL para arquivos Parquet/CSV/JSONL únicos ou particionados em shards. |
| `aql.cleanup()` | `Table(temporary=True, temporary_mode='schema' \| 'session')` | Limpeza automática pelo operador no modo `'schema'`; remoção automática pelo PostgreSQL no modo `'session'`. |

### Modos de Escrita

| Padrão `astro-sdk` | Equivalente no AirSQL |
| --- | --- |
| `append` | `@sql.append` ou `modes.Append()` |
| `merge` (`target_conflict_columns`, `columns`, `if_conflicts`) | `@sql.merge(conflict_columns=..., update_columns=..., update_where=...)` ou `modes.Merge(...)` |
| `replace` (`DROP`/`CREATE` padrão) | `@sql.replace` (`method='replace'`, `'truncate'` ou `'reader_safe'` no PostgreSQL) |
| `truncate` | `@sql.truncate` ou `modes.Replace(truncate=True)` |
| Recarga de partição por delete-and-insert | `@sql.delete_insert(output_table=..., delete_where=...)` ou `modes.DeleteInsert(...)` |
| Slowly Changing Dimension Type 2 | `SQLToTableOperator(..., mode=modes.SCD2(...))` ou `backend.execute_sql_to_table(..., mode=modes.SCD2(...))` *(sem decorator `@sql.scd2`)* |

## Exemplos Antes / Depois

### 1. Tabelas e Metadados → `airsql.Table` + Asset URIs Canônicas

```python
# Antes (astro-sdk)
from astro import sql as aql
from astro.sql.table import Metadata, Table as AstroTable

raw_orders = AstroTable(
    name='orders',
    conn_id='postgres_conn',
    metadata=Metadata(database='warehouse', schema='raw'),
)
bq_orders = AstroTable(
    name='orders',
    conn_id='bigquery_conn',
    metadata=Metadata(database='my-gcp-project', schema='analytics'),
)

# Depois (AirSQL)
from airsql import Table

raw_orders = Table(
    conn_id='postgres_conn',
    table_name='raw.orders',
    db_type='postgres',
)
bq_orders = Table(
    conn_id='bigquery_conn',
    table_name='analytics.orders',
    project='my-gcp-project',
    location='US',
    db_type='bigquery',
)

# Asset URIs canônicas do Airflow 3 (calculadas offline, sem consulta de conexão)
# raw_orders.get_asset_uri() -> 'airsql://database/postgres_conn/raw.orders'
# bq_orders.get_asset_uri()  -> 'airsql://database/bigquery_conn/my-gcp-project.analytics.orders'
orders_asset = raw_orders.as_asset()
```

### 2. Transform, Transform File, DataFrame e SQL Bruto

```python
# Antes (astro-sdk)
@aql.transform
def daily_revenue(orders_table: AstroTable):
    return 'SELECT order_date, SUM(amount) AS total FROM {{orders_table}} GROUP BY 1'


@aql.transform_file(file_path='sql/daily_revenue.sql')
def daily_revenue_from_file(orders_table: AstroTable):
    pass


@aql.dataframe
def summarize_df(orders_table: AstroTable):
    return 'SELECT order_date, SUM(amount) AS total FROM {{orders_table}} GROUP BY 1'


@aql.run_raw_sql
def create_index(target_table: AstroTable):
    return 'CREATE INDEX IF NOT EXISTS idx_orders_date ON {{target_table}} (order_date)'
```

```python
# Depois (AirSQL)
from airsql import Table, sql

revenue_table = Table(conn_id='postgres_conn', table_name='analytics.daily_revenue')


# Use method='reader_safe' em tabelas PostgreSQL existentes para preservar índices, FKs e grants
@sql.replace(
    output_table=revenue_table, source_conn='postgres_conn', method='reader_safe'
)
def daily_revenue(orders_table):
    return 'SELECT order_date, SUM(amount) AS total FROM {{ orders_table }} GROUP BY 1'


@sql.replace(
    output_table=revenue_table,
    source_conn='postgres_conn',
    sql_file='sql/daily_revenue.sql',
)
def daily_revenue_from_file(orders_table):
    pass


@sql.dataframe(source_conn='postgres_conn')
def summarize_df(orders_table):
    return 'SELECT order_date, SUM(amount) AS total FROM {{ orders_table }} GROUP BY 1'


@sql.ddl(output_table=revenue_table, source_conn='postgres_conn')
def create_index():
    return (
        'CREATE INDEX IF NOT EXISTS idx_orders_date '
        'ON analytics.daily_revenue (order_date)'
    )
```

### 3. Checks de Qualidade e Validação Pré-Carga em Arquivo

```python
# Antes (astro-sdk)
aql.check_column(
    dataset=orders_table,
    column_mapping={'order_id': {'null_check': {'equal_to': 0}}},
)
aql.check_table(
    dataset=orders_table,
    checks={'row_count': {'check_statement': 'COUNT(*) > 0'}},
)
```

```python
# Depois (AirSQL)
from datetime import timedelta

from airflow.sdk import ObjectStoragePath
from airsql import Table, sql

orders = Table(conn_id='postgres_conn', table_name='analytics.orders')


# 1. Decorators embutidos para regras reutilizáveis
@sql.check.not_null(table=orders, columns='order_id')
def check_order_id():
    pass


@sql.check.unique(table=orders, columns=['tenant_id', 'order_id'])
def check_unique_orders():
    pass


@sql.check.freshness(
    table=orders,
    timestamp_column='updated_at',
    max_age=timedelta(hours=2),
)
def check_orders_freshness():
    pass


# 2. Check SQL customizado (também reutilizável sem chamar dentro de @sql.replace(..., checks=[...]))
@sql.check(source_conn='postgres_conn', source_table=orders)
def check_positive_rows():
    return 'SELECT COUNT(*) > 0 FROM analytics.orders'


# 3. Validação pré-carga de arquivo via ObjectStoragePath (exige airsql[datafusion])
@sql.check(
    file_sources={
        'orders': ObjectStoragePath('file:///var/data/incoming/orders.parquet')
    },
    allowed_directories=['/var/data/incoming'],
)
def check_incoming_file():
    return 'SELECT COUNT(*) = 0 FROM orders WHERE amount < 0'
```

Veja [Verificações de Qualidade de Dados](../usage/query/check.md) e [Substituir Tabela — Validação em Staging](../usage/query/replace.md#validacao-em-staging-antes-da-publicacao).

### 4. Merge, Delete-Insert e SCD2

```python
# Antes (astro-sdk)
aql.merge(
    target_table=dim_users,
    source_table=stg_users,
    target_conflict_columns=['user_id'],
    columns=['user_id', 'email', 'updated_at'],
    if_conflicts='update',
)
```

```python
# Depois (AirSQL)
from airsql import Table, modes, sql
from airsql.operators import SQLToTableOperator

dim_users = Table(conn_id='postgres_conn', table_name='analytics.dim_users')


@sql.merge(
    output_table=dim_users,
    source_conn='postgres_conn',
    conflict_columns=['user_id'],
    update_columns=['email', 'updated_at'],
    update_where='TARGET.updated_at < EXCLUDED.updated_at',
)
def merge_users():
    return 'SELECT user_id, email, updated_at FROM staging.users'


@sql.delete_insert(
    output_table=Table(conn_id='postgres_conn', table_name='analytics.daily_orders'),
    source_conn='postgres_conn',
    delete_where="order_date = '{{ ds }}'",
)
def reload_day():
    return "SELECT * FROM staging.orders WHERE order_date = '{{ ds }}'"


# SCD2 declarativo (não existe @sql.scd2 — use SQLToTableOperator ou backend.execute_sql_to_table)
dim_customers_scd2 = SQLToTableOperator(
    task_id='build_dim_customers_scd2',
    sql='SELECT customer_id, segment, email, updated_at FROM staging.customers',
    output_table=Table(conn_id='postgres_conn', table_name='analytics.dim_customers'),
    source_conn='postgres_conn',
    mode=modes.SCD2(
        business_keys=('customer_id',),
        tracked_columns=('segment', 'email'),
        effective_at_column='updated_at',
        duplicate_key_policy='deduplicate_latest',
        late_arrival_policy='error',
    ),
)
```

### 5. Arquivos (`astro.files.File`), Exportação e Transferências Entre Bancos

```python
# Antes (astro-sdk)
from astro.files import File as AstroFile

loaded = aql.load_file(
    input_file=AstroFile(
        path='gs://my-bucket/orders.parquet', conn_id='google_cloud_default'
    ),
    output_table=pg_orders,
)
aql.export_to_file(
    input_file=pg_orders,
    output_file=AstroFile(
        path='gs://my-bucket/exports/orders.parquet', conn_id='google_cloud_default'
    ),
)
```

```python
# Depois (AirSQL) — ObjectStoragePath + @sql.export / @sql.load
from airflow.sdk import ObjectStoragePath
from airsql import Table, sql
from airsql.transfers import (
    BigQueryToPostgresOperator,
    GCSToPostgresOperator,
    PostgresToBigQueryOperator,
    PostgresToGCSOperator,
)

pg_orders = Table(conn_id='postgres_conn', table_name='analytics.orders')
bq_orders = Table(conn_id='bigquery_conn', table_name='my-project.analytics.orders')


@sql.export(
    path=ObjectStoragePath('gs://my-bucket/exports/orders_{{ ds }}.parquet'),
    source_conn='postgres_conn',
    source_table=pg_orders,
    storage_conn_id='google_cloud_default',
)
def export_orders():
    return "SELECT order_id, status, total_amount FROM analytics.orders WHERE order_date = '{{ ds }}'"


@sql.load(output_table=bq_orders, if_exists='replace')
def load_orders_to_bq(export_ref):
    return export_ref


# Ou use operadores de transferência com staging em GCS para grandes volumes PG <-> BQ
pg_to_bq = PostgresToBigQueryOperator(
    task_id='pg_to_bq_orders',
    postgres_conn_id='postgres_conn',
    source_project_dataset_table='analytics.orders',
    destination_project_dataset_table='my-project.analytics.orders',
    gcs_bucket='my-staging-bucket',
)
bq_to_pg = BigQueryToPostgresOperator(
    task_id='bq_to_pg_orders',
    bigquery_conn_id='bigquery_conn',
    postgres_conn_id='postgres_conn',
    source_project_dataset_table='my-project.analytics.orders',
    destination_project_dataset_table='analytics.orders_replica',
    gcs_bucket='my-staging-bucket',
)
# Helpers de salto único com GCS: PostgresToGCSOperator, GCSToPostgresOperator
```

### 6. Limpeza (`aql.cleanup()`) → Tabelas Temporárias e Teardown

```python
# Antes (astro-sdk)
with DAG('pipeline', ...) as dag:
    stage = daily_stage(input_orders)
    publish = load_final(stage)
    publish >> aql.cleanup()
```

```python
# Depois (AirSQL)
from airsql import Table, modes
from airsql.backends.postgres import PostgresBackend

# Opção A: tabela temporária em modo schema (visível entre conexões; o AirSQL remove ao fim
# da task quando criada por um único operador, ou remova numa task de teardown em multi-task)
stage_schema = Table(
    conn_id='postgres_conn',
    table_name='public.stage_orders',
    temporary=True,
    temporary_mode='schema',
    temp_schema='tmp_etl',
)

# Opção B: tabela TEMP de sessão no PostgreSQL (use dentro de `with backend.session():`;
# o próprio PostgreSQL remove ao encerrar a sessão)
stage_session = Table(
    conn_id='postgres_conn',
    table_name='public.stage_orders',
    temporary=True,
    temporary_mode='session',
)

backend = PostgresBackend('postgres_conn')
with backend.session():
    backend.execute_sql_to_table(
        'SELECT id, amount FROM raw.orders',
        stage_session,
        modes.Replace(truncate=True),
    )
    rows = backend.read_records(f'SELECT id, amount FROM {stage_session}')
```

Em DAGs de staging com várias tasks, compartilhe uma `Table(..., temporary=True, temporary_mode='schema', temp_schema='tmp_etl')` via backend e chame `PostgresBackend('postgres_conn').drop_table(stage_schema)` em uma task de teardown (`@task.teardown` ou `trigger_rule='all_done'`). Veja [Conceitos Fundamentais — Tabelas Temporárias no PostgreSQL](../core-concepts.md#tabelas-temporarias-no-postgresql).

## Coexistência Incremental e Checklist de Migração

O AirSQL e o `astro-sdk` podem coexistir durante uma migração gradual **DAG por DAG**, desde que apontem para as mesmas tabelas no warehouse:

1. **Padronize nas tabelas canônicas primeiro:** preserve nomes, chaves primárias e índices no banco; troque `aql.transform` por `@sql.replace(..., method='reader_safe')` no PostgreSQL para manter views, FKs e índices intactos.
2. **Migre uma DAG por vez:** comece por transformações/relatórios diários sem estado, depois migre merges/incrementais, e por fim transferências cross-DB e checks.
3. **Integre DAGs com Assets:** publique `Table(...).as_asset()` nas DAGs migradas (`airsql://database/<conn_id>/<fq_table>`) para acionar DAGs downstream sem nomes de dataset acoplados.
4. **Atenção ao retorno dos decorators:** lembre que decorators `@sql.*` de escrita/DDL/check retornam `XComArg` — use `.operator` para inspecionar campos do operador.
5. **Diferencie as classes `File`:** revise os imports para que nenhum código passe `airsql.File` onde `airflow.sdk.ObjectStoragePath` é esperado.
6. **Remova o `astro-sdk` ao final:** quando a última DAG migrar, remova `astro-sdk-python` e declare explicitamente os extras do AirSQL (`airsql[postgres,bigquery,dataframe]`, etc.) já pensando na `1.0.0`.
7. **Valide offline antes do deploy:** rode `airsql validate` nas queries extraídas e confirme o parsing das DAGs na CI sem consulta a conexões.

## Páginas Relacionadas

- [Migração do AirSQL 0.x para 1.0](airsql-0x-to-1x.md) — corte de extras, empacotamento `1.0.0` e guia de rollback
- [Conceitos Fundamentais](../core-concepts.md) — `Table`, Asset URIs canônicas, tabelas temporárias e contratos de schema
- [Extrair e Carregar (`@sql.export` / `@sql.load`)](../usage/query/extract-and-load.md) — pipelines baseados em arquivos com `ObjectStoragePath`
- [Verificações de Qualidade de Dados](../usage/query/check.md) — `@sql.check`, regras reutilizáveis e checks DataFusion
- [Guia de Transferências](../usage/transfers/index.md) — operadores PostgreSQL, BigQuery e GCS
