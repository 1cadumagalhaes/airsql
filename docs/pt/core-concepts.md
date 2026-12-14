---
icon: lucide/lightbulb
description: "Tabelas, conexões, decorators e arquivos SQL — as quatro peças que compõem toda DAG do AirSQL."
---

# Conceitos Fundamentais

Entender os conceitos fundamentais do AirSQL é essencial para usá-lo com eficiência.

## Tabelas

A classe `Table` é central na abordagem do AirSQL para interações com bancos de dados. Diferente das abordagens tradicionais que usam apenas strings com nomes de tabelas, os objetos `Table` do AirSQL encapsulam tanto a referência da tabela quanto as informações de conexão.

### Uso Básico de `Table`

```python
from airsql import Table

# Referência simples de tabela
users_table = Table(conn_id='postgres_conn', table_name='public.users')

# Tabela do BigQuery com configuração avançada
analytics_table = Table(
    conn_id='bigquery_conn',
    table_name='analytics.user_events',
    project='my-gcp-project',
    partition_by='event_date',
    cluster_by=['user_id', 'event_type'],
    location='US',
)
```

### Propriedades da Tabela

Tabelas podem representar diversos objetos de banco de dados:

- Tabelas regulares
- Views
- Tabelas temporárias
- Tabelas particionadas (BigQuery)
- Tabelas fragmentadas (*sharded tables*)

### Referências Entre Bancos de Dados

Um recurso poderoso é a capacidade de referenciar tabelas de diferentes bancos de dados dentro do mesmo fluxo de trabalho:

```python
@sql.dataframe
def analyze_user_behavior(postgres_users, bigquery_events):
    return """
    SELECT 
        u.id,
        u.name,
        COUNT(e.event_id) as event_count
    FROM {{ postgres_users }} u
    LEFT JOIN {{ bigquery_events }} e ON u.id = e.user_id
    GROUP BY u.id, u.name
    """


# Uso na DAG
analysis = analyze_user_behavior(
    postgres_users=Table(conn_id='postgres_conn', table_name='public.users'),
    bigquery_events=Table(conn_id='bigquery_conn', table_name='analytics.user_events'),
)
```

### Tabelas Temporárias e Asset URIs

Para tabelas temporárias no PostgreSQL, `temporary=True` suporta `temporary_mode='schema'` (padrão, usando `temp_schema`) ou `temporary_mode='session'` (tabela temporária de sessão sem schema).

Toda `Table` também gera um Airflow `Asset` via `.as_asset()` / `.get_asset_uri()` no formato unificado `airsql://{dialect}/{conn_id}/{fq_table}`.

## Arquivos e Templates

O AirSQL usa objetos `File` para gerenciar arquivos SQL com suporte a templates Jinja.

### Localização dos Arquivos

Arquivos SQL podem ficar em vários lugares:

- Caminhos absolutos
- Relativos ao diretório da DAG que faz a chamada
- Nos caminhos de busca configurados (`dags/git_sql`, `sql/`, `dags/sql`)

### Variáveis de Template

Os templates podem usar variáveis de:

- Argumentos da função
- Variáveis de template fornecidas explicitamente
- Contexto de execução (*runtime context*)

```python
@sql.query(
    output_table=Table(conn_id='postgres_conn', table_name='reports.daily_summary'),
    source_conn='postgres_conn',
    sql_file='queries/daily_report.sql',
    region='us-west',  # Disponível no template como {{ region }}
    environment='production',
)
def daily_report(date_param):  # Disponível no template como {{ date_param }}
    # Variáveis passadas para o template:
    # - date_param (do argumento da função)
    # - region (do decorator)
    # - environment (do decorator)
    pass
```

## Conexões

O AirSQL aproveita o sistema de gerenciamento de conexões do Airflow. Defina conexões na interface do Airflow ou nos arquivos de configuração.

### Bancos de Dados Suportados

Backends de banco de dados suportados atualmente:

- PostgreSQL
- BigQuery
- Google Cloud Storage (para transferências)

### Configuração de Conexões

As conexões devem ser configuradas com as credenciais apropriadas para cada tipo de banco de dados. O AirSQL detecta automaticamente o tipo de conexão com base no campo `conn_type`.

## Decorators vs Operadores Diretos

O AirSQL oferece duas formas de criar operadores:

1. **Decorators** - Abordagem de mais alto nível e mais pythônica
2. **Operadores Diretos** - Abordagem de mais baixo nível com instanciação explícita de classe

### Abordagem com Decorators

```python
@sql.query(
    output_table=Table(conn_id='postgres_conn', table_name='reports.summary'),
    source_conn='postgres_conn',
)
def create_summary():
    return 'SELECT COUNT(*) as total FROM orders'
```

### Abordagem com Operadores Diretos

```python
from airsql.operators import SQLQueryOperator
from airsql import Table

summary_task = SQLQueryOperator(
    task_id='create_summary',
    sql='SELECT COUNT(*) as total FROM orders',
    output_table=Table(conn_id='postgres_conn', table_name='reports.summary'),
    source_conn='postgres_conn',
)
```

A abordagem com decorators é recomendada para a maioria dos casos de uso, pois oferece uma sintaxe mais limpa e trata vários padrões comuns automaticamente.

## Dynamic Task Mapping

O AirSQL suporta o mapeamento dinâmico de tasks do Airflow por meio do parâmetro `dynamic_params`:

```python
@sql.query(
    output_table=Table(
        conn_id='postgres_conn', table_name='reports.{{ region }}_summary'
    ),
    source_conn='postgres_conn',
)
def regional_summary(region):
    return f"SELECT COUNT(*) as total FROM orders WHERE region = '{region}'"


# Mapeamento dinâmico
regions = ['us-east', 'us-west', 'eu-central']
tasks = regional_summary.expand(region=regions)
```

Isso permite criar múltiplas instâncias de tasks dinamicamente com base nos dados de entrada.

## Segurança e Modelo de Execução

### Limite de Confiança SQL

Predicados SQL brutos (`where`, `delete_where`, `update_where`) são fragmentos SQL confiáveis definidos pelo autor da DAG, não entradas de usuário final. Em contrapartida, `lookback_where` restringe macros de data e timestamp em templates a uma lista explícita de permissão (`ds`, `prev_ds`, `next_ds`, `yesterday_ds`, `tomorrow_ds`, `ds_nodash`, `prev_ds_nodash`, `next_ds_nodash`, `ts`, `ts_nodash`, `logical_date`, `data_interval_start`, `data_interval_end` e `macros.ds_add(ds, <offset>)`).

### Uso de Memória Entre Bancos de Dados

Decorators `@sql.*` entre bancos de dados diferentes (como `@sql.extract_and_load` e `@sql.extract_and_merge`) materializam resultados intermediários como DataFrames do pandas na memória do worker. Para grandes volumes de dados, dê preferência aos operadores de transferência com staging no GCS (`BigQueryToPostgresOperator` e `PostgresToBigQueryOperator`).
