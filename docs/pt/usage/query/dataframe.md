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

### Parâmetros

| Parâmetro | Tipo | Obrigatório | Descrição |
|-----------|------|-------------|-----------|
| `task_id` | `str` | Sim | Identificador único da task |
| `sql` | `str` | Sim | Consulta SQL a ser executada |
| `source_conn` | `str` | Sim | ID de conexão do banco de dados de origem |
| `location` | `str` | Não | Localização do job no BigQuery (resolução: `Table.location` / `location` → `extra.location` da conexão → `'us-central1'`) |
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

### Parâmetros

| Parâmetro | Tipo | Obrigatório | Descrição |
|-----------|------|-------------|-----------|
| `source_conn` | `str` | Não | ID de conexão para consultas simples |
| `sql_file` | `str` | Não | Caminho para o arquivo SQL |
| `location` | `str` | Não | Localização do job no BigQuery (resolução: `Table.location` / `location` → `extra.location` da conexão → `'us-central1'`) |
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

A função decorada retorna um operador do Airflow que, quando executado, retorna um `pandas.DataFrame` contendo os resultados da consulta.

## Serialização via XCom e Compatibilidade

O `@sql.dataframe` e o `SQLDataFrameOperator` continuam retornando um `pandas.DataFrame` diretamente. O AirSQL não altera registros privados de serializadores do Airflow nem allowlists globais de desserialização ao ser importado, e não exige mudar o backend de XCom do cluster.

A serialização nativa de `pandas.DataFrame` via XCom foi adicionada no Apache Airflow 3.3.1 (PR #71169), que registra tanto `pandas.DataFrame` (pandas 3.x) quanto `pandas.core.frame.DataFrame` (pandas 2.x) em `airflow.sdk.serde.serializers.pandas` usando serialização PyArrow Parquet.

### Combinações Suportadas

| Airflow | pandas | pyarrow | Backend de XCom | Observações |
|---------|--------|---------|-----------------|-------------|
| `>= 3.3.1` | `>= 3.0.1` | Obrigatório (incluído nas dependências do AirSQL) | Padrão (`BaseXCom`) | Serialização nativa em PyArrow Parquet para `pandas.DataFrame` (pandas 3.x) e `pandas.core.frame.DataFrame` (pandas 2.x) |
| `>= 3.3.1` | `>= 3.0.1` | Obrigatório (incluído nas dependências do AirSQL) | Opcional Common IO `XComObjectStorageBackend` | Mesma fidelidade; payloads enviados para object storage |

Comportamento verificado: idas e voltas de DataFrames pequenos entre tasks reais do Airflow funcionam tanto com o `BaseXCom` padrão quanto com o `XComObjectStorageBackend`, preservando nulos (`None`, `pd.NA`, `NaN`, `NaT`), timestamps com timezone (UTC e fusos não UTC) e payloads legados `pandas.core.frame.DataFrame` gravados sob pandas 2.x.

### Combinações Não Suportadas

| Airflow | pandas | Por que falha / o que fazer |
|---------|--------|------------------------------|
| `2.x` | Qualquer | Não suportado pelo AirSQL. |
| `3.0.0` – `3.3.0` | `3.x` | O serializador nativo de pandas do Airflow registrava apenas `pandas.core.frame.DataFrame`, enquanto o pandas 3.x qualifica a classe como `pandas.DataFrame`. Adicionar `pandas.DataFrame` a `[core] allowed_deserialization_classes` sozinho não corrige a desserialização, pois nenhum módulo serializador/desserializador está registrado para essa chave. Atualize todos os componentes do Airflow (especialmente os workers) para `>= 3.3.1` antes de usar pandas 3.x com XComs de DataFrame, ou use uma alternativa sem XCom. |
| Versões mistas ou downgrade para abaixo de `3.3.1` | `3.x` | Clusters com versões mistas do Airflow ou downgrades abaixo de `3.3.1` enquanto XComs de DataFrame com pandas 3.x estão ativos não são suportados. |
| `>= 3.3.1` | `< 3.0.1` ou sem `pyarrow` | `pandas < 3.0.1` está abaixo do piso de dependência do AirSQL, e ambientes sem `pyarrow` não conseguem serializar DataFrames. |

### Backend Opcional de XCom em Object Storage (Common IO)

Isto é **opcional** — o AirSQL não exige mudar o backend de XCom do cluster. Se você já quiser descarregar payloads grandes de XCom para object storage, configure o backend Common IO:

```ini
# airflow.cfg
[core]
xcom_backend = airflow.providers.common.io.xcom.backend.XComObjectStorageBackend

[common.io]
xcom_objectstorage_path = file:///path/to/xcom
# ou: s3://conn_id@bucket/prefix, gs://...
xcom_objectstorage_threshold = 0   # bytes; valores iguais ou acima vão para object storage; -1 desativa o offload
```

Variáveis de ambiente equivalentes:

```bash
export AIRFLOW__CORE__XCOM_BACKEND=airflow.providers.common.io.xcom.backend.XComObjectStorageBackend
export AIRFLOW__COMMON_IO__XCOM_OBJECTSTORAGE_PATH=file:///path/to/xcom
export AIRFLOW__COMMON_IO__XCOM_OBJECTSTORAGE_THRESHOLD=0
```

### Alternativas para Resultados Grandes

O `@sql.dataframe` é destinado a resultados **pequenos**, como tabelas de consulta (lookup), resumos e pequenos frames de configuração. Para conjuntos de dados maiores, prefira:

- **Escritas SQL no mesmo banco de dados** (mantenha os dados no data warehouse e passe referências `Table`): [`@sql.query`](query.md), [`@sql.append`](append.md), [`@sql.replace`](replace.md), [`@sql.truncate`](truncate.md), [`@sql.merge`](merge.md), `@sql.delete_insert`.
- **Resultados pequenos que não sejam pandas**: [`@sql.records`](records.md) e [`@sql.scalar`](scalar.md).
- **Transferências entre bancos em uma única task** (evite XComs de DataFrame): [`@sql.extract_and_load`](extract-and-load.md) e [`@sql.extract_and_merge`](extract-and-merge.md).
- **Grandes conjuntos de dados entre PostgreSQL, BigQuery e GCS**: [operadores de transferência](../transfers/index.md) com streaming e staging em GCS (`PostgresToGCSOperator`, `GCSToPostgresOperator`, `PostgresToBigQueryOperator`, `BigQueryToPostgresOperator`, `BigQueryCopyTableOperator`, `BigQueryLoadRecordsOperator`).

## Notas Importantes

- O parâmetro `source_conn` é obrigatório para consultas sem parâmetros de tabela
- Ao usar parâmetros de tabela, a conexão é inferida a partir das referências `Table`
- Em conexões BigQuery, a localização é resolvida na ordem: `Table.location` / `location` → `extra.location` da conexão → `'us-central1'`
- O DataFrame usa PyArrow como backend de tipos (`dtype backend`) para melhor desempenho
- Os resultados não são cacheados; cada execução roda a consulta novamente
