---
description: "@sql.dataframe executa uma consulta e entrega um DataFrame pandas (ou DataFrame Polars opcional) para a próxima task ou consumidor."
---

# Retornar DataFrame

O decorator `@sql.dataframe` e o `SQLDataFrameOperator` executam consultas SQL e retornam os resultados como um DataFrame pandas por padrão, com suporte opcional a Polars (`df_type='polars'` via `airsql[polars]`).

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

O decorator e o operador direto compartilham a mesma definição lógica (`op.definition` / `op.inspect_static()`); o `SQLDataFrameOperator` também aceita `sql_file=...` ou `sql=File(...)`, lidos de forma preguiçosa (*lazy*) em tempo de execução da task.

### Parâmetros

| Parâmetro | Tipo | Obrigatório | Descrição |
|-----------|------|-------------|-----------|
| `task_id` | `str` | Sim | Identificador único da task |
| `sql` | `str \| File` | Não | Consulta SQL a ser executada ou referência `File` lida de forma preguiçosa em tempo de execução (obrigatória a menos que `sql_file` seja informado) |
| `sql_file` | `str \| Path` | Não | Caminho para um arquivo SQL lido de forma preguiçosa em tempo de execução (alternativa a `sql`) |
| `source_conn` | `str` | Sim | ID de conexão do banco de dados de origem |
| `df_type` | `Literal['pandas', 'polars']` | Não | Engine de DataFrame de destino (padrão `'pandas'`). Escolher `'polars'` exige `airsql[polars]` de forma *lazy* |
| `location` | `str` | Não | Localização do job no BigQuery (resolução: `location` → `Table.location` de entrada correspondente → `extra.location` da conexão → `'us-central1'`) |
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

Chamar a função decorada retorna um `XComArg` do Airflow encapsulando um `SQLDataFrameOperator`. O corpo da função ou `sql_file` é avaliado uma vez por tentativa da task em tempo de execução, nunca durante o parsing da DAG; a função pode retornar uma string SQL ou um `airsql.File`.

### Parâmetros

| Parâmetro | Tipo | Obrigatório | Descrição |
|-----------|------|-------------|-----------|
| `source_conn` | `str` | Não | ID de conexão para consultas simples |
| `sql_file` | `str` | Não | Caminho para um arquivo SQL lido de forma preguiçosa em tempo de execução |
| `df_type` | `Literal['pandas', 'polars']` | Não | Engine de DataFrame de destino (padrão `'pandas'`, *keyword-only*). Escolher `'polars'` exige `airsql[polars]` de forma *lazy* |
| `location` | `str` | Não | Localização do job no BigQuery (resolução: `location` → `Table.location` de entrada correspondente → `extra.location` da conexão → `'us-central1'`) |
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

`@sql.dataframe` retorna um `XComArg` do Airflow encapsulando o `SQLDataFrameOperator`, que produz um `pandas.DataFrame` por padrão ou um `polars.DataFrame` quando `df_type='polars'` em tempo de execução.

## Suporte Opcional a Polars (`df_type='polars'`)

O AirSQL mantém o `pandas` como engine padrão de DataFrame e oferece suporte estritamente opcional a Polars (`polars>=1.26.0`), sem nenhum import antecipado de `polars` no nível superior do pacote:

```bash
uv add "airsql[polars]"
# ou: pip install "airsql[polars]"
```

- Passar `df_type='polars'` sem o `polars` instalado levanta `MissingExtraError` indicando `airsql[polars]`.
- Passar qualquer `df_type` diferente de `'pandas'` ou `'polars'` levanta `ValueError`.

### Exemplos com Operador e Decorator

```python
from airsql import sql
from airsql.operators import SQLDataFrameOperator

# Uso direto com operador (consumo em processo, sem push para XCom)
df_task = SQLDataFrameOperator(
    task_id='get_active_users_polars',
    sql='SELECT id, email FROM users WHERE active = true',
    source_conn='postgres_conn',
    df_type='polars',
    do_xcom_push=False,
)
pl_df = df_task.execute(context)


# Uso com decorator TaskFlow (exige backend XCom compatível com Polars se fizer push no XCom)
@sql.dataframe(source_conn='postgres_conn', df_type='polars')
def get_active_users_polars():
    return 'SELECT id, email FROM users WHERE active = true'
```

### Backends e Hooks Suportados

| Backend | Caminho de Execução e Hook | Observações |
|---------|----------------------------|-------------|
| `postgres` (`PostgresBackend`) | `PostgresHook.get_df(..., df_type='polars')` do Common SQL (`DbApiHook.get_df`, compatível com `apache-airflow-providers-common-sql>=1.31.0`) para consultas avulsas sem parâmetros; cursor `psycopg` direto → `polars.DataFrame` quando `query_params`, `backend.session()`, `lock_timeout` ou `statement_timeout` estão ativos | Zero conversão oculta via pandas |
| `bigquery` (`BigQueryBackend`) | `RowIterator.to_arrow()` nativo do `google-cloud-bigquery` → `polars.from_arrow()` | Suporta execução síncrona, checkpoints duráveis e `deferrable=True`; evita a conversão oculta `pandas_gbq` → `pl.from_pandas` do `BigQueryHook._get_polars_df`; exige `pyarrow` (já instalado por `airsql[bigquery]`) |
| `trino` (`TrinoBackend`) | `TrinoHook.get_df(..., df_type='polars')` do Common SQL com fallback nativo de cursor para Polars | Zero conversão oculta via pandas |
| `duckdb` (`DuckDBBackend`) | Streaming limitado `read_arrow()` → `polars.from_arrow()` quando `pyarrow` está instalado, ou fallback limitado de cursor para Polars quando `pyarrow` está ausente | Zero conversão oculta via pandas; preserva limites de `DuckDBExecutionPolicy` e limpeza de spill |
| Backends não suportados / customizados | Qualquer backend cujo `read_dataframe` não exponha o parâmetro explícito `df_type` | Levanta um `TypeError` acionável listando os backends suportados (`postgres`, `bigquery`, `trino`, `duckdb`) |

### Handoff de Polars via XCom no TaskFlow e Referências de Arquivo Parquet

Verificações empíricas no Apache Airflow `3.3.1`–`3.4.1` confirmam que o `airflow.sdk.serde` nativo do Airflow não inclui um serializador para Polars: `polars.DataFrame.serialize()` retorna `bytes` crus em Arrow IPC, o que falha na codificação JSON de `BaseXCom` / `XComObjectStorageBackend` e é rejeitado por `allowed_deserialization_classes`.

O AirSQL **não** altera registros privados de serde do Airflow nem allowlists globais de desserialização. Em vez disso, quando `df_type='polars'` e `do_xcom_push=True` dentro do contexto de uma task do Airflow (`ti` ou `task_instance` em `context`), o `SQLDataFrameOperator` executa uma checagem rápida em tempo de execução (`guard_polars_xcom_handoff`) e levanta um `TypeError` acionável antes que o Airflow quebre com um erro opaco de `SetXCom` / `bytes`.

Escolha um dos três padrões suportados:

1. **Consumo em processo / sem XCom:** defina `do_xcom_push=False` quando a task consumir o `polars.DataFrame` no próprio processo, ou chame `op.execute(context)` diretamente.
2. **Referências de arquivo Parquet (recomendado para pipelines Polars entre tasks):** faça streaming dos resultados SQL para Parquet com [`@sql.export`](extract-and-load.md#pipelines-baseados-em-arquivos-sqlexport-e-sqlload), passe pelo XCom apenas o dicionário compacto em JSON nativo e leia ou escaneie os arquivos Parquet na `@task` seguinte:

    ```python
    import polars as pl
    from airflow.sdk import ObjectStoragePath, dag, task
    from airsql import sql


    @dag(schedule='@daily')
    def polars_parquet_pipeline():
        @sql.export(
            path=ObjectStoragePath('file:///var/data/staging/users_{{ ds }}.parquet'),
            source_conn='postgres_conn',
        )
        def export_users():
            return "SELECT id, region, active FROM users WHERE created_at >= '{{ ds }}'"

        @task
        def summarize_users(export_ref: dict):
            # Funciona tanto para arquivo único quanto para caminhos sharded com glob ('*').
            lf = pl.scan_parquet(export_ref['path'])
            return lf.filter(pl.col('active')).group_by('region').len().collect().to_dicts()

        summarize_users(export_users())
    ```

    Para object storage remoto (`s3://`, `gs://`, `abfs://`), configure as credenciais de storage para o Polars ou resolva o `ObjectStoragePath` usando o `storage_conn_id` do Airflow antes da leitura.

3. **Padrão `df_type='pandas'` ou backend XCom customizado para Polars:** use o padrão `df_type='pandas'` (suportado nativamente pelo serde de XCom no Airflow `>= 3.3.1`) ou configure uma subclasse customizada de `BaseXCom` / plugin serializador do Airflow com suporte a Polars (detectado e liberado automaticamente pela checagem em runtime do AirSQL).

#### Quando Usar Referências Parquet em Vez de DataFrames em Memória / XCom

Use `@sql.export` com referências de arquivo Parquet em vez de retornar DataFrames em memória pelo XCom sempre que:

- O conjunto de dados for maior do que pequenas tabelas de lookup ou resumos (por exemplo, resultados com múltiplos MB ou centenas de milhares de linhas).
- Um pipeline Polars atravessar fronteiras de tasks separadas do Airflow, executadas em processos de worker distintos.
- Você quiser aproveitar pushdown de predicados e projeção com `polars.scan_parquet` em vez de materializar todas as colunas e linhas na RAM do worker.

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
- Em conexões BigQuery, a localização é resolvida na ordem: `location` explícito → `Table.location` de entrada correspondente (de `source_table` ou de argumentos de tabela; localizações conflitantes emitem aviso e caem para o padrão) → `extra.location` da conexão do Airflow → `'us-central1'`
- O `SQLDataFrameOperator` suporta `sql_file` e `sql=File(...)` com resolução preguiçosa em tempo de execução; `inspect_static()` reporta `sql_status='file'` antes da execução
- O DataFrame usa PyArrow como backend de tipos (`dtype backend`) para melhor desempenho
- Os resultados não são cacheados; cada execução roda a consulta novamente
