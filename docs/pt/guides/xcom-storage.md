---
icon: lucide/hard-drive
description: "Matriz de decisão para passar resultados SQL entre tasks no Airflow 3: @sql.scalar/@sql.records, DataFrames pandas, guardas opcionais para Polars, referências Parquet e XComObjectStorageBackend."
---

# Guia de Serialização via XCom e Armazenamento

O XCom do Airflow foi feito para metadados pequenos entre tasks — não para payloads grandes de tabelas. Escolher o mecanismo correto evita OOM em workers, crescimento descontrolado do banco de metadados e erros de serde do Airflow.

O AirSQL **nunca** altera registros privados de serializadores do Airflow nem `allowed_deserialization_classes` globais, e **não exige** trocar o backend de XCom do cluster.

## Matriz de Decisão

| Mecanismo | Ideal Para | Extra Necessário | Payload Padrão no XCom | Faixa Prática *(orientação operacional, não limite rígido)* |
| --- | --- | --- | --- | --- |
| **`@sql.scalar` / `@sql.records`** | Valores únicos (contagens, watermarks, flags) ou listas pequenas de linhas | Nenhum (apenas core) | Primitivo ou lista JSON | Valores minúsculos (bytes até dezenas de KB) |
| **`@sql.dataframe(df_type='pandas')`** | Tabelas de lookup pequenas, resumos e DataFrames de configuração | `airsql[dataframe]` (`pandas>=3.0.1`, `pyarrow>=23.0.1`) | Serde PyArrow Parquet nativo do Airflow `>=3.3.1` em `BaseXCom` | DataFrames pequenos (poucos MB / milhares de linhas) |
| **`@sql.dataframe(df_type='polars')`** | Consumo Polars em processo, ou backend XCom customizado para Polars | `airsql[polars]` (`polars>=1.26.0`) | Bloqueado por `guard_polars_xcom_handoff` em `BaseXCom` / `XComObjectStorageBackend` padrão | Use `do_xcom_push=False` em processo ou referências Parquet via `@sql.export` entre tasks |
| **Referências Parquet (`@sql.export` + `@sql.load` / `pl.scan_parquet`)** | Datasets médios/grandes, pipelines Polars entre workers e exports em shards | `pyarrow` / `airsql[dataframe]` (+ extra de storage se remoto) | Dicionário JSON compacto de referência (`path`, shards, metadados) | Datasets de vários MB a GB+; pushdown e leitura *lazy* |
| **Common IO `XComObjectStorageBackend`** | Clusters que já fazem offload geral de payloads Python/pandas para S3/GCS/local | Provedor Common IO do Airflow | Ponteiro no banco de metadados; payload gravado no object storage | Offload opcional no nível do cluster quando `@sql.export` não é usado |

> **Nota operacional:** as faixas de tamanho acima refletem boas práticas de memória de worker e higiene do banco de metadados do Airflow, não limites impostos pelo AirSQL. Sempre que possível, mantenha grandes volumes dentro do warehouse usando [`@sql.query`](../usage/query/query.md), [`@sql.merge`](../usage/query/merge.md), [`@sql.replace`](../usage/query/replace.md) ou [operadores de transferência](../usage/transfers/index.md) com staging em GCS.

## 1. Valores Pequenos: `@sql.scalar` e `@sql.records`

Quando a task seguinte precisa apenas de uma contagem, watermark ou lista curta de dicionários, dispense DataFrames — nenhuma dependência de `pandas` ou `pyarrow` é necessária:

```python
from airflow.sdk import dag, task
from airsql import sql


@dag(schedule='@daily')
def metadata_handoff_dag():
    @sql.scalar(source_conn='postgres_conn')
    def count_new_orders():
        return "SELECT COUNT(*) FROM raw.orders WHERE order_date = '{{ ds }}'"

    @task
    def decide_alert(total_orders: int) -> str:
        return f'processados {total_orders} pedidos'

    decide_alert(count_new_orders())
```

## 2. DataFrames pandas Pequenos (`@sql.dataframe`, Padrão)

No **Apache Airflow `>= 3.3.1`**, `airflow.sdk.serde.serializers.pandas` registra nativamente tanto `pandas.DataFrame` (pandas 3.x) quanto `pandas.core.frame.DataFrame` (pandas 2.x) usando serialização PyArrow Parquet dentro do `BaseXCom` padrão.

As viagens de ida e volta preservam:

- Nulos (`None`, `pd.NA`, `NaN`, `NaT`).
- Timestamps com fuso horário (UTC e fusos não UTC).
- Payloads legados `pandas.core.frame.DataFrame` gravados com pandas 2.x.

```python
from airflow.sdk import dag, task
from airsql import sql


@dag(schedule='@daily')
def small_lookup_dag():
    @sql.dataframe(source_conn='postgres_conn')
    def fetch_region_targets():
        return 'SELECT region, daily_target_usd FROM config.region_targets'

    @task
    def summarize_targets(df):
        return df.groupby('region')['daily_target_usd'].sum().to_dict()

    summarize_targets(fetch_region_targets())
```

## 3. DataFrames Polars Opcionais (`df_type='polars'`)

Instale o extra opcional do Polars (`polars>=1.26.0`, zero dependências transitivas):

```bash
uv add "airsql[polars]"
# ou: pip install "airsql[polars]"
```

Caminhos nativos de execução por backend (sem conversões ocultas via pandas):

- **`postgres` (`PostgresBackend`):** `PostgresHook.get_df(..., df_type='polars')` em consultas avulsas; cursor `psycopg` direto → `polars.DataFrame` quando `query_params`, `backend.session()`, `lock_timeout` ou `statement_timeout` estão ativos.
- **`bigquery` (`BigQueryBackend`):** `RowIterator.to_arrow()` → `polars.from_arrow()` (execução síncrona, checkpoints duráveis e `deferrable=True`).
- **`trino` (`TrinoBackend`):** `TrinoHook.get_df(..., df_type='polars')` com fallback nativo por cursor.
- **`duckdb` (`DuckDBBackend`):** streaming limitado `read_arrow()` → `polars.from_arrow()` (ou fallback por cursor quando `pyarrow` está ausente).

### Por Que `guard_polars_xcom_handoff` Bloqueia Push Padrão de Polars no XCom

Verificações empíricas no **Apache Airflow `3.3.1`–`3.4.1`** confirmam que o `airflow.sdk.serde` não possui serializador nativo para Polars: `polars.DataFrame.serialize()` retorna `bytes` crus em Arrow IPC, o que falha na codificação JSON de `BaseXCom` / `XComObjectStorageBackend` e é rejeitado por `allowed_deserialization_classes`.

Quando `df_type='polars'` e `do_xcom_push=True` dentro de um contexto de task do Airflow (`ti` ou `task_instance` em `context`), o `SQLDataFrameOperator` executa `guard_polars_xcom_handoff` (`src/airsql/_dataframe.py`). Em vez de falhar mais tarde com um erro opaco de `SetXCom` / `bytes`, ele testa o backend ativo e levanta um `TypeError` acionável com os três padrões suportados:

1. **Consumo em processo (`do_xcom_push=False`):**

    ```python
    from airsql.operators import SQLDataFrameOperator

    op = SQLDataFrameOperator(
        task_id='read_active_users_polars',
        sql='SELECT id, email FROM users WHERE active = true',
        source_conn='postgres_conn',
        df_type='polars',
        do_xcom_push=False,
    )
    pl_df = op.execute(context)
    ```

2. **Referências de arquivo Parquet via `@sql.export` + `pl.scan_parquet` (recomendado entre tasks):** veja a [Seção 4](#4-referencias-de-arquivo-parquet-recomendado-para-dados-mediosgrandes) abaixo.
3. **Padrão `df_type='pandas'` ou backend XCom / plugin serializador customizado para Polars:** `is_polars_xcom_serialization_supported` libera automaticamente subclasses de `BaseXCom` que sobrescrevem `serialize_value`.

## 4. Referências de Arquivo Parquet (Recomendado para Dados Médios/Grandes)

Use [`@sql.export`](../usage/query/extract-and-load.md#pipelines-baseados-em-arquivos-sqlexport-e-sqlload) para gravar resultados de consulta em streaming para arquivos Parquet únicos ou em shards. Apenas um dicionário JSON compacto trafega pelo XCom, habilitando pushdown de predicados e projeção na leitura.

### SQL para SQL (`@sql.export` → `@sql.load`)

```python
from airflow.sdk import ObjectStoragePath, dag
from airsql import Table, sql


@dag(schedule='@daily')
def sql_parquet_handoff():
    orders_dst = Table(
        conn_id='bigquery_default',
        table_name='my-project.analytics.orders',
    )

    @sql.export(
        path=ObjectStoragePath('s3://analytics-staging/orders/{{ ds }}/orders.parquet'),
        source_conn='postgres_conn',
        storage_conn_id='aws_default',
        batch_size=50_000,
        max_rows_per_file=250_000,
    )
    def export_orders():
        return """
        SELECT order_id, status, total_amount, updated_at
        FROM public.orders
        WHERE updated_at >= '{{ ds }}'
          AND updated_at < '{{ tomorrow_ds }}'
        """

    @sql.load(output_table=orders_dst, if_exists='replace')
    def load_orders(export_ref: dict):
        return export_ref

    load_orders(export_orders())
```

### SQL para Polars (`@sql.export` → `pl.scan_parquet`)

```python
import polars as pl
from airflow.sdk import ObjectStoragePath, dag, task
from airsql import sql


@dag(schedule='@daily')
def polars_parquet_handoff():
    @sql.export(
        path=ObjectStoragePath('file:///var/data/staging/users_{{ ds }}.parquet'),
        source_conn='postgres_conn',
    )
    def export_users():
        return "SELECT id, region, active FROM users WHERE created_at >= '{{ ds }}'"

    @task
    def summarize_users(export_ref: dict):
        # Funciona para exportação de arquivo único ou caminhos em shards com glob ('*').
        lf = pl.scan_parquet(export_ref['path'])
        return lf.filter(pl.col('active')).group_by('region').len().collect().to_dicts()

    summarize_users(export_users())
```

Para object storage remoto (`s3://`, `gs://`, `abfs://`), forneça as credenciais ao Polars ou resolva o `ObjectStoragePath` com o `storage_conn_id` do Airflow antes de escanear.

## 5. `XComObjectStorageBackend` do Common IO (Opcional)

O AirSQL **não exige** alterar o backend de XCom do cluster. Se você já deseja descarregar payloads gerais maiores para object storage automaticamente, configure o `XComObjectStorageBackend` do Common IO:

```ini
# airflow.cfg
[core]
xcom_backend = airflow.providers.common.io.xcom.backend.XComObjectStorageBackend

[common.io]
xcom_objectstorage_path = file:///path/to/xcom
# ou: s3://conn_id@bucket/prefix, gs://...
xcom_objectstorage_threshold = 0   # bytes; valores >= limiar vão para object storage; -1 desativa
```

Variáveis de ambiente equivalentes:

```bash
export AIRFLOW__CORE__XCOM_BACKEND=airflow.providers.common.io.xcom.backend.XComObjectStorageBackend
export AIRFLOW__COMMON_IO__XCOM_OBJECTSTORAGE_PATH=file:///path/to/xcom
export AIRFLOW__COMMON_IO__XCOM_OBJECTSTORAGE_THRESHOLD=0
```

## Guardas de Incompatibilidade

| Combinação | Comportamento / Falha | Remediação |
| --- | --- | --- |
| **Airflow `3.0.0–3.3.0` + `pandas >= 3.0.1`** | `airflow.sdk.serde.serialize(df)` levanta `TypeError: cannot serialize object of type <class 'pandas.DataFrame'>` (divergência com `pandas.core.frame.DataFrame`). | Atualize todos os componentes do Airflow — especialmente workers — para **`>= 3.3.1`**. Apenas adicionar `pandas.DataFrame` em `allowed_deserialization_classes` **não** corrige a falta de registro de serde. |
| **Clusters mistos ou rollback abaixo de `3.3.1`** | Schedulers/workers em `< 3.3.1` não desserializam XComs de DataFrame do pandas 3.x gravados por tasks `>= 3.3.1`. | Mantenha todos os componentes do Airflow em `>= 3.3.1`; nunca faça downgrade abaixo de `3.3.1` com XComs do pandas 3.x ativos. |
| **`pyarrow` ausente** | Serialização Parquet de DataFrames e staging Arrow/Parquet não funcionam. | Instale `airsql[dataframe]` (`pandas>=3.0.1`, `pyarrow>=23.0.1`). |
| **`pandas < 3.0.1`** | Abaixo do piso declarado do AirSQL; quebra normalização de dtypes Arrow e garantias de serde verificadas. | Atualize para `pandas>=3.0.1`. |
| **`df_type='polars'` + `do_xcom_push=True` no `BaseXCom` padrão** | `guard_polars_xcom_handoff` falha rápido com `TypeError` porque o Airflow `3.3.1`–`3.4.1` não traz serializador nativo para Polars. | Defina `do_xcom_push=False`, passe referências Parquet via `@sql.export`, use `df_type='pandas'` ou configure um backend XCom customizado para Polars. |

## Páginas Relacionadas

- [Retornar DataFrame (`@sql.dataframe`)](../usage/query/dataframe.md) — referência completa de operador/decorator e matriz de backends Polars
- [Extrair e Carregar (`@sql.export` / `@sql.load`)](../usage/query/extract-and-load.md) — opções de export/load Parquet em shards
- [Matriz de Compatibilidade](../compatibility.md) — versões verificadas de Airflow, pandas, Polars e PyArrow
- [Migração do AirSQL 0.x para 1.0](../migrations/airsql-0x-to-1x.md) — limites não reversíveis do Airflow `3.3.1` / `3.4.0`
