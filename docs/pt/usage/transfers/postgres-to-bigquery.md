---
description: "PostgreSQL para BigQuery via staging no GCS, com tratamento de formato e detecção de tipos do BigQuery."
---

# PostgreSQL para BigQuery

Transfira dados do PostgreSQL para o BigQuery via Google Cloud Storage com tratamento automático de formato e detecção de schema.

## Uso do Operador

```python
from airsql.transfers import PostgresToBigQueryOperator

transfer = PostgresToBigQueryOperator(
    task_id='pg_to_bq_export',
    sql='SELECT * FROM analytics.monthly_report',
    destination_project_dataset_table='my-project.analytics.monthly_reports',
    postgres_conn_id='postgres_default',
    gcp_conn_id='google_cloud_default',
    gcs_bucket='temp-export-bucket',
)
```

### Parâmetros

| Parâmetro | Tipo | Obrigatório | Descrição |
|-----------|------|-------------|-----------|
| `sql` | `str` | Sim* | Consulta SQL para extrair dados |
| `source_project_dataset_table` | `str` | Sim* | Tabela de origem (alternativa ao `sql`) |
| `where` | `str` | Não | Predicado `WHERE` opcional ao usar `source_project_dataset_table` (compatível com `lookback_where`) |
| `destination_project_dataset_table` | `str` | Sim | Destino no BigQuery (`project.dataset.table`) |
| `postgres_conn_id` | `str` | Sim | ID da conexão PostgreSQL |
| `gcp_conn_id` | `str` | Não | ID da conexão GCP (padrão: `google_cloud_default`) |
| `gcs_bucket` | `str` | Sim | Bucket GCS para staging |
| `gcs_temp_path` | `str` | Não | Caminho no GCS para staging; se omitido, gera caminho isolado por tentativa (`temp/postgres_to_bq/{dag_id}/{task_id}/{run_id}/map_{map_index}/try_{try_number}/run_{nonce}/data.{ext}`) |
| `export_format` | `str` | Não | Formato: `csv`, `jsonl` (padrão: `csv`) |
| `schema_filename` | `str` | Não | Caminho para o JSON de schema do BigQuery |
| `schema_overrides` | `Mapping[str, str]` | Não | Sobrescrever tipos inferidos do BigQuery por nome de campo |
| `batch_size` | `int` | Não | Linhas por lote na exportação (padrão: `50000`) |
| `pandas_chunksize` | `int` | Não | Sobrescreve `batch_size` para exportações em chunks |
| `shard_size_mb` | `float` | Não | Tamanho máximo de shard enviado quando a extração em chunks estiver habilitada |
| `use_copy` | `bool` | Não | Usar `COPY` para streaming (padrão: `True`) |
| `use_temp_file` | `bool` | Não | Usar arquivo temporário em vez de streaming em memória (padrão: `False`) |
| `check_source_exists` | `bool` | Não | Validar se a origem existe (padrão: `True`) |
| `source_table_check_sql` | `str` | Não | Consulta customizada para validar a origem |
| `write_disposition` | `str` | Não | `WRITE_TRUNCATE`, `WRITE_APPEND`, `WRITE_EMPTY` (padrão: `WRITE_TRUNCATE`) |
| `create_disposition` | `str` | Não | `CREATE_IF_NEEDED`, `CREATE_NEVER` (padrão: `CREATE_IF_NEEDED`) |
| `partition_by` | `str` | Não | Coluna de particionamento para o BigQuery |
| `partition_type` | `str` | Não | `DAY`, `HOUR`, `MONTH`, `YEAR` (padrão: `DAY`) |
| `cluster_fields` | `Sequence[str]` | Não | Campos de clustering |
| `dataset_location` | `str \| None` | Não | Localização do dataset no BigQuery e do job de carga no `GCSToBigQueryOperator` (resolução: `dataset_location` / `location` → `extra.location` da conexão → `'us-central1'`) |
| `location` | `str \| None` | Não | Alias para `dataset_location` (útil com padrões compartilhados no `MultiTransferOperator`) |
| `create_if_empty` | `bool` | Não | Criar tabela vazia no BigQuery se a origem estiver vazia (padrão: `False`) |
| `normalize_types` | `bool` | Não | Normaliza `timestamp`->`TIMESTAMP`, `numeric`/`decimal`->`FLOAT64`, `json`/`jsonb`->`STRING` (padrão: `False`) |
| `cleanup_temp_files` | `bool` | Não | Limpar arquivos temporários do GCS (padrão: `True`) |
| `emit_asset` | `bool` | Não | Emitir `inlets`/`outlets` de `Asset` do Airflow (padrão: `True`) |
| `dry_run` | `bool` | Não | Simular sem gravar (padrão: `False`) |
| `deferrable` | `bool` | Não | Liberar o slot do worker usando `BigQueryInsertJobTrigger` (padrão: `False`) |
| `durable` | `bool` | Não | Habilitar checkpoints no `task_state_store` do Airflow 3.3+ e reconciliação determinística de jobs (padrão: `True`) |
| `poll_interval` | `float` | Não | Intervalo de polling do trigger em segundos quando `deferrable=True` (padrão: `4.0`) |
| `cancel_on_kill` | `bool` | Não | Cancelar o job de carga ativo no BigQuery ao encerrar a task ou atingir timeout (padrão: `True`) |
| `job_timeout_ms` | `int \| None` | Não | Timeout do job de carga no BigQuery em milissegundos (padrão: `None`) |

*É obrigatório informar `sql` ou `source_project_dataset_table`. `dataset_location` (ou seu alias `location`) é resolvido (`dataset_location` / `location` → `extra.location` da conexão → `'us-central1'`) e encaminhado tanto à criação do dataset quanto ao `GCSToBigQueryOperator` delegado.

**Campos de template (`template_fields`)**: `sql`, `where`, `source_project_dataset_table`, `destination_table`, `gcs_temp_path`, `schema_filename`, `source_table_check_sql`, `write_disposition`.

## Exemplos

### Exportação Básica

```python
export = PostgresToBigQueryOperator(
    task_id='export_orders',
    sql='SELECT * FROM orders WHERE created_at >= CURRENT_DATE',
    destination_project_dataset_table='my-project.staging.orders',
    postgres_conn_id='postgres_default',
    gcs_bucket='export-bucket',
)
```

### Usando Tabela de Origem

```python
export = PostgresToBigQueryOperator(
    task_id='export_table',
    source_project_dataset_table='public.users',
    destination_project_dataset_table='my-project.staging.users',
    postgres_conn_id='postgres_default',
    gcs_bucket='export-bucket',
)
```

### Com Particionamento

```python
export = PostgresToBigQueryOperator(
    task_id='export_partitioned',
    sql='SELECT * FROM events',
    destination_project_dataset_table='my-project.analytics.events',
    postgres_conn_id='postgres_default',
    gcs_bucket='export-bucket',
    partition_by='event_date',
    partition_type='DAY',
    cluster_fields=['user_id', 'event_type'],
)
```

### Carga Incremental

```python
export = PostgresToBigQueryOperator(
    task_id='incremental_export',
    sql="""
        SELECT * FROM transactions 
        WHERE created_at >= '{{ ds }}' 
          AND created_at < '{{ tomorrow_ds }}'
    """,
    destination_project_dataset_table='my-project.analytics.transactions',
    postgres_conn_id='postgres_default',
    gcs_bucket='export-bucket',
    write_disposition='WRITE_APPEND',
)
```

### Grande Volume de Dados com Streaming

Use `use_copy=True` para fazer streaming da extração do PostgreSQL via `COPY` em vez de materializar cada chunk como um DataFrame do pandas. Este é o caminho recomendado para grandes exportações em que a memória de extração é o gargalo.

```python
export = PostgresToBigQueryOperator(
    task_id='large_export',
    sql='SELECT * FROM huge_table',
    destination_project_dataset_table='my-project.staging.large_table',
    postgres_conn_id='postgres_default',
    gcs_bucket='export-bucket',
    use_copy=True,
    pandas_chunksize=50000,
)
```

### Formato JSONL com Schema

```python
export = PostgresToBigQueryOperator(
    task_id='jsonl_export',
    sql='SELECT * FROM events WHERE date = {{ ds }}',
    destination_project_dataset_table='my-project.staging.events',
    postgres_conn_id='postgres_default',
    gcs_bucket='export-bucket',
    export_format='jsonl',
    schema_filename='schemas/events.json',
)
```

### Sobrescrita de Schema

Use `schema_overrides` quando a consulta no PostgreSQL expuser um campo com um tipo, mas a tabela de destino no BigQuery esperar outro. Isso é comum em expressões, extração de JSON ou casts que o PostgreSQL reporta como `text` enquanto o campo de destino é numérico.

```python
export = PostgresToBigQueryOperator(
    task_id='stream_snapshots_to_bq',
    sql="""
        SELECT
            id,
            NULLIF(metadata->>'chat_slow_mode_wait_time', '')::bigint
                AS chat_slow_mode_wait_time,
            captured_at
        FROM public.stream_snapshots
    """,
    destination_project_dataset_table='my-project.retize_twitch.stream_snapshots',
    postgres_conn_id='postgres_default',
    gcs_bucket='export-bucket',
    use_copy=True,
    schema_overrides={
        'chat_slow_mode_wait_time': 'INTEGER',
    },
)
```

As sobrescritas são aplicadas após a inferência de schema e funcionam tanto com geração de schema baseada em `COPY` quanto com geração baseada em pandas/pyarrow.

### Caminho Personalizado no GCS

```python
export = PostgresToBigQueryOperator(
    task_id='custom_path_export',
    sql='SELECT * FROM data',
    destination_project_dataset_table='my-project.staging.data',
    postgres_conn_id='postgres_default',
    gcs_bucket='export-bucket',
    gcs_temp_path='exports/{{ ds }}/data.csv',
)
```

### Dry Run

```python
export = PostgresToBigQueryOperator(
    task_id='test_export',
    sql='SELECT * FROM large_table LIMIT 1000000',
    destination_project_dataset_table='my-project.staging.test',
    postgres_conn_id='postgres_default',
    gcs_bucket='export-bucket',
    dry_run=True,
)
```

## Como Funciona

1. Valida se os dados de origem existem (opcional)
2. Detecta colunas JSON e seleciona o formato
3. Exporta dados do PostgreSQL para o GCS (CSV/JSONL)
4. Gera o schema do BigQuery automaticamente
5. Carrega os dados do GCS para o BigQuery
6. Limpa os arquivos temporários do GCS

## Execução Deferrable, Checkpoints e Proteção de Staging

O `PostgresToBigQueryOperator` pode liberar o worker do Airflow enquanto o job de carga do BigQuery executa remotamente. O operador externo controla o staging PostgreSQL → GCS (mantendo o streaming síncrono nativo de `COPY`/shards do `PostgresToGCSOperator(..., create_only=True)`), o envio da carga ao BigQuery (`client.load_table_from_uri`), o defer (`BigQueryInsertJobTrigger` via `execute_complete`), a sondagem do estado do job, o cancelamento (`on_kill`) e a limpeza vinculada à geração dos shards de dados e do JSON de schema.

- **Checkpoints**: checkpoints contendo apenas primitivos são persistidos nas chaves de fase `transfer` e `bq_load` (acompanhando os estágios `pg_staged`, `bq_load_pending`, `bq_load_committed`, `completed`, `failed`).
- **Verificação do job em execução**: o operador consulta o estado atual do job no BigQuery antes de apagar o staging, de agir sobre eventos de erro do trigger ou de disparar timeout em um job de carga que já teve sucesso, evitando gravações `WRITE_APPEND` duplicadas.
- **Proteção de job ativo**: o staging é preservado enquanto o job de carga permanece ativo (`cancel_on_kill=False`, erro de cancelamento ou cancelamento assíncrono ainda não terminal).
- **Retentativas**: uma retentativa após `pg_staged` verifica as gerações atuais dos objetos no GCS e ignora a reextração do PostgreSQL quando os objetos de staging estão válidos.
- **Caminhos síncronos**: exportações com zero linhas permanecem síncronas e nunca fazem defer. `dry_run=True` nunca faz defer nem grava checkpoints, e o fallback síncrono legado roda quando `deferrable=False`, o `task_state_store` está inativo e `job_timeout_ms is None`.

```python
export = PostgresToBigQueryOperator(
    task_id='deferrable_pg_to_bq',
    sql='SELECT * FROM analytics.monthly_report',
    destination_project_dataset_table='my-project.analytics.monthly_reports',
    postgres_conn_id='postgres_default',
    gcs_bucket='temp-export-bucket',
    deferrable=True,
    durable=True,
    poll_interval=4.0,
    cancel_on_kill=True,
    job_timeout_ms=600_000,
)
```

## Seleção de Formato

| Formato | Caso de Uso | Suporte a JSON |
|---------|-------------|----------------|
| `csv` | Dados simples, arquivos menores | Não |
| `jsonl` | Colunas JSON/JSONB, dados aninhados | Sim |

Colunas JSON são detectadas automaticamente e o formato é alterado para JSONL.

Se você definir `export_format='jsonl'`, dê preferência a um sufixo correspondente em `gcs_temp_path`, como `data.jsonl`. O BigQuery usa o formato de origem configurado para fazer o parse, mas um caminho correspondente facilita a inspeção dos arquivos em staging e dos arquivos de schema gerados.

## Particionamento

Particione tabelas grandes para melhorar o desempenho das consultas:

```python
export = PostgresToBigQueryOperator(
    task_id='partitioned_export',
    sql='SELECT *, DATE(created_at) as event_date FROM events',
    destination_project_dataset_table='my-project.analytics.events',
    postgres_conn_id='postgres_default',
    gcs_bucket='export-bucket',
    partition_by='event_date',
    partition_type='DAY',
    cluster_fields=['user_id'],
)
```

## Exportações em Chunks

Para grandes volumes de dados, use exportações em chunks:

```python
export = PostgresToBigQueryOperator(
    task_id='chunked_export',
    sql='SELECT * FROM very_large_table',
    destination_project_dataset_table='my-project.staging.large',
    postgres_conn_id='postgres_default',
    gcs_bucket='export-bucket',
    pandas_chunksize=100000,
)
```

Para o menor consumo de memória na extração, combine o uso de chunks com `use_copy=True` quando a consulta for compatível com `COPY TO STDOUT` do PostgreSQL.

## Tipos de Timestamp

Por padrão (`normalize_types=False`), colunas `timestamptz` do PostgreSQL são mapeadas para `TIMESTAMP` no BigQuery e `timestamp` (sem fuso) para `DATETIME`. Com `normalize_types=True`, `timestamp` também passa a ser mapeado para `TIMESTAMP` (além de `numeric`/`decimal` para `FLOAT64` e `json`/`jsonb` para `STRING`). Se você precisar de valores de relógio em UTC a partir de uma expressão, faça o cast explicitamente em SQL:

```sql
created_at AT TIME ZONE 'UTC' AS created_at
```
