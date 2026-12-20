---
description: "Exporte uma consulta PostgreSQL para o Google Cloud Storage em CSV ou JSONL via PostgreSQL COPY, em shards se necessário."
---

# PostgreSQL para GCS

Exporte dados do PostgreSQL diretamente para o Google Cloud Storage nos formatos CSV ou JSONL usando PostgreSQL `COPY`.

## Uso do Operador

```python
from airsql.transfers import PostgresToGCSOperator

export = PostgresToGCSOperator(
    task_id='pg_to_gcs_export',
    sql='SELECT * FROM reports.large_dataset',
    postgres_conn_id='postgres_default',
    bucket_name='backup-bucket',
    object_name='exports/{{ ds_nodash }}/report.csv',
    gcp_conn_id='google_cloud_default',
)
```

### Parâmetros

| Parâmetro | Tipo | Obrigatório | Descrição |
|-----------|------|-------------|-----------|
| `postgres_conn_id` | `str` | Sim | ID da conexão PostgreSQL |
| `bucket_name` | `str \| None` | Não* | Nome do bucket GCS (alias legado: `bucket`; mutuamente exclusivo com `destination_path`) |
| `object_name` | `str \| None` | Não* | Caminho do objeto no GCS (alias legado: `filename`; mutuamente exclusivo com `destination_path`) |
| `destination_path` | `ObjectStoragePath \| str \| Path \| None` | Não* | Caminho portátil do arquivo de destino (com templates Jinja; mutuamente exclusivo com `bucket_name`/`object_name`) |
| `sql` | `str` | Sim** | Consulta SQL para extrair dados |
| `source_table` | `str` | Sim** | Tabela de origem (alternativa ao `sql`) |
| `where` | `str` | Não | Predicado `WHERE` opcional ao usar `source_table` |
| `gcp_conn_id` | `str` | Não | ID da conexão GCP (padrão: `'google_cloud_default'`) |
| `storage_conn_id` | `str \| None` | Não | ID de conexão do Airflow resolvido em runtime para `destination_path`/`schema_path` quando não estiver embutido |
| `export_format` | `str` | Não | `csv` ou `jsonl` (padrão: `'csv'`; streaming via `COPY` do PostgreSQL) |
| `schema_filename` | `str` | Não | Caminho para o JSON de schema do BigQuery (mutuamente exclusivo com `schema_path`) |
| `schema_path` | `ObjectStoragePath \| str \| Path \| None` | Não | Caminho portátil para o JSON de schema do BigQuery (com templates Jinja; mutuamente exclusivo com `schema_filename`) |
| `schema_overrides` | `Mapping[str, str]` | Não | Sobrescritas de tipo no schema do BigQuery gerado |
| `batch_size` | `int` | Não | Linhas por lote na exportação (padrão: `50000`) |
| `pandas_chunksize` | `int` | Não | Sobrescreve `batch_size` para exportações em chunks |
| `shard_size_mb` | `float` | Não | Tamanho máximo de shard enviado quando a extração em chunks estiver habilitada |
| `use_copy` | `bool` | Não | Usar `COPY` do PostgreSQL para streaming (padrão: `True`) |
| `use_temp_file` | `bool` | Não | Usar arquivo temporário em vez de streaming em memória (padrão: `False`) |
| `include_header` | `bool` | Não | Incluir cabeçalho em CSV (padrão: `True`) |
| `delimiter` | `str` | Não | Delimitador CSV (padrão: `','`) |
| `quote` | `str` | Não | Caractere de aspas CSV (padrão: `'"'`) |
| `escape` | `str` | Não | Caractere de escape CSV (padrão: `'"'`) |
| `null` | `str` | Não | Representação de `NULL` em CSV (padrão: `''`) |
| `normalize_types` | `bool` | Não | Normalizar tipos para compatibilidade estendida (padrão: `False`) |
| `emit_asset` | `bool` | Não | Emitir `inlets`/`outlets` de `Asset` do Airflow (padrão: `True`) |
| `dry_run` | `bool` | Não | Simular sem gravar (padrão: `False`) |
| `create_only` | `bool` | Não | Criar objetos no GCS com `if_generation_match=0` em vez de sobrescrever objetos existentes (padrão: `False`) |

*Informe `destination_path` (deve apontar para um arquivo, não um diretório) ou ambos `bucket_name` e `object_name`.

**É obrigatório informar `sql` ou `source_table`.

## Caminhos Portáteis com `ObjectStoragePath`

O `airsql.File` continua reservado para templates SQL, enquanto `airflow.sdk.ObjectStoragePath` é a fronteira portátil para E/S de arquivos nas transferências. Use `destination_path` (e opcionalmente `schema_path`) para exportar em streaming para sistemas locais, S3, Azure, memória ou GCS. Os parâmetros legados `bucket_name`/`object_name` continuam totalmente suportados para GCS.

### Exemplos

```python
from airflow.sdk import ObjectStoragePath
from airsql.transfers import PostgresToGCSOperator

# Sistema de arquivos local
local_export = PostgresToGCSOperator(
    task_id='pg_to_local',
    sql='SELECT * FROM users',
    postgres_conn_id='postgres_default',
    destination_path=ObjectStoragePath('file:///data/exports/users.csv'),
)

# S3 com conn_id do Airflow e template Jinja (resolvido em runtime)
s3_export = PostgresToGCSOperator(
    task_id='pg_to_s3',
    sql='SELECT * FROM events',
    postgres_conn_id='postgres_default',
    destination_path='s3://analytics-bucket/events/{{ ds }}/data.jsonl',
    schema_path='s3://analytics-bucket/schemas/{{ ds }}/events.json',
    storage_conn_id='aws_default',
    export_format='jsonl',
)

# GCS (mantém GCSHook nativo quando nenhum filesystem fsspec customizado está anexado)
gcs_export = PostgresToGCSOperator(
    task_id='pg_to_gcs_path',
    sql='SELECT * FROM reports.daily',
    postgres_conn_id='postgres_default',
    destination_path=ObjectStoragePath('gs://backup-bucket/reports/{{ ds }}/daily.csv'),
    gcp_conn_id='google_cloud_default',
    create_only=True,
)
```

Ao usar `destination_path`, `execute()` retorna a URI real de destino (`file://...`, `s3://...`, `gs://...`). Em `last_uploaded_objects`, as chaves são URIs reais de destino (mapeadas para pré-condições escalares duráveis) em destinos portáteis via adapter `ObjectStoragePath` (`file://`, `s3://`, `abfs://` ou filesystems customizados anexados), e nomes de objeto do GCS (mapeados para gerações do GCS) quando roteado pelo GCS nativo.

### Esquemas de URI Suportados e Extras de Provedor

| Esquema(s) | Provedor e Filesystem | Instalação / Extra |
|------------|-----------------------|--------------------|
| `file` | `fsspec` embutido (`LocalFileSystem`) | Nenhum provedor cloud extra necessário |
| `gs`, `gcs` | `apache-airflow-providers-google` + `gcsfs` | `uv add "airsql[google]"` (ou `pip install "airsql[google]"`) — hook nativo GCS e carga nativa por URI no BigQuery |
| `s3`, `s3a` | `apache-airflow-providers-amazon` + `s3fs` | `uv add apache-airflow-providers-amazon s3fs` (ou `pip install "apache-airflow-providers-amazon[s3fs]"`) |
| `abfs`, `abfss`, `wasb`, `wasbs`, `az` | `apache-airflow-providers-microsoft-azure` + `adlfs` | `uv add apache-airflow-providers-microsoft-azure adlfs` (ou `pip install "apache-airflow-providers-microsoft-azure" adlfs`) |
| `memory` | `fsspec` embutido (`MemoryFileSystem`) | Registrar via `airflow.sdk.io.attach('memory', fs=MemoryFileSystem())` |

Quando o pacote do provedor ou filesystem não está disponível em runtime, o AirSQL lança `MissingStorageProviderError` (subclasse de `ImportError`) com o comando de instalação. Prefixos `conn_id@` são removidos no parse da DAG e resolvidos apenas em runtime; strings `destination_path` sem esquema, relativas ou apenas com template ignoram a inferência automática de `Asset` outlet no parse para evitar resolver o CWD do host.

## Exemplos

### Exportação CSV

```python
export = PostgresToGCSOperator(
    task_id='csv_export',
    sql='SELECT * FROM users',
    postgres_conn_id='postgres_default',
    bucket_name='data-lake',
    object_name='exports/users/{{ ds }}/users.csv',
    export_format='csv',
)
```

### Exportação JSONL

```python
export = PostgresToGCSOperator(
    task_id='jsonl_export',
    sql='SELECT * FROM events WHERE date = {{ ds }}',
    postgres_conn_id='postgres_default',
    bucket_name='data-lake',
    object_name='events/{{ ds }}.jsonl',
    export_format='jsonl',
)
```

### Streaming de Grande Volume de Dados

```python
export = PostgresToGCSOperator(
    task_id='streaming_export',
    sql='SELECT * FROM huge_table',
    postgres_conn_id='postgres_default',
    bucket_name='data-lake',
    object_name='huge_table/export.jsonl',
    export_format='jsonl',
    use_copy=True,
)
```

### Com Arquivo de Schema

```python
export = PostgresToGCSOperator(
    task_id='export_with_schema',
    sql='SELECT * FROM analytics.metrics',
    postgres_conn_id='postgres_default',
    bucket_name='data-lake',
    object_name='metrics/{{ ds }}.jsonl',
    export_format='jsonl',
    schema_filename='schemas/metrics.json',
)
```

### Exportação em Chunks

```python
export = PostgresToGCSOperator(
    task_id='chunked_export',
    sql='SELECT * FROM large_table',
    postgres_conn_id='postgres_default',
    bucket_name='data-lake',
    object_name='large_table/data.csv',
    export_format='csv',
    pandas_chunksize=50000,
)
```

### Opções Personalizadas de CSV

```python
export = PostgresToGCSOperator(
    task_id='custom_csv',
    sql='SELECT * FROM products',
    postgres_conn_id='postgres_default',
    bucket_name='exports',
    object_name='products.csv',
    export_format='csv',
    delimiter='|',
)
```

### Dry Run

```python
export = PostgresToGCSOperator(
    task_id='test_export',
    sql='SELECT * FROM large_table LIMIT 1000000',
    postgres_conn_id='postgres_default',
    bucket_name='test-bucket',
    object_name='test/data.csv',
    dry_run=True,
)
```

## Como Funciona

1. Executa a consulta SQL no PostgreSQL
2. Faz streaming dos resultados para o GCS em chunks via `COPY` do PostgreSQL (`csv` ou `jsonl`)
3. Gera schema compatível com BigQuery (opcional)
4. Limpa os arquivos temporários

## Staging e Limpeza Vinculada à Geração

O `PostgresToGCSOperator` permanece em streaming síncrono para a E/S ativa do `COPY` no PostgreSQL e não é deferrable.

- **GCS nativo (`create_only=True`)**: objetos são criados com `if_generation_match=0`, falhando em vez de sobrescrever um objeto existente; o `PostgresToBigQueryOperator` habilita isso no staging de transferências compostas. Após a execução, `last_uploaded_objects` registra o nome de cada objeto enviado e sua geração no GCS para limpeza vinculada à geração por operadores externos compostos (em destinos portáteis fora do GCS nativo ou com filesystem customizado via `destination_path`, as chaves são URIs reais de destino).
- **Segurança de escrita portátil (fora do GCS nativo / `fsspec` customizado)**:
  - **Streaming direto, sem rename atômico**: as gravações vão diretamente para o destino, sem staging seguido de rename.
  - **Pré-condição `create_only=True`**: caminhos locais `file://` abrem em modo exclusivo (`'xb'`); filesystems remotos não nativos executam uma checagem prévia de existência **não atômica** (`FileExistsError` se já existir) antes de abrir `'wb'`.
  - **Limpeza de escrita interrompida verificada por propriedade**: cada gravação registra um `ObjectOwnershipToken` (contagem de bytes, SHA-256, inode para `file://` e metadados de geração/versão/ETag quando disponíveis). Gravações abortadas ou interrompidas só são removidas se `created_by_attempt=True` e o objeto vivo ainda corresponder ao token — nunca removendo objetos pré-existentes ou pertencentes a outra tentativa.
  - **Ressalva para sobrescrita (`create_only=False`)**: interromper uma sobrescrita nunca remove o objeto pré-existente, embora filesystems não retomáveis possam deixar bytes parciais.

## Seleção de Formato

| Formato | Caso de Uso | Suporte a JSON |
|---------|-------------|----------------|
| `csv` | Dados simples, arquivos menores | Não |
| `jsonl` | Colunas JSON, dados aninhados | Sim |

## Colunas JSON

Para tabelas com colunas JSON/JSONB, defina `export_format='jsonl'` explicitamente:

```python
export = PostgresToGCSOperator(
    task_id='json_export',
    sql='SELECT id, data::jsonb as data FROM events',
    postgres_conn_id='postgres_default',
    bucket_name='data-lake',
    object_name='events.jsonl',
    export_format='jsonl',
)
```

## Exportações Incrementais

```python
export = PostgresToGCSOperator(
    task_id='incremental_export',
    sql="""
        SELECT * FROM orders 
        WHERE created_at >= '{{ ds }}' 
          AND created_at < '{{ tomorrow_ds }}'
    """,
    postgres_conn_id='postgres_default',
    bucket_name='daily-exports',
    object_name='orders/{{ ds }}.csv',
)
```

## Padrão de Arquivamento

```python
export = PostgresToGCSOperator(
    task_id='archive_old_data',
    sql="""
        SELECT * FROM transactions 
        WHERE created_at < '{{ macros.ds_add(ds, -365) }}'
    """,
    postgres_conn_id='postgres_default',
    bucket_name='archive-bucket',
    object_name='historical/{{ ds_nodash }}.jsonl',
    export_format='jsonl',
)
```
