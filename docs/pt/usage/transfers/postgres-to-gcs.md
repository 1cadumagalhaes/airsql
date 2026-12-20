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
| `bucket_name` | `str` | Sim | Nome do bucket GCS (alias legado: `bucket`) |
| `object_name` | `str` | Sim | Caminho do objeto no GCS (alias legado: `filename`) |
| `sql` | `str` | Sim* | Consulta SQL para extrair dados |
| `source_table` | `str` | Sim* | Tabela de origem (alternativa ao `sql`) |
| `where` | `str` | Não | Predicado `WHERE` opcional ao usar `source_table` |
| `gcp_conn_id` | `str` | Não | ID da conexão GCP (padrão: `'google_cloud_default'`) |
| `export_format` | `str` | Não | `csv` ou `jsonl` (padrão: `'csv'`; streaming via `COPY` do PostgreSQL) |
| `schema_filename` | `str` | Não | Caminho para o JSON de schema do BigQuery |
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

*É obrigatório informar `sql` ou `source_table`.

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

O `PostgresToGCSOperator` permanece em streaming síncrono para a E/S ativa do `COPY` no PostgreSQL e não é deferrable. Defina `create_only=True` para criar objetos com `if_generation_match=0`, falhando em vez de sobrescrever um objeto existente; o `PostgresToBigQueryOperator` habilita isso no staging de transferências compostas. Após a execução, `last_uploaded_objects` registra o nome de cada objeto enviado e sua geração no GCS, permitindo que operadores externos compostos façam limpeza vinculada à geração.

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
