---
description: "BigQuery para PostgreSQL via staging no GCS, com detecção de schema, validação e limpeza feitas para você."
---

# BigQuery para PostgreSQL

Transfira dados do BigQuery para o PostgreSQL via Google Cloud Storage com validação e limpeza automáticas.

## Uso do Operador

```python
from airsql.transfers import BigQueryToPostgresOperator

transfer = BigQueryToPostgresOperator(
    task_id='bq_to_pg_transfer',
    source_project_dataset_table='my-project.analytics.users',
    destination_table='staging.users',
    postgres_conn_id='postgres_default',
    gcp_conn_id='google_cloud_default',
    gcs_bucket='temp-export-bucket',
)
```

### Parâmetros

| Parâmetro | Tipo | Obrigatório | Descrição |
|-----------|------|-------------|-----------|
| `source_project_dataset_table` | `str` | Sim* | Tabela BigQuery (`project.dataset.table` ou `dataset.table`) |
| `sql` | `str` | Sim* | Consulta SQL no BigQuery (alternativa ao `source_project_dataset_table`) |
| `where` | `str` | Não | Predicado `WHERE` opcional ao usar `source_project_dataset_table` (compatível com `lookback_where`) |
| `destination_table` | `str` | Sim | Tabela PostgreSQL (`schema.table`) |
| `postgres_conn_id` | `str` | Sim | ID da conexão PostgreSQL |
| `gcp_conn_id` | `str` | Não | ID da conexão GCP (padrão: `google_cloud_default`) |
| `gcs_bucket` | `str` | Sim | Bucket GCS para armazenamento temporário |
| `gcs_temp_path` | `str` | Não | Caminho no GCS para staging; se omitido, gera caminho isolado por tentativa (`temp/bq_to_postgres/{dag_id}/{task_id}/{run_id}/map_{map_index}/try_{try_number}/run_{nonce}/data.{ext}`) |
| `export_format` | `str` | Não | Formato: `parquet`, `csv`, `jsonl` (padrão: `parquet`) |
| `conflict_columns` | `Sequence[str]` | Não | Colunas para resolução de conflito em upsert |
| `replace` | `bool` | Não | Substituir conteúdo da tabela (padrão: `True`) |
| `delete_where` | `str` | Não | Predicado `WHERE` para exclusão antes da inserção |
| `partition_column` | `str` | Não | Coluna de partição para troca atômica de partições |
| `update_where` | `str` | Não | Predicado opcional no `DO UPDATE ... WHERE` durante upserts |
| `create_if_missing` | `bool` | Não | Criar tabela no PostgreSQL se ausente (padrão: `False`) |
| `create_if_empty` | `bool` | Não | Criar tabela vazia se a origem estiver vazia (padrão: `False`) |
| `evolve_schema` | `bool` | Não | Adicionar colunas novas automaticamente (padrão: `False`) |
| `primary_key` | `Sequence[str]` | Não | Colunas de chave primária ao criar tabela |
| `grant_table_privileges` | `bool` | Não | Opt-in: conceder privilégios `ALL` para `PUBLIC` (padrão: `False`) |
| `lock_timeout` | `int \| str` | Não | Timeout de lock no PostgreSQL |
| `statement_timeout` | `int \| str` | Não | Timeout de execução no PostgreSQL |
| `check_source_exists` | `bool` | Não | Validar se a origem existe (padrão: `True`) |
| `source_table_check_sql` | `str` | Não | Consulta customizada para validar a origem |
| `auto_detect_json_columns` | `bool` | Não | Detectar colunas JSON automaticamente (padrão: `True`) |
| `postgres_type_overrides` | `Mapping[str, str]` | Não | Dicas de tipo PostgreSQL por coluna usadas ao criar tabelas de destino |
| `maximum_bytes_billed` | `int` | Não | Limite máximo de bytes faturados no BigQuery |
| `location` | `str` | Não | Localização no BigQuery encaminhada ao sensor, dry-run de schema e jobs de extração/exportação (resolução: `location` → `extra.location` da conexão → `'us-central1'`) |
| `batch_size` | `int` | Não | Linhas lidas e carregadas por lote pela importação delegada do GCS (padrão: `50000`) |
| `cleanup_temp_files` | `bool` | Não | Limpar arquivos temporários do GCS (padrão: `True`) |
| `emit_asset` | `bool` | Não | Emitir `inlets`/`outlets` de `Asset` do Airflow (padrão: `True`) |
| `dry_run` | `bool` | Não | Simular sem gravar (padrão: `False`) |

*Informe `source_project_dataset_table` ou `sql`.

**Campos de template (`template_fields`)**: `source_table`, `destination_table`, `gcs_temp_path`, `sql`, `where`, `delete_where`, `update_where`, `source_table_check_sql`.

## Exemplos

### Transferência Básica

```python
transfer = BigQueryToPostgresOperator(
    task_id='transfer_users',
    source_project_dataset_table='my-project.analytics.users',
    destination_table='warehouse.users',
    postgres_conn_id='postgres_default',
    gcs_bucket='temp-bucket',
)
```

### Com Upsert

```python
transfer = BigQueryToPostgresOperator(
    task_id='upsert_users',
    source_project_dataset_table='my-project.staging.user_updates',
    destination_table='public.users',
    postgres_conn_id='postgres_default',
    gcs_bucket='temp-bucket',
    conflict_columns=['id'],
    replace=False,
)
```

### Carga Diária Incremental

```python
transfer = BigQueryToPostgresOperator(
    task_id='daily_load',
    source_project_dataset_table='my-project.analytics.events_{{ ds_nodash }}',
    destination_table='staging.daily_events',
    postgres_conn_id='postgres_default',
    gcs_bucket='temp-bucket',
    replace=True,
)
```

### Formato CSV

```python
transfer = BigQueryToPostgresOperator(
    task_id='csv_transfer',
    source_project_dataset_table='my-project.dataset.table',
    destination_table='warehouse.table',
    postgres_conn_id='postgres_default',
    gcs_bucket='temp-bucket',
    export_format='csv',
)
```

### Criar Tabela Se Ausente

```python
transfer = BigQueryToPostgresOperator(
    task_id='transfer_with_create',
    source_project_dataset_table='my-project.dataset.new_table',
    destination_table='staging.new_table',
    postgres_conn_id='postgres_default',
    gcs_bucket='temp-bucket',
    create_if_empty=True,
)
```

### Sobrescrever Tipos PostgreSQL

Use `postgres_type_overrides` quando a criação inferida da tabela precisar de um tipo PostgreSQL explícito para colunas específicas.

```python
transfer = BigQueryToPostgresOperator(
    task_id='transfer_with_type_hints',
    source_project_dataset_table='my-project.dataset.accounts',
    destination_table='staging.accounts',
    postgres_conn_id='postgres_default',
    gcs_bucket='temp-bucket',
    create_if_missing=True,
    postgres_type_overrides={
        'followers_count': 'BIGINT',
        'account_views_count': 'BIGINT',
    },
)
```

### Caminho Personalizado no GCS

```python
transfer = BigQueryToPostgresOperator(
    task_id='transfer_custom_path',
    source_project_dataset_table='my-project.dataset.table',
    destination_table='warehouse.table',
    postgres_conn_id='postgres_default',
    gcs_bucket='temp-bucket',
    gcs_temp_path='custom/path/data.parquet',
)
```

### Pular Validação da Origem

```python
transfer = BigQueryToPostgresOperator(
    task_id='transfer_no_check',
    source_project_dataset_table='my-project.dataset.table',
    destination_table='warehouse.table',
    postgres_conn_id='postgres_default',
    gcs_bucket='temp-bucket',
    check_source_exists=False,
)
```

### Dry Run

```python
transfer = BigQueryToPostgresOperator(
    task_id='test_transfer',
    source_project_dataset_table='my-project.dataset.large_table',
    destination_table='warehouse.large_table',
    postgres_conn_id='postgres_default',
    gcs_bucket='temp-bucket',
    dry_run=True,
)
```

## Como Funciona

1. Valida se a tabela de origem possui dados (opcional)
2. Detecta colunas JSON e seleciona o formato apropriado
3. Exporta dados do BigQuery para o GCS (Parquet/CSV/JSONL)
4. Baixa do GCS e carrega no PostgreSQL
5. Limpa os arquivos temporários do GCS

Toda execução é isolada sob um prefixo único `run_{nonce}` e exportada com `overwrite=false` — inclusive quando `gcs_temp_path` é fornecido explicitamente — evitando que execuções concorrentes compartilhem ou sobrescrevam arquivos de staging.

## Tratamento de Colunas JSON

Colunas JSON/JSONB são detectadas e tratadas automaticamente:

```python
# If BigQuery has JSON columns, format automatically switches to JSONL
transfer = BigQueryToPostgresOperator(
    task_id='json_transfer',
    source_project_dataset_table='project.dataset.events',
    destination_table='warehouse.events',
    postgres_conn_id='postgres_default',
    gcs_bucket='temp-bucket',
    auto_detect_json_columns=True,
)
```

## Modo Merge/Upsert

Use colunas de conflito para upsert:

```python
transfer = BigQueryToPostgresOperator(
    task_id='merge_data',
    source_project_dataset_table='project.staging.updates',
    destination_table='public.products',
    postgres_conn_id='postgres_default',
    gcs_bucket='temp-bucket',
    conflict_columns=['sku'],
    replace=False,
)
```
