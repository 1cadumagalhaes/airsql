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
| `replace` | `bool` | Não | Substituir conteúdo da tabela (padrão: `True`; usa `TRUNCATE` legado quando `replace_mode` é `None`/`'truncate'`) |
| `replace_mode` | `Literal['truncate', 'reader_safe'] \| None` | Não | Modo de substituição (padrão: `None` → `'truncate'` quando `replace=True`). Use `'reader_safe'` para substituição completa sem `AccessExclusiveLock` nem DDL no destino |
| `replace_writer_lock` | `Literal['serialize', 'fail_fast'] \| None` | Não | Estratégia de lock consultivo para escritores concorrentes (padrão: `None` → `'serialize'` quando `replace_mode='reader_safe'`). Requer `replace=True` e `replace_mode='reader_safe'` |
| `allow_empty_snapshot` | `bool \| None` | Não | Permite que um snapshot vazio válido apague as linhas do destino (padrão: `None` → `True` quando `replace_mode='reader_safe'`). Requer `replace=True` e `replace_mode='reader_safe'` |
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
| `deferrable` | `bool` | Não | Liberar o slot do worker usando `BigQueryInsertJobTrigger` (padrão: `False`) |
| `durable` | `bool` | Não | Habilitar checkpoints no `task_state_store` do Airflow 3.3+ e reconciliação determinística de jobs (padrão: `True`) |
| `poll_interval` | `float` | Não | Intervalo de polling do trigger em segundos quando `deferrable=True` (padrão: `4.0`) |
| `cancel_on_kill` | `bool` | Não | Cancelar o job de exportação ativo no BigQuery ao encerrar a task ou atingir timeout (padrão: `True`) |
| `job_timeout_ms` | `int \| None` | Não | Timeout do job de exportação no BigQuery em milissegundos (padrão: `None`) |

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

### Substituição Completa Segura para Leitores (`reader_safe`)

Como o padrão de `BigQueryToPostgresOperator` já é `replace=True`, você pode ativar o modo seguro para leitores informando apenas `replace_mode='reader_safe'`:

```python
transfer = BigQueryToPostgresOperator(
    task_id='daily_snapshot_reader_safe',
    source_project_dataset_table='my-project.analytics.users_snapshot',
    destination_table='warehouse.users',
    postgres_conn_id='postgres_default',
    gcs_bucket='temp-bucket',
    replace_mode='reader_safe',
    replace_writer_lock='serialize',
    allow_empty_snapshot=True,
    check_source_exists=False,  # necessário se um snapshot vazio válido deve zerar o destino
)
```

O `BigQueryToPostgresOperator` encaminha `source_schema` automaticamente para o `GCSToPostgresOperator`, permitindo validar arquivos JSONL vazios (0 bytes) quando o schema da origem é compatível com o destino.

#### Combinações Legadas e Tabela de Migração

| Flags atuais | Comportamento | Migração |
|--------------|---------------|----------|
| Omitir `replace` (padrão `True`) ou `replace=True, replace_mode='truncate'` | `LoadReplace()` (`TRUNCATE`, `AccessExclusiveLock`, inalterado) | Adicione `replace_mode='reader_safe'` para evitar bloquear leitores |
| `replace_mode='reader_safe'` (com `replace=True` implícito ou explícito) | `LoadReaderSafeReplace` (sem `AccessExclusiveLock`, sem DDL no destino) | Já no modo seguro para leitores |
| `replace=False, replace_mode='reader_safe'` | `ValueError` | Mantenha `replace=True` ou remova `replace_mode` |
| `replace_writer_lock` ou `allow_empty_snapshot` sem `replace_mode='reader_safe'` | `ValueError` | Defina `replace_mode='reader_safe'` ou remova esses argumentos |
| `replace_mode='reader_safe'` + `check_source_exists=True` (padrão) com origem vazia | O sensor de existência falha ou aguarda antes da exportação | Use `check_source_exists=False` quando snapshots vazios válidos do BigQuery devem substituir o destino por `0` linhas |
| `replace_mode='reader_safe'` + `conflict_columns` / `delete_where` / `partition_column` | `ValueError` (mutuamente exclusivos) | Use apenas um modo de escrita por tarefa |
| `replace_mode='reader_safe'` + `create_if_missing` / `create_if_empty` / `evolve_schema` | `ValueError` (DDL no destino proibido) | Crie ou evolua a tabela previamente fora do modo `reader_safe` |

Para a semântica completa de **Foreign Keys** (incluindo o aviso de `ON DELETE CASCADE`), **triggers**, **sequences**, **locks de escritor** (`serialize` vs `fail_fast`), **matriz de snapshot vazio vs entrada ausente/inválida** e **tabelas particionadas**, consulte [GCS para PostgreSQL](gcs-to-postgres.md).

Resumo do benchmark em PostgreSQL 16 (tabela de 20.000 linhas com PK + índice secundário e leitor concorrente contínuo, detalhado em [GCS para PostgreSQL](gcs-to-postgres.md)):

- `AccessExclusiveLock`: **`0,0 ms`** (`reader_safe`) vs **`497,3 ms`** (`TRUNCATE` legado)
- Latência máxima do leitor: **`24,6 ms`** (`reader_safe`) vs **`498,9 ms`** (`TRUNCATE` legado)
- *Dead tuples* criadas: **`20.000`** (`reader_safe`) vs **`0`** (`TRUNCATE` legado)
- WAL gerado: **`5,95 MiB`** (`reader_safe`) vs **`3,86 MiB`** (`TRUNCATE` legado)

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

## Execução Deferrable, Checkpoints e Proteção de Staging

O `BigQueryToPostgresOperator` pode liberar o worker do Airflow enquanto o job de exportação do BigQuery executa remotamente. O operador externo controla o envio do job, a espera, o defer (`BigQueryInsertJobTrigger` via `execute_complete`), a validação, o cancelamento (`on_kill`) e a limpeza do GCS vinculada à geração do objeto.

- **Checkpoints**: checkpoints de fase contendo apenas primitivos são persistidos nas chaves de fase `transfer` e `bq_export` no `task_state_store` do Airflow 3.3+ (acompanhando os estágios `bq_export_pending`, `bq_export_done`, `pg_load_committed`, `completed`, `failed`).
- **Proteção de staging**: ao fazer defer via `TaskDeferred`, os arquivos de staging nunca são apagados prematuramente. Os recibos vinculados à geração usam `if_generation_match` na limpeza, portanto objetos de outras tentativas ou gerações sobrescritas nunca são removidos.
- **Retentativas**: uma retentativa após `pg_load_committed` ignora a reexportação e recarga no PostgreSQL (sem gravações confirmadas duplicadas) e conclui a limpeza idempotente. Uma retentativa após `bq_export_done` verifica as gerações atuais dos objetos no GCS antes de carregar diretamente no PostgreSQL.
- **Comportamento preservado**: o streaming nativo e a semântica de `replace_mode='reader_safe'` são preservados entre defer e retomada.
- **Fallbacks síncronos**: o caminho síncrono legado roda quando `deferrable=False`, o `task_state_store` está inativo e `job_timeout_ms is None`. `dry_run=True` nunca faz defer nem grava checkpoints.

```python
transfer = BigQueryToPostgresOperator(
    task_id='deferrable_bq_to_pg',
    source_project_dataset_table='my-project.analytics.users',
    destination_table='warehouse.users',
    postgres_conn_id='postgres_default',
    gcs_bucket='temp-export-bucket',
    deferrable=True,
    durable=True,
    poll_interval=4.0,
    cancel_on_kill=True,
    job_timeout_ms=600_000,
)
```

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
