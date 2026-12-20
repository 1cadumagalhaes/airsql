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
| `gcs_bucket` | `str \| None` | Condicional** | Bucket GCS para armazenamento temporário. Obrigatório quando `transfer_mode='gcs_staging'` (padrão); opcional quando `transfer_mode='direct_arrow'` |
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
| `deferrable` | `bool` | Não | Liberar o slot do worker usando `BigQueryInsertJobTrigger` (padrão: `False`). Rejeitado com `ValueError` quando `transfer_mode='direct_arrow'` |
| `durable` | `bool` | Não | Habilitar checkpoints no `task_state_store` do Airflow 3.3+ e reconciliação determinística de jobs (padrão: `True`) |
| `poll_interval` | `float` | Não | Intervalo de polling do trigger em segundos quando `deferrable=True` (padrão: `4.0`) |
| `cancel_on_kill` | `bool` | Não | Cancelar o job de exportação ativo no BigQuery ao encerrar a task ou atingir timeout (padrão: `True`) |
| `job_timeout_ms` | `int \| None` | Não | Timeout do job de exportação no BigQuery em milissegundos (padrão: `None`) |
| `transfer_mode` | `Literal['gcs_staging', 'direct_arrow']` | Não | Modo de transporte: `'gcs_staging'` (padrão) ou `'direct_arrow'` (streaming via BigQuery Storage Read API para `COPY` no PostgreSQL, sem GCS). Parâmetro keyword-only |
| `selected_fields` | `Sequence[str] \| None` | Não | Subconjunto de colunas para projeção na leitura direta em Arrow (padrão: `None`, lê todas as colunas) |
| `snapshot_time` | `datetime \| None` | Não | Timestamp *time-travel* timezone-aware para leituras de tabela (padrão: `None`). Não pode ser combinado com `sql` |
| `max_stream_count` | `int` | Não | Número máximo de streams da BigQuery Storage Read API (padrão: `0`, deixando o BigQuery decidir) |
| `arrow_compression` | `Literal['uncompressed', 'lz4', 'zstd']` | Não | Compressão dos buffers Arrow IPC na Storage Read API (padrão: `'lz4'`) |
| `copy_format` | `Literal['csv', 'binary', 'adbc', 'auto']` | Não | Formato do `COPY` no modo `'direct_arrow'` (padrão: `'csv'`). Use `'auto'` para preferir `'adbc'` quando disponível e compatível, com fallback para `'csv'` |
| `parallel_copy_workers` | `int` | Não | Número de conexões paralelas de `COPY` no destino via staging `UNLOGGED` (padrão: `1`) |
| `max_queue_batches` | `int` | Não | Limite máximo de `RecordBatch`es em memória na fila limitada com backpressure (padrão: `8`) |
| `max_queue_bytes` | `int` | Não | Limite máximo de bytes Arrow em memória na fila limitada com backpressure (padrão: `64 * 1024 * 1024`, 64 MiB) |
| `allow_query_fallback` | `bool` | Não | Permite fallback via tabela temporária de destino de um query job do BigQuery quando a origem não suporta leitura direta pela Storage Read API (padrão: `True`) |
| `schema_contract` | `SchemaContract \| None` | Não | Contrato de schema opcional para validação, reconciliação de colunas e controle de evolução durante o streaming em Arrow (padrão: `None`) |

*Informe `source_project_dataset_table` ou `sql`.
**Obrigatório quando `transfer_mode='gcs_staging'` (padrão); opcional quando `transfer_mode='direct_arrow'`. `deferrable=True` não é suportado com `transfer_mode='direct_arrow'`.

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

## Streaming Direto em Arrow (`transfer_mode='direct_arrow'`)

O modo `transfer_mode='direct_arrow'` faz streaming de `RecordBatch`es Arrow tipados diretamente da BigQuery Storage Read API para `COPY` no PostgreSQL por meio de uma fila limitada com backpressure (`BoundedArrowBatchQueue`), sem staging no GCS, sem materialização completa em pandas e sem lotes de linhas no XCom. O padrão do operador continua sendo `transfer_mode='gcs_staging'`.

Todos os 11 novos parâmetros (`transfer_mode`, `selected_fields`, `snapshot_time`, `max_stream_count`, `arrow_compression`, `copy_format`, `parallel_copy_workers`, `max_queue_batches`, `max_queue_bytes`, `allow_query_fallback` e `schema_contract`) são keyword-only. Quando `transfer_mode='direct_arrow'`, `gcs_bucket` é opcional e `deferrable=True` é rejeitado com `ValueError`.

### Exemplos

#### Leitura Direta de Tabela Física

```python
from datetime import UTC, datetime

from airsql.transfers import BigQueryToPostgresOperator

transfer = BigQueryToPostgresOperator(
    task_id='bq_to_pg_direct_arrow',
    source_project_dataset_table='my-project.analytics.events',
    destination_table='warehouse.events',
    postgres_conn_id='postgres_default',
    gcp_conn_id='google_cloud_default',
    transfer_mode='direct_arrow',
    selected_fields=['id', 'event_ts', 'user_id', 'amount'],
    where="event_date = '2026-12-01'",
    snapshot_time=datetime(2026, 12, 1, 12, 0, tzinfo=UTC),
    max_stream_count=4,
    arrow_compression='lz4',
)
```

`snapshot_time` exige um `datetime` timezone-aware e vale apenas para leituras de tabela (combinar com `sql` levanta `ValueError`).

#### Consulta SQL ou View via Tabela Temporária de Destino

```python
transfer = BigQueryToPostgresOperator(
    task_id='bq_sql_to_pg_direct_arrow',
    sql="""
        SELECT id, user_id, total_amount, updated_at
        FROM `my-project.analytics.orders_view`
        WHERE updated_at >= TIMESTAMP('2026-12-01')
    """,
    destination_table='warehouse.orders',
    postgres_conn_id='postgres_default',
    gcp_conn_id='google_cloud_default',
    transfer_mode='direct_arrow',
    allow_query_fallback=True,
)
```

#### Substituição de Snapshot Segura para Leitores (`reader_safe`)

```python
transfer = BigQueryToPostgresOperator(
    task_id='bq_snapshot_reader_safe_arrow',
    source_project_dataset_table='my-project.analytics.users_snapshot',
    destination_table='warehouse.users',
    postgres_conn_id='postgres_default',
    gcp_conn_id='google_cloud_default',
    transfer_mode='direct_arrow',
    replace_mode='reader_safe',
    copy_format='auto',
    check_source_exists=False,
)
```

#### `COPY` Paralelo em Tabela de Staging `UNLOGGED`

```python
transfer = BigQueryToPostgresOperator(
    task_id='bq_upsert_parallel_copy',
    source_project_dataset_table='my-project.staging.user_updates',
    destination_table='public.users',
    postgres_conn_id='postgres_default',
    gcp_conn_id='google_cloud_default',
    transfer_mode='direct_arrow',
    conflict_columns=['id'],
    replace=False,
    parallel_copy_workers=4,
    max_queue_batches=8,
    max_queue_bytes=64 * 1024 * 1024,
)
```

Com `parallel_copy_workers > 1`, os batches são carregados por múltiplas conexões PostgreSQL em uma tabela de staging `UNLOGGED`. Em `LoadUpsert`, a ordenação determinística *last-row-wins* é preservada pela coluna reservada `_airsql_seq` (`BIGSERIAL`), preenchida pelo produtor em ordem sequencial antes de distribuir os batches aos workers. Por isso, tabelas de destino usadas em `LoadUpsert` não podem conter uma coluna chamada `_airsql_seq`.

#### Uso Standalone (`load_arrow_to_postgres` e `PostgresArrowCopyWriter`)

Qualquer leitor compatível com `ArrowBatchReader` (incluindo `BigQueryStorageArrowReader`) pode fazer streaming diretamente para `COPY` no PostgreSQL fora do operador:

```python
from airsql.modes import LoadAppend
from airsql.transfers import (
    BigQueryStorageArrowReader,
    BigQueryStorageReadConfig,
    PostgresArrowCopyWriter,
    load_arrow_to_postgres,
    stream_arrow_batches,
)

reader = BigQueryStorageArrowReader(
    'google_cloud_default',
    table='my-project.analytics.events',
    config=BigQueryStorageReadConfig(
        selected_fields=('id', 'created_at', 'payload'),
        arrow_compression='lz4',
    ),
)

summary = load_arrow_to_postgres(
    'postgres_default',
    'warehouse.events',
    reader,
    strategy=LoadAppend(),
    copy_format='auto',
)

# Ou controle explícito do pipeline com PostgresArrowCopyWriter
# (aceita 'csv' e 'binary'; 'auto' resolve para 'csv'; use load_arrow_to_postgres para 'adbc')
writer = PostgresArrowCopyWriter(
    'postgres_default',
    'warehouse.events',
    strategy=LoadAppend(),
    copy_format='csv',
)
stats = stream_arrow_batches(reader, writer)
```

### Permissões IAM e Limitações

- **Credenciais e impersonation**: o `BigQueryStorageArrowReader` reutiliza as credenciais do `BigQueryHook` (incluindo conexões do Airflow e impersonation via `get_credentials()` e `get_client_options()`).
- **Permissão obrigatória**: além das permissões de leitura na tabela, o principal precisa de `bigquery.readSessionUser` (`roles/bigquery.readSessionUser`). A ausência dessa permissão levanta `BigQueryStoragePermissionError`.
- **Tipos de origem suportados diretamente**: sessões diretas da Storage Read API funcionam apenas em tabelas físicas. Views, views materializadas, tabelas externas/BigLake e tabelas wildcard levantam `BigQueryStorageUnsupportedTableError`, a menos que `allow_query_fallback=True` (e `snapshot_time is None`), caso em que os dados são materializados na tabela temporária de destino de um query job do BigQuery.
- **Dependência opcional para ADBC**: `copy_format='adbc'` exige o pacote opcional `adbc-driver-postgresql` e uma URI de conexão PostgreSQL. Quando `'adbc'` é solicitado explicitamente sem o pacote instalado, levanta `ImportError`.
- **Limitação com deferrable**: `deferrable=True` não é suportado com `transfer_mode='direct_arrow'` e levanta `ValueError`.

### Seleção de `copy_format` e Política `auto`

Quando `copy_format='auto'`, o AirSQL escolhe `'adbc'` somente se todas as condições abaixo forem verdadeiras:

1. `adbc-driver-postgresql` está instalado;
2. o schema contém apenas tipos primitivos compatíveis com largura exata (`int16` → `int2`, `int32` → `int4`, `int64` → `int8`, `float32` → `float4`, `float64` → `float8`, além de booleanos, strings/texto, `binary`/`large_binary` → `bytea`, `date32` → `date`, `time64` → `time` e `timestamp` com/sem fuso correspondente);
3. uma URI de conexão PostgreSQL está disponível;
4. `parallel_copy_workers == 1`.

Caso contrário, `'auto'` faz fallback para `'csv'` (escritor CSV C++ do PyArrow via `pyarrow.csv.write_csv`, cerca de 17× mais rápido que `'binary'` empacotado em Python nos benchmarks em PostgreSQL 16).

### Mapeamento de Tipos BigQuery Arrow → PostgreSQL

| Tipo BigQuery | Tipo Arrow / Extensão | Tipo PostgreSQL padrão |
|---------------|-----------------------|------------------------|
| `INT64` | `int64` (`int8`/`int16`/`int32`/`int64`/`uint*`) | `BIGINT` (`INTEGER` para inteiros Arrow menores que `int64` sem metadado BQ) |
| `FLOAT64` | `float64` (`float32`/`float64`) | `DOUBLE PRECISION` |
| `BOOL` | `bool` | `BOOLEAN` |
| `STRING` | `string` / `large_string` | `TEXT` |
| `BYTES` | `binary` / `large_binary` / `fixed_size_binary` | `BYTEA` |
| `NUMERIC` | `decimal128` | `NUMERIC` |
| `BIGNUMERIC` | `decimal256` | `NUMERIC` |
| `JSON` | `google:sqlType:json` | `JSONB` |
| `GEOGRAPHY` | `google:sqlType:geography` | `TEXT` (WKT) |
| `TIMESTAMP` | `timestamp` com timezone | `TIMESTAMPTZ` |
| `DATETIME` | `timestamp` sem timezone / `google:sqlType:datetime` | `TIMESTAMP` |
| `DATE` | `date32` / `date64` | `DATE` |
| `TIME` | `time32` / `time64` | `TIME` |
| `ARRAY` / `REPEATED` | `list` / `large_list` / `fixed_size_list` | `T[]` (quando destino já é array) / `JSONB` (na criação padrão) |
| `STRUCT` | `struct` | `JSONB` |

- **Nulos**: valores nulos em batches Arrow são preservados como `NULL` no PostgreSQL em `csv`, `binary` e `adbc`; campos inicialmente tipados como `null` adotam o primeiro tipo concreto observado nos batches seguintes.
- **Tabelas vazias**: fluxos com 0 linhas preservam as regras de estratégia (como `LoadReaderSafeReplace` com `allow_empty_snapshot`) e de `schema_contract` sem falhar.
- **Contratos de schema (`SchemaContract`)**: quando `schema_contract` é informado, a compatibilidade entre o schema Arrow de origem e o destino é validada e reconciliada antes da escrita; desvios no meio do stream levantam `ArrowSchemaDriftError`.

### Benchmarks em PostgreSQL 16 e Escalabilidade de Memória

Throughput, tempo de CPU e pico de memória Python medidos em `postgres:16-alpine` (200.000 linhas, batches Arrow pré-materializados de 10k linhas, tabela primitiva de 6 colunas):

| Caminho / Formato | Tempo | Throughput | Tempo de CPU | Pico Python |
|-------------------|-------|------------|--------------|-------------|
| `adbc-driver-postgresql` (`copy_format='adbc'`, append) | `0.4308 s` | `464,289.8 rows/s` | `0.2329 s` | `0.85 MiB` |
| `adbc-driver-postgresql` (`copy_format='adbc'`, replace via staging `UNLOGGED`) | `0.6306 s` | `317,166.6 rows/s` | `0.1812 s` | `0.02 MiB` |
| psycopg3 `COPY FORMAT CSV` (`pyarrow.csv.write_csv`, 1 worker) | `0.6953 s` | `287,632.8 rows/s` | `0.3265 s` | `1.73 MiB` |
| GCS Parquet staging + load (GCS falso em memória, excluindo extract/rede do BigQuery) | `0.7401 s` | `270,227.5 rows/s` | `0.4228 s` | `7.83 MiB` |
| GCS Parquet load-only | `0.788 s` | `253,805.9 rows/s` | `0.3541 s` | `4.77 MiB` |
| psycopg3 `COPY FORMAT CSV` (4 workers via staging `UNLOGGED`) | `0.9822 s` | `203,630.1 rows/s` | `0.3834 s` | `6.25 MiB` |
| psycopg3 `COPY FORMAT BINARY` (empacotamento Python, 1 worker) | `11.9556 s` | `16,728.6 rows/s` | `11.7487 s` | `4.78 MiB` |
| psycopg3 `COPY FORMAT BINARY` (empacotamento Python, 4 workers) | `12.5612 s` | `15,922.0 rows/s` | `11.6105 s` | `16.51 MiB` |

Escalonamento de RSS em processo novo (batches de `5,000` linhas, `csv` com 1 worker, PG16):

| Linhas | RSS do processo | Pico Python | Duração |
|--------|-----------------|-------------|---------|
| `50,000` | `417.43 MiB` | `24.60 MiB` | `1.656 s` |
| `150,000` | `417.43 MiB` | `24.60 MiB` | `3.855 s` |
| `300,000` | `417.43 MiB` | `24.62 MiB` | `5.539 s` |

Escalonamento `tracemalloc` da fila limitada nos testes unitários (`test_arrow_streaming.py`, batches de `2,000` linhas):

| Linhas | Pico na fila | Pico rastreado |
|--------|--------------|----------------|
| `20,000` | `68,000 B` | `141,608 B` |
| `80,000` | `68,000 B` | `141,576 B` |
| `200,000` | `68,000 B` | `141,416 B` (`ratio_200k_to_20k = 0.999`) |

Por isso a política `auto` prioriza `adbc` e depois `csv` — nunca `binary` empacotado em Python por padrão. Além disso, o `COPY` paralelo ajuda a sobrepor latência de rede entre cliente e servidor, e não a acelerar uma escrita sintética em host único (onde o caminho com 1 worker tem menos sobrecarga de coordenação).
