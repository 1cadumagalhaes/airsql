---
description: "Copie tabelas no BigQuery diretamente ou carregue registros Python e URIs do GCS com herança de metadados de Table."
---

# Cópia e Carga no BigQuery

O `BigQueryCopyTableOperator` copia uma ou mais tabelas diretamente dentro do BigQuery, e o `BigQueryLoadRecordsOperator` carrega sequências de registros Python em memória ou URIs do GCS diretamente em uma tabela BigQuery.

## BigQueryCopyTableOperator

```python
from airsql import Table
from airsql.transfers import BigQueryCopyTableOperator

src = Table(
    conn_id='bigquery_conn',
    table_name='p1.raw.events',
    location='EU',
    db_type='bigquery',
)
dst = Table(
    conn_id='bigquery_conn',
    table_name='p1.mart.events',
    location='EU',
    db_type='bigquery',
)

copy_task = BigQueryCopyTableOperator(
    task_id='copy_events',
    source_tables=[src],
    destination_table=dst,
    write_disposition='WRITE_TRUNCATE',
)
```

### Parâmetros

| Parâmetro | Tipo | Obrigatório | Descrição |
|-----------|------|-------------|-----------|
| `source_tables` | `Table \| str \| Sequence[Table \| str]` | Sim | Uma ou mais tabelas de origem no BigQuery |
| `destination_table` | `Table \| str` | Sim | Tabela de destino no BigQuery |
| `gcp_conn_id` | `str \| None` | Não | Herda `destination_table.conn_id`, depois a primeira `Table` de `source_tables`, senão `'google_cloud_default'` |
| `location` | `str \| None` | Não | Herda `destination_table.location`, depois `Table.location` único entre `source_tables`, senão `extra.location` da conexão → `'us-central1'` |
| `write_disposition` | `str` | Não | `WRITE_TRUNCATE`, `WRITE_APPEND` ou `WRITE_EMPTY` (padrão: `'WRITE_TRUNCATE'`) |
| `create_disposition` | `str` | Não | `CREATE_IF_NEEDED` ou `CREATE_NEVER` (padrão: `'CREATE_IF_NEEDED'`) |
| `emit_asset` | `bool` | Não | Emitir `inlets`/`outlets` de `Asset` do Airflow (padrão: `True`) |
| `dry_run` | `bool` | Não | Simular sem executar o job de cópia no BigQuery (padrão: `False`) |
| `job_timeout_ms` | `int \| None` | Não | Timeout do job no BigQuery em milissegundos |
| `deferrable` | `bool` | Não | Liberar o slot do worker enquanto o BigQuery executa o job remoto (padrão: `False`) |
| `durable` | `bool` | Não | Habilitar checkpoints no `task_state_store` do Airflow 3.3+ e reconciliação por `job_id` determinístico (padrão: `True`) |
| `poll_interval` | `float` | Não | Intervalo de polling do trigger em segundos quando `deferrable=True` (padrão: `4.0`) |
| `cancel_on_kill` | `bool` | Não | Cancelar o job remoto no BigQuery quando a task é encerrada ou atinge timeout (padrão: `True`) |

**Campos de template (`template_fields`)**: `('source_table_ids', 'destination_table_id')`.

## BigQueryLoadRecordsOperator

```python
from airsql import Table
from airsql.enums import PartitionType
from airsql.transfers import BigQueryLoadRecordsOperator

dst = Table(
    conn_id='bigquery_conn',
    table_name='analytics.events',
    location='EU',
    schema_fields=[
        {'name': 'id', 'type': 'INT64', 'mode': 'REQUIRED'},
        {'name': 'event_date', 'type': 'DATE'},
    ],
    partition_by='event_date',
    partition_type=PartitionType.DAY,
    cluster_by=['id'],
    db_type='bigquery',
)

load_task = BigQueryLoadRecordsOperator(
    task_id='load_events',
    destination_table=dst,
    records=[{'id': 1, 'event_date': '2026-01-15'}],
)
```

### Parâmetros

| Parâmetro | Tipo | Obrigatório | Descrição |
|-----------|------|-------------|-----------|
| `destination_table` | `Table \| str` | Sim | Tabela de destino no BigQuery |
| `records` | `Sequence[Mapping] \| XComArg \| str` | Sim* | Lista de registros em memória (ou referência Jinja/XCom) |
| `source_uris` | `ObjectStoragePath \| Sequence[str \| ObjectStoragePath]` | Sim* | URIs do GCS (`gs://...`/`gcs://...`) ou `ObjectStoragePath` para carga no BigQuery |
| `source_paths` | `ObjectStoragePath \| str \| Path \| Sequence[...]` | Sim* | Caminho(s) portátil(is) de origem (normalizado em `source_uris`; mutuamente exclusivo com `records` e `source_uris`) |
| `storage_conn_id` | `str \| None` | Não | ID de conexão do Airflow resolvido em runtime para origens `ObjectStoragePath` / não-GCS quando não estiver embutido |
| `source_format` | `str` | Não | Formato de origem no BigQuery (padrão: `'NEWLINE_DELIMITED_JSON'`) |
| `gcp_conn_id` | `str \| None` | Não | Herda `destination_table.conn_id` quando `Table`, senão `'google_cloud_default'` |
| `location` | `str \| None` | Não | Herda `destination_table.location`, senão `extra.location` da conexão → `'us-central1'` |
| `schema_fields` | `Sequence[Mapping]` | Não | Herda `destination_table.schema_fields` quando omitido |
| `partition_by` | `str \| None` | Não | Herda `destination_table.partition_by` quando omitido |
| `partition_type` | `str \| None` | Não | Herda `destination_table.partition_type.value` quando omitido, senão `'DAY'` |
| `cluster_fields` | `Sequence[str] \| None` | Não | Herda `destination_table.cluster_by` quando omitido |
| `write_disposition` | `str` | Não | `WRITE_TRUNCATE`, `WRITE_APPEND` ou `WRITE_EMPTY` (padrão: `'WRITE_TRUNCATE'`) |
| `create_disposition` | `str` | Não | `CREATE_IF_NEEDED` ou `CREATE_NEVER` (padrão: `'CREATE_IF_NEEDED'`) |
| `emit_asset` | `bool` | Não | Emitir `inlets`/`outlets` de `Asset` do Airflow (padrão: `True`) |
| `dry_run` | `bool` | Não | Simular sem executar o job de carga no BigQuery (padrão: `False`) |
| `job_timeout_ms` | `int \| None` | Não | Timeout do job no BigQuery em milissegundos |
| `deferrable` | `bool` | Não | Liberar o slot do worker enquanto o BigQuery executa o job remoto (padrão: `False`) |
| `durable` | `bool` | Não | Habilitar checkpoints no `task_state_store` do Airflow 3.3+ e reconciliação por `job_id` determinístico (padrão: `True`) |
| `poll_interval` | `float` | Não | Intervalo de polling do trigger em segundos quando `deferrable=True` (padrão: `4.0`) |
| `cancel_on_kill` | `bool` | Não | Cancelar o job remoto no BigQuery quando a task é encerrada ou atinge timeout (padrão: `True`) |

*Informe exatamente um entre `records`, `source_uris` ou `source_paths`. Argumentos explícitos no operador sobrescrevem os atributos herdados de `Table`.

**Campos de template (`template_fields`)**: `('destination_table_id', 'records', 'source_uris')`. (`source_paths` é normalizado em `source_uris` na inicialização.)

## Caminhos Portáteis com `ObjectStoragePath`

O `airsql.File` continua reservado para templates SQL, enquanto `airflow.sdk.ObjectStoragePath` é a fronteira portátil para E/S de arquivos nas transferências.

- **Carga nativa por URI no GCS**: origens `gs://` e `gcs://` (sem filesystem `fsspec` customizado nem opções extras de armazenamento anexadas) preservam jobs nativos `load_table_from_uri` do BigQuery com suporte a `deferrable=True` e `durable=True`. `gcs://` é normalizado para `gs://`, prefixos `conn_id@` são removidos das URIs de `Asset` e fingerprints, e a carga nativa no BigQuery usa `gcp_conn_id`.
- **Carga via streaming fora do GCS**: `file://`, `s3://`, `abfs://` e outros esquemas não-GCS expandem wildcards e enviam dados via `load_table_from_file`. Em cargas multiarquivo não-GCS, o arquivo `0` aplica `write_disposition`/`create_disposition` e os arquivos seguintes executam de forma síncrona com `WRITE_APPEND`/`CREATE_IF_NEEDED` (cada um registrado em `phase_key=f'file_{idx}'`). `deferrable=True` é rejeitado (`ValueError`) quando múltiplos arquivos não-GCS são expandidos.
- **Cargas mistas proibidas**: misturar URIs nativas do GCS com caminhos não-GCS na mesma carga lança `ValueError`; em listas com templates Jinja, a validação fica para o render em runtime.
- **`Asset` inlets**: strings `source_paths` sem esquema, relativas ou apenas com template (sem `://`) ignoram a inferência automática de `Asset` inlet no parse da DAG para evitar resolver o CWD do host.

```python
from airflow.sdk import ObjectStoragePath
from airsql.transfers import BigQueryLoadRecordsOperator

# Carga nativa do GCS (suporta deferrable=True e durable=True)
gcs_load = BigQueryLoadRecordsOperator(
    task_id='load_gcs_path',
    destination_table='analytics.events',
    source_uris=ObjectStoragePath('gs://data-bucket/events/{{ ds }}/*.jsonl'),
    deferrable=True,
)

# Carga portátil em streaming a partir do S3 via load_table_from_file
s3_load = BigQueryLoadRecordsOperator(
    task_id='load_s3_path',
    destination_table='analytics.events',
    source_paths='s3://analytics-bucket/events/{{ ds }}/events.jsonl',
    storage_conn_id='aws_default',
)
```

### Esquemas de URI Suportados e Extras de Provedor

| Esquema(s) | Provedor e Filesystem | Instalação / Extra |
|------------|-----------------------|--------------------|
| `file` | `fsspec` embutido (`LocalFileSystem`) | Nenhum provedor cloud extra necessário |
| `gs`, `gcs` | `apache-airflow-providers-google` + `gcsfs` | `uv add "airsql[google]"` (ou `pip install "airsql[google]"`) — carga nativa por URI no BigQuery |
| `s3`, `s3a` | `apache-airflow-providers-amazon` + `s3fs` | `uv add apache-airflow-providers-amazon s3fs` (ou `pip install "apache-airflow-providers-amazon[s3fs]"`) |
| `abfs`, `abfss`, `wasb`, `wasbs`, `az` | `apache-airflow-providers-microsoft-azure` + `adlfs` | `uv add apache-airflow-providers-microsoft-azure adlfs` (ou `pip install "apache-airflow-providers-microsoft-azure" adlfs`) |
| `memory` | `fsspec` embutido (`MemoryFileSystem`) | Registrar via `airflow.sdk.io.attach('memory', fs=MemoryFileSystem())` |

Quando o pacote do provedor ou filesystem não está disponível em runtime, o AirSQL lança `MissingStorageProviderError` (subclasse de `ImportError`) com o comando exato de instalação.

## Execução Deferrable, Recuperação e Outlets

- Ambos os operadores suportam `deferrable=True` (em `BigQueryLoadRecordsOperator`, tanto para `records` quanto para `source_uris`), reutilizando `BigQueryInsertJobTrigger` e preservando `job_id`, `project_id`, `location` e o prazo restante (`execution_timeout` / `job_timeout_ms`) na retomada em um novo worker.
- `deferrable=False`, `dry_run=True` e cargas com `records=[]` permanecem síncronos e nunca fazem defer.
- Com `durable=True` no Airflow 3.3+, checkpoints no `task_state_store` (sem credenciais nem payloads brutos de `records`) e `job_id` determinístico permitem reconectar a jobs ativos e recuperar jobs concluídos sem append duplo. Veja mais detalhes em [Execução Deferrable no BigQuery e Recuperação Durável](../query/index.md#execucao-deferrable-no-bigquery-e-recuperacao-duravel).
- `cancel_on_kill` só é repassado para `BigQueryInsertJobTrigger` quando a versão instalada de `apache-airflow-providers-google` aceita o parâmetro.
- Exatamente um outlet de `Asset` do Airflow é emitido no sucesso final da task (zero em defer, erro, cancelamento ou timeout).
