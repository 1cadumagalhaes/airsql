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
| `source_uris` | `Sequence[str]` | Sim* | URIs do GCS (`gs://...`) para carga direta no BigQuery |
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

*Informe exatamente um entre `records` e `source_uris`. Argumentos explícitos no operador sobrescrevem os atributos herdados de `Table`.

**Campos de template (`template_fields`)**: `('destination_table_id', 'records', 'source_uris')`.
