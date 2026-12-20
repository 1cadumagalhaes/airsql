---
icon: lucide/arrow-right-left
description: "Mova dados entre PostgreSQL, BigQuery e Google Cloud Storage — quatro rotas, um operador para cada."
---

# Guia de Operadores de Transferência

O AirSQL fornece operadores para transferir dados entre diferentes sistemas, especialmente BigQuery, PostgreSQL e Google Cloud Storage.

## Visão Geral

Os operadores de transferência lidam com fluxos de ETL com validação integrada, conversão automática de formatos e tratamento de erros.

## Operadores Disponíveis

| Operador | Origem | Destino | Descrição |
|----------|--------|---------|-----------|
| [`BigQueryToPostgresOperator`](bigquery-to-postgres.md) | BigQuery | PostgreSQL | Transferência via GCS |
| [`PostgresToBigQueryOperator`](postgres-to-bigquery.md) | PostgreSQL | BigQuery | Transferência via GCS |
| [`PostgresToGCSOperator`](postgres-to-gcs.md) | PostgreSQL | GCS | Exportação para arquivos |
| [`GCSToPostgresOperator`](gcs-to-postgres.md) | GCS | PostgreSQL | Importação de arquivos |
| [`BigQueryCopyTableOperator`](bigquery-copy-load.md) | BigQuery | BigQuery | Cópia direta de tabelas no BigQuery |
| [`BigQueryLoadRecordsOperator`](bigquery-copy-load.md) | Registros / GCS | BigQuery | Carga de registros em memória ou URIs do GCS |
| [`MultiTransferOperator`](#multitransferoperator) | Múltiplas | Múltiplas | Executa um lote heterogêneo de transferências em uma task |

## Exemplo Rápido

```python
from airsql.transfers import PostgresToBigQueryOperator

transfer = PostgresToBigQueryOperator(
    task_id='export_to_bq',
    sql='SELECT * FROM orders WHERE date = {{ ds }}',
    destination_project_dataset_table='my-project.staging.orders',
    postgres_conn_id='postgres_default',
    gcs_bucket='temp-bucket',
)
```

## Recursos Comuns

### Modo Dry Run

Todos os operadores de transferência oferecem suporte ao modo dry run:

```python
transfer = PostgresToBigQueryOperator(
    task_id='test_transfer',
    sql='SELECT * FROM large_table',
    destination_project_dataset_table='project.staging.data',
    postgres_conn_id='postgres_default',
    gcs_bucket='temp-bucket',
    dry_run=True,
)
```

### Limpeza Automática

Arquivos temporários no GCS são removidos automaticamente:

```python
transfer = BigQueryToPostgresOperator(
    task_id='transfer',
    source_project_dataset_table='project.dataset.table',
    destination_table='staging.table',
    postgres_conn_id='postgres_default',
    gcs_bucket='temp-bucket',
    cleanup_temp_files=True,
)
```

### Tratamento de Erros

Lógica integrada de retentativas:

```python
from datetime import timedelta

transfer = PostgresToGCSOperator(
    task_id='export',
    sql='SELECT * FROM data',
    postgres_conn_id='postgres_default',
    bucket_name='export-bucket',
    object_name='data.csv',
    retries=3,
    retry_delay=timedelta(minutes=5),
)
```

Todos os operadores de transferência emitem Airflow `Asset`s por padrão (`emit_asset=True`) usando URIs no formato `airsql://{dialect}/{conn_id}/{fq_table}`.

### Operadores Complementares e Helpers

- `BigQueryCopyTableOperator`: copia uma ou mais tabelas (`source_tables`) diretamente para `destination_table` no BigQuery.
- `BigQueryLoadRecordsOperator`: carrega `records` em memória ou `source_uris` do GCS diretamente para `destination_table` no BigQuery.
- `MultiTransferOperator`: executa um lote heterogêneo de transferências (`transfers`) em uma única task, com checkpointing, concorrência limitada opcional, `on_item_failure='fail_fast' | 'continue'` e `**shared_defaults`; veja [`MultiTransferOperator`](#multitransferoperator).
- `lookback_where`: helper em `airsql` / `airsql.transfers` que gera predicados `WHERE` seguros para janelas incrementais em PostgreSQL e BigQuery.

## MultiTransferOperator

O `MultiTransferOperator` executa um lote heterogêneo de transferências (`bigquery_to_postgres`, `postgres_to_bigquery`, `gcs_to_postgres`, `postgres_to_gcs`) em uma única task do Airflow. Os padrões compartilhados são passados como argumentos nomeados e aplicados a todo item cuja direção os aceite; valores por item sobrescrevem os padrões compartilhados.

### Uso em Lote

```python
from airsql.transfers import MultiTransferOperator

batch = MultiTransferOperator(
    task_id='nightly_transfers',
    postgres_conn_id='postgres_default',
    gcp_conn_id='google_cloud_default',
    gcs_bucket='temp-bucket',
    on_item_failure='continue',
    dry_run=False,
    max_workers=1,
    durable=True,
    non_idempotent_retry_policy='fail',
    transfers=[
        {
            'direction': 'bigquery_to_postgres',
            'item_id': 'orders_bq_to_pg',
            'source_project_dataset_table': 'project.analytics.orders_{{ ds_nodash }}',
            'destination_table': 'warehouse.orders',
            'emit_asset': False,
        },
        {
            'direction': 'postgres_to_bigquery',
            'item_id': 'customers_pg_to_bq',
            'sql': "SELECT * FROM warehouse.customers WHERE date = '{{ ds }}'",
            'destination_project_dataset_table': 'project.staging.customers_{{ ds_nodash }}',
            'postgres_conn_id': 'postgres_reporting',
        },
        {
            'direction': 'gcs_to_postgres',
            'item_id': 'rates_gcs_to_pg',
            'bucket_name': 'source-bucket',
            'object_name': 'rates/{{ ds_nodash }}.csv',
            'target_table_name': 'warehouse.rates',
            'replace': True,
        },
        {
            'direction': 'postgres_to_gcs',
            'item_id': 'audit_pg_to_gcs',
            'sql': "SELECT * FROM warehouse.audit WHERE date = '{{ ds }}'",
            'bucket_name': 'export-bucket',
            'object_name': 'audit/{{ ds_nodash }}.csv',
        },
    ],
)
```

- **Apenas lista estática**: `transfers` deve ser uma sequência estática não vazia de mapeamentos. Um `XComArg` é rejeitado no momento do parse.
- **Validação no parse e em runtime**: chaves desconhecidas compartilhadas ou por item geram erro no parse. `direction` deve ser uma das quatro rotas, e `item_id` opcional deve ser uma string única de até 64 caracteres correspondendo a `[A-Za-z0-9._-]+`. Após a renderização de templates, a validação em runtime rejeita destinos duplicados normalizados em PostgreSQL, BigQuery ou GCS, valores `gcs_temp_path` duplicados normalizados e colisões de escrita GCS entre tipos no mesmo bucket antes de qualquer item executar.
- **Staging automático por item**: rotas com staging (`bigquery_to_postgres`, `postgres_to_bigquery`) sem `gcs_temp_path` explícito recebem um `gcs_temp_path` automático por item e escopado por tentativa, para que os itens não sobrescrevam os arquivos temporários uns dos outros.
- **Templates por item**: campos de template Jinja em cada item (SQL, nomes de tabela, nomes de objeto etc.) são renderizados individualmente com o contexto da task.
- **Assets e linhagem**: `emit_asset=True` (padrão) agrega e deduplica `inlets`/`outlets` dos operadores filhos e facets OpenLineage do lote. `inlets`/`outlets` explícitos na task são preservados.
- **Esquema de resultado**: a task retorna (e expõe via XCom) uma lista na ordem de entrada em que cada item contém `index`, `item_id`, `direction`, `task_id`, `destination`, `status`, `duration_seconds`, `dry_run`, `rows_loaded`, `summary`, `result` e `error`, além de `reason` em `'skipped'`. Com `on_item_failure='continue'`, as falhas são coletadas até o fim do lote, os resultados são publicados na chave XCom `multi_transfer_results` antes de levantar um `RuntimeError` agregado; `'fail_fast'` interrompe na primeira falha e levanta a exceção do operador filho.

### Advertências Operacionais

- Retentativa, alerta e granularidade de SLA passam a ser por instância de task, não por tabela: o lote é uma única task do Airflow.
- O Airflow emite `outlet_events` de `Asset` apenas quando a task inteira é bem-sucedida; portanto, um lote parcialmente bem-sucedido grava dados sem disparar eventos de asset.
- Uma task longa executa sob um único `execution_timeout`, heartbeat de worker e fronteira de reinício.
- Ideal para muitas tabelas estreitas; mantenha tabelas largas ou grandes como tasks individuais.
- Semânticas não idempotentes de `append` / `WRITE_APPEND` emitem avisos no parse e falham fechado em retentativa ambígua, a menos que configurado explicitamente.

### Checkpointing e Recuperação

- `durable=True` (padrão) persiste checkpoints limitados no `task_state_store` do Airflow `>= 3.3`, indexados pela identidade da task (excluindo `try_number` e isolando `map_index` para mapeamento dinâmico de tarefas), pela identidade do item (derivada automaticamente ou `item_id` explícito) e pela impressão digital do plano renderizado.
- Itens concluídos são restaurados sem replay. Nenhum payload de linhas ou segredo é persistido: erros/motivos/resultados escalares são limitados e padrões de credencial são mascarados, e resultados não escalares são omitidos.
- Mudanças no plano em uma retentativa levantam `CheckpointPlanMismatchError` sem alterar checkpoints armazenados. Evite colocar `{{ try_number }}` dentro de um `gcs_temp_path` explícito quando checkpoints estão habilitados, porque isso muda a impressão digital do plano renderizado a cada retentativa; omita `gcs_temp_path` para usar o staging automático escopado por tentativa, que é excluído da impressão digital.
- A retomada de filho adiado (`execute_complete`) retoma filhos adiados em um worker novo, preservando itens previamente concluídos (e itens previamente com falha sob `on_item_failure='continue'`); exige um `task_state_store` ativo ao retomar além do item 0.
- `non_idempotent_retry_policy='fail' | 'replay' | 'skip'` controla retentativas de itens não idempotentes. O padrão `'fail'` levanta `AmbiguousNonIdempotentRetryError` quando um item não idempotente `append` / `WRITE_APPEND` parou em `preparing`, `failed` ou `deferred` sem retomada; `'replay'` reexecuta com aviso de duplicação, e `'skip'` marca o item como pulado com motivo.
- O comportamento degrada de forma graciosa quando `durable=False`, o `task_state_store` está ausente ou o Airflow é `< 3.3`; os itens apenas executam sem retomada durável.

### Concorrência Limitada

- A execução sequencial é o padrão (`max_workers=1`) por compatibilidade. Ative com `max_workers=N` (um `int` positivo, por exemplo `max_workers=4`).
- Cada item usa instâncias de operador filho, hooks, conexões de banco e caminhos de staging isolados. Destinos duplicados e colisões de escrita GCS no mesmo bucket são rejeitados antes de o item 0 iniciar.
- As operações de contexto do Airflow permanecem estritamente na thread coordenadora: renderização de templates, checkpoints no `task_state_store`, publicações XCom, callbacks e publicação de assets. As threads worker recebem um proxy de contexto somente leitura imutável (`MappingProxyType`) sem os handles ativos de `ti`/`task_state_store`/`outlet_events`, e os `_render_hints` dos filhos são limpos de handles ativos.
- Os resultados são retornados na ordem de entrada independentemente da ordem de conclusão. `fail_fast`, `continue`, cancelamento cooperativo via `on_kill()` (sequencial e concorrente) e `BaseException` drenam o trabalho em andamento e fazem checkpoint dos itens confirmados, para que retentativas nunca reexecutem itens confirmados.
- Adiamento não suportado é rejeitado: `deferrable=True` combinado com `max_workers > 1` levanta `ValueError` antes de iniciar; use `max_workers=1` para itens deferrable.

### Orçamentos de Pool e Conexões

- Uma instância de task do `MultiTransferOperator` com `max_workers=W` ocupa 1 slot de task do Airflow por padrão (defina `pool_slots=W` para que o pool do Airflow contabilize os slots de banco concorrentes), enquanto abre até `W` conexões de banco simultâneas e `W` buffers de streaming concorrentes (`~W × conjunto de trabalho de uma transferência`).
- Regra de dimensionamento: `concurrent_tasks × max_workers <= database / PgBouncer connection budget`. Para PostgreSQL, reserve margem sob `max_connections` e contabilize outras cargas de DAG.

### Benchmark Medido de 30 Transferências no PostgreSQL 16

Carga e ambiente: 30 tabelas independentes `gcs_to_postgres` × 2.000 linhas cada (60.000 linhas no total, CSV, `replace=True`), `FakeGCSStore` em memória, PostgreSQL 16.16 (container `postgres:16-alpine`), Python 3.12.16, 2 vCPUs, 1 aquecimento + 3 execuções cronometradas por configuração em subprocessos isolados, contagem de conexões acompanhada via `PostgresHook.get_conn`.

| Configuração | Wall time mediano (s) | Wall time mín–máx (s) | Pico de conexões PG | Mediana de tracemalloc (MiB) | `ru_maxrss` do subprocesso (MiB) |
| --- | ---: | ---: | ---: | ---: | ---: |
| `serial_baseline_gcs_op` (30 `GCSToPostgresOperator` sequenciais) | 2.0684 | 1.5667–2.7220 | 1 | 0.126 (0.125–0.129) | 209.69 |
| `MultiTransferOperator(max_workers=1)` | 2.4401 | 2.1858–2.6506 | 1 | 0.700 (0.695–0.725) | 211.39 |
| `threaded_baseline_max_workers_4` (`ThreadPoolExecutor(max_workers=4)`) | 2.4942 | 1.6630–2.5817 | 4 | 0.340 (0.337–0.348) | 217.61 |
| `MultiTransferOperator(max_workers=4)` | 2.3442 | 2.0181–2.3918 | 4 | 0.698 (0.697–0.745) | 212.50 |

Neste container local com 2 vCPUs, GCS em memória (zero latência de rede remota) e `n=3` execuções, os intervalos de wall time se sobrepõem entre configurações e a contenção local de CPU/GIL limita o ganho de velocidade. Não é possível atribuir a pequena diferença de mediana entre serial e `max_workers=1` somente ao checkpointing, e `max_workers=4` não é mais rápido que serial nesta carga local em memória. Este benchmark **não** promete um ganho de velocidade fixo. O que ele comprova é o limite estrito de conexões (`1` vs `4`), a sobreposição concorrente equivalente a uma linha de base crua com threads (`2.3442 s` vs `2.4942 s`) e o overhead limitado de heap Python (`~0.70 MiB` rastreados vs `~210–218 MiB` de RSS de processo de linha de base). A vazão real depende da latência de I/O remota de GCS/BigQuery/banco e dos orçamentos de conexão disponíveis.

## Padrões de Transferência

### Pipeline Completo: PostgreSQL para BigQuery

```python
from airflow.sdk import dag
from airsql.transfers import PostgresToBigQueryOperator
from airsql.sensors import BigQuerySqlSensor


@dag(schedule='@daily')
def etl_pipeline():

    export = PostgresToBigQueryOperator(
        task_id='export_to_bq',
        sql='SELECT * FROM source WHERE date = {{ ds }}',
        destination_project_dataset_table='project.staging.data_{{ ds_nodash }}',
        postgres_conn_id='postgres_default',
        gcs_bucket='temp-bucket',
    )

    validate = BigQuerySqlSensor(
        task_id='validate_data',
        sql='SELECT COUNT(*) > 0 FROM project.staging.data_{{ ds_nodash }}',
        conn_id='bigquery_default',
    )

    export >> validate


etl_pipeline()
```

### Pipeline Completo: BigQuery para PostgreSQL

```python
from airflow.sdk import dag
from airsql.transfers import BigQueryToPostgresOperator
from airsql.sensors import PostgresSqlSensor


@dag(schedule='@daily')
def bq_to_pg_pipeline():

    transfer = BigQueryToPostgresOperator(
        task_id='bq_to_pg',
        source_project_dataset_table='project.analytics.data_{{ ds_nodash }}',
        destination_table='warehouse.daily_data',
        postgres_conn_id='postgres_default',
        gcs_bucket='temp-bucket',
    )

    validate = PostgresSqlSensor(
        task_id='validate_transfer',
        sql='SELECT COUNT(*) > 0 FROM warehouse.daily_data WHERE date = {{ ds }}',
        conn_id='postgres_default',
    )

    transfer >> validate


bq_to_pg_pipeline()
```
