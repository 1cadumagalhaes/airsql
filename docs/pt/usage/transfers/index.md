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
| [`MultiTransferTaskGroup`](#modo-watcher-multitransfertaskgroup) / [`build_multi_transfer`](#modo-watcher-multitransfertaskgroup) | Múltiplas | Múltiplas | Topologia opt-in com produtor e um sensor watcher por item, assets e fan-out por tabela |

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

Quando `dry_run=True` (ou quando `BigQueryLoadRecordsOperator(records=[])` executa sem registros), o AirSQL suprime os auto-outlets gerenciados pelo AirSQL antes de retornar, garantindo que **zero** eventos de asset do AirSQL sejam emitidos e que DAGs consumidoras agendadas por `Asset` **não** sejam disparadas — inclusive com destinos usando templates Jinja. `outlets` explícitos fornecidos por você são preservados intactos, sem métricas fabricadas do AirSQL. Em contrapartida, uma escrita real que afeta zero linhas (`dry_run=False`, `rows_loaded=0`) **emite** um `AssetEvent` com `rows: 0`.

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

### Operadores Complementares e Helpers

- **Contrato canônico de Asset URI (`emit_asset=True`)**: Todos os operadores de transferência emitem `inlets`/`outlets` de `Asset` do Airflow por padrão (`emit_asset=True`) usando o formato canônico e determinístico **`airsql://database/<conn_id>/<fq_table>`** — idêntico ao de `Table.as_asset()` em todos os decorators SQL e operadores de transferência, calculado sem chamar `BaseHook.get_connection()`.
    - *Migração de URIs legadas*: Versões anteriores podiam emitir URIs prefixadas por dialeto (`airsql://postgres/...`, `airsql://bigquery/...`). DAGs consumidoras agendadas por strings literais devem migrar para `Table(...).as_asset()` ou `airsql://database/<conn_id>/<fq_table>`; o parser interno do OpenLineage (`_parse_asset_uri`) mantém retrocompatibilidade com URIs legadas prefixadas por dialeto.
- **Métricas de escrita em `outlet_events[asset].extra`**: Escritas reais bem-sucedidas anexam métricas medidas de `operation`, `rows` (`rows_extracted` no `PostgresToGCSOperator`, `rows_loaded` nos operadores de carga e escrita), `duration` e `bytes` (quando disponível via `bytes_processed` ou `file_size_mb`). Texto SQL, segredos/credenciais (mascarados) e valores padrão não medidos nunca são emitidos.
- **Chaves lógicas de partição em assets (`asset_partition_key`)**: Os operadores de transferência (`GCSToPostgresOperator`, `PostgresToGCSOperator`, `BigQueryToPostgresOperator`, `PostgresToBigQueryOperator`, `BigQueryCopyTableOperator` e `BigQueryLoadRecordsOperator`) aceitam o parâmetro opt-in `asset_partition_key` (`str`, template Jinja, `Sequence[str]`, callable de 1 argumento `(context) -> str | Sequence[str] | None`, ou `None` por padrão). Exige Apache Airflow `>= 3.4.0` (`apache-airflow-task-sdk >= 1.4.0`; levanta `UnsupportedAirflowPartitioningError` em versões anteriores), é estritamente separado de `partition_by`/`partition_column` e é suprimido em `dry_run=True` e no-ops `BigQueryLoadRecordsOperator(records=[])` (sem invocar callables). Veja [Chaves Lógicas de Partição em Assets](../../core-concepts.md#chaves-logicas-de-particao-em-assets) e [Alinhamento de Partições de Múltiplas Fontes](../../core-concepts.md#alinhamento-de-particoes-de-multiplas-fontes).
- **OpenLineage opcional e *lazy* (`airsql[openlineage]`)**: Quando instalado, emite `Dataset` e facets de esquema (`SchemaDatasetFacet`) nos operadores de transferência baseados em cursor bruto sem importar `openlineage` no parsing da DAG, removendo incondicionalmente URIs transitórias de staging (`_airsql_xstg_*`, `_airsql_xjoin_*`) tanto de `inlets`/`outlets` inferidos quanto explícitos.
- `BigQueryCopyTableOperator`: copia uma ou mais tabelas (`source_tables`) diretamente para `destination_table` no BigQuery.
- `BigQueryLoadRecordsOperator`: carrega `records` em memória ou `source_uris` do GCS diretamente para `destination_table` no BigQuery.
- `MultiTransferOperator`: executa um lote heterogêneo de transferências (`transfers`) em uma única task, com checkpointing, concorrência limitada opcional, `on_item_failure='fail_fast' | 'continue'` e `**shared_defaults`; veja [`MultiTransferOperator`](#multitransferoperator).
- `lookback_where`: helper em `airsql` / `airsql.transfers` que gera predicados `WHERE` seguros para janelas incrementais em PostgreSQL e BigQuery.

## Roteamento Baseado em Capacidades a partir de Operadores SQL

Decorators `@sql.*` de escrita em tabela e `SQLToTableOperator` com conexões de origem e destino distintas são roteados automaticamente pelo planner de capacidades em vez de sempre recorrerem ao streaming limitado. A rota selecionada depende das capacidades declaradas, do modo de escrita, das restrições de recursos, das estimativas de tamanho e das rotas de staging configuradas; veja a matriz completa de precedência e as garantias em [Roteamento Automático de Estratégia Cross-Connection](../query/index.md#roteamento-automatico-de-estrategia-cross-connection).

| Estratégia selecionada | Caminho concreto de execução |
| --- | --- |
| `bq_to_pg_direct_arrow` | Delega para `BigQueryToPostgresOperator(transfer_mode='direct_arrow')` |
| `bq_to_pg_gcs_staging` | Delega para `BigQueryToPostgresOperator(transfer_mode='gcs_staging')` usando o bucket de staging selecionado, caminhos temporários escopados por tentativa e `cleanup_temp_files=True` |
| `pg_to_bq_gcs_staging` | Delega para `PostgresToBigQueryOperator` usando o bucket de staging selecionado, caminhos temporários escopados por tentativa e `cleanup_temp_files=True` |
| `object_storage_staged` | Transmite pelo caminho de staging Parquet em `ObjectStoragePath` (mecânica de `@sql.export`/`@sql.load`) usando a rota de staging selecionada |
| `bounded_generic` | Executa o writer de streaming limitado entre conexões (`#41`) com estimativas incrementais de linhas |

Os operadores filhos delegados preservam paridade com os operadores de transferência explícitos: os modos de escrita são mapeados para os argumentos nativos do operador de transferência (por exemplo `replace`/`truncate`/`reader_safe`/`merge`/`delete_insert` para BigQuery→PostgreSQL e `write_disposition` para PostgreSQL→BigQuery), contratos de esquema e tamanhos de lote são repassados onde houver suporte, a emissão de assets do filho é desabilitada enquanto o operador SQL externo emite seu próprio outlet, e o rastreamento automático de tabelas temporárias é preservado. Configure o comportamento com as opções *keyword-only* compartilhadas `batch_size`, `staging_path`, `staging_routes`, `planner_policy`, `source_capabilities`, `target_capabilities`, `schema_contract`, `estimated_rows` e `estimated_bytes`.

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
- **Assets e linhagem**: `emit_asset=True` (padrão) agrega e deduplica `inlets`/`outlets` dos operadores filhos e facets OpenLineage do lote (removendo incondicionalmente URIs transitórias `_airsql_xstg_*` e `_airsql_xjoin_*`). Em lotes mistos (como `on_item_failure='continue'` com `fail_on_item_failure=False`, ou lotes com itens `dry_run=True` ou pulados), o `MultiTransferOperator` publica métricas de escrita em `outlet_events[asset].extra` **somente** para itens bem-sucedidos que não sejam dry-run e suprime auto-outlets do AirSQL para itens com falha, pulados ou em dry-run. `asset_partition_key` é aceito tanto como padrão compartilhado quanto por item, e é emitido **somente** para itens bem-sucedidos fora de dry-run (nunca para itens com falha, pulados ou em dry-run). `inlets`/`outlets` explícitos na task são preservados intactos.
- **Esquema de resultado**: a task retorna (e expõe via XCom) uma lista na ordem de entrada em que cada item contém `index`, `item_id`, `direction`, `task_id`, `destination`, `status`, `duration_seconds`, `dry_run`, `rows_loaded`, `summary`, `result` e `error`, além de `reason` em `'skipped'`. Com `on_item_failure='continue'`, as falhas são coletadas até o fim do lote, os resultados são publicados na chave XCom `multi_transfer_results` antes de levantar um `RuntimeError` agregado; `'fail_fast'` interrompe na primeira falha e levanta a exceção do operador filho.

### Advertências Operacionais

- Retentativa, alerta e granularidade de SLA passam a ser por instância de task, não por tabela: o lote é uma única task do Airflow.
- O Airflow emite `outlet_events` de `Asset` apenas quando a task inteira é bem-sucedida; portanto, um lote parcialmente bem-sucedido que falha (`fail_on_item_failure=True` ou `on_item_failure='fail_fast'`) grava dados sem emitir eventos de asset (zero eventos emitidos). Quando um lote misto conclui com sucesso como task (`fail_on_item_failure=False`), apenas os itens bem-sucedidos fora de dry-run emitem auto-outlets e métricas de escrita.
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

#### Impressão Digital de Planos de Execução

A recuperação de jobs (`#56`) e o checkpointing do `MultiTransferOperator` (`#58`) agora usam um fingerprint SHA-256 versionado de `airsql.planner` (`PLAN_FINGERPRINT_VERSION = 1`, `PLAN_FINGERPRINT_SCHEMA = 'airsql.execution_plan_fingerprint.v1'`, `PLAN_FINGERPRINT_ALGORITHM = 'sha256'`), substituindo o hashing ad-hoc anterior:

- **Componentes rastreados (`PlanComponent`)**: sete dimensões nomeadas compõem o digest do plano — `sql`, `bindings`, `schema`, `policy`, `engine`, `write_mode` e `artifacts`. A normalização semântica de SQL (`normalize_semantic_sql`) remove espaços em branco e comentários apenas fora de literais e identificadores, trata `#` como comentário no BigQuery vs. operador `#` no PostgreSQL e aplica fallback conservador sob `EngineKind.UNKNOWN` para evitar colisões entre dialetos.
- **Diagnósticos estruturados de divergência**: quando um plano muda entre tentativas, `CheckpointPlanMismatchError` expõe `.comparison` (`PlanComparison`) e `.changed_components`. Na recuperação de jobs, definir `reject_on_plan_mismatch=True` levanta `RecoveryPlanMismatchError`; caso contrário, checkpoints antigos são ignorados e o diff é anexado em `ReconciledJob.plan_mismatch`. Para manter o armazenamento compacto, o checkpoint de plano permanece limitado sem `component_digests`, enquanto os checkpoints de item armazenam `short_component_digests` (prefixos hexadecimais de `16` caracteres) e preservam o prefixo de chave da v0.22 para fail-closed em upgrades no meio da execução.
- **Proteção de segredos**: valores serializados e diagnósticos passam por `redact_secrets` e respeitam `SensitiveParameterPolicy` — `HASH` (padrão) gera hash determinístico dos valores sensíveis, `EXCLUDE` omite as chaves e `REDACT` substitui os valores por `'[REDACTED]'`. Nenhuma credencial crua, token, bloco PEM ou senha de URI aparece em payloads serializados ou mensagens de erro.
- **Separação de identidade em 3 vias**: o AirSQL distingue `DefinitionIdentity` (a transformação estática), `ExecutionPlanFingerprint` (o plano concreto renderizado para retentativas e aprovações) e `RunFreshnessIdentity` (`dag_id`, `run_id`, `task_id`, `map_index`, `logical_date`, `data_interval_start`, `data_interval_end` e `source_freshness`, excluindo `try_number`). **SQL ou impressão digital de plano idênticos NUNCA pulam uma nova execução de DAG** — a reutilização é estritamente escopada à mesma execução e `map_index` quando a política permite.
- **Aprovação HITL (pronta para `#73`)**: `create_approval_token` e `verify_approval_token` vinculam aprovações humanas ao digest do plano, versão, componentes e identidade opcional de execução/freshness, retornando `ApprovalStatus` estruturado (`VALID`, `STALE_PLAN`, `VERSION_MISMATCH`, `EXPIRED`, `RUN_MISMATCH`, `MAP_INDEX_MISMATCH`, `FRESHNESS_MISMATCH`, `INVALID_TOKEN`). Sem `secret_key`, `token_id` atua apenas como checksum de integridade; quando precisar de autenticidade criptográfica, passe um `secret_key` não vazio (`bytes`) para assinatura HMAC-SHA256.

Consulte a [Referência da API de Operadores](../../reference/operators.md#capacidades-e-politicas-do-planner) para a lista completa de tipos e funções de fingerprinting.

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

### Modo Watcher (`MultiTransferTaskGroup`)

Além da execução padrão em task única, o AirSQL oferece uma topologia **opt-in** de watcher: uma task produtora executa o lote e cada item ganha um sensor leve `MultiTransferWatcherSensor` no grafo da DAG. Use `MultiTransferTaskGroup` diretamente ou `build_multi_transfer(..., execution_mode=MultiTransferExecutionMode.WATCHER)`.

#### Padrão Econômico em Custo

A execução em task única (`MultiTransferOperator` ou `execution_mode='single_task'`) continua sendo o padrão mais barato: uma única task emite os `Asset`s por tabela e os datasets OpenLineage a partir de uma única execução, sem sensores extras, sem despertares adicionais de worker e sem pods adicionais. Opte pela topologia watcher quando precisar de visibilidade por tabela no grafo da DAG, fan-out downstream por tabela ou retentativa por item.

#### Topologia Watcher Opt-in

- Uma task produtora executa as transferências concorrentemente com `max_workers=N`, `emit_asset=False` e `publish_item_xcom=True`. Não existem arestas `producer >> watcher`: os sensores acompanham a conclusão observando XComs e o estado do produtor.
- N sensores leves `MultiTransferWatcherSensor` acompanham a conclusão por item via chaves XCom limitadas e mascaradas (`airsql_mt_item_<item_id>`).
- Cada watcher concluído emite outlets `Asset` e datasets OpenLineage por tabela e habilita fan-out downstream por tabela com `group.watchers['...'] >> ...` ou `group['...']`.
- O produtor mantém `inlets` e `outlets` vazios (`emit_asset=False`); a união de `inlets`/`outlets` dos watchers e as facets OpenLineage coincidem com o `MultiTransferOperator` em task única, respeitando `emit_asset=False` por item.

#### Exemplo Completo com `MultiTransferTaskGroup`

```python
from airflow.sdk import dag
from airsql.transfers import MultiTransferTaskGroup, PostgresToBigQueryOperator


@dag(schedule='@daily')
def nightly_transfers_dag():
    group = MultiTransferTaskGroup(
        group_id='nightly_transfers',
        postgres_conn_id='postgres_default',
        gcp_conn_id='google_cloud_default',
        gcs_bucket='temp-bucket',
        max_workers=4,
        on_item_failure='continue',
        fail_producer_on_item_failure=False,
        producer_executor='KubernetesExecutor',
        watcher_executor='CeleryExecutor',  # ou 'LocalExecutor'
        producer_executor_config={'image': 'my-registry/airsql-worker:latest'},
        watcher_executor_config={'queue': 'default'},
        producer_kwargs={'retries': 0},
        watcher_kwargs={'retries': 2},
        deferrable=True,
        start_from_trigger=True,
        transfers=[
            {
                'direction': 'bigquery_to_postgres',
                'item_id': 'orders_bq_to_pg',
                'source_project_dataset_table': 'project.analytics.orders_{{ ds_nodash }}',
                'destination_table': 'warehouse.orders',
            },
            {
                'direction': 'gcs_to_postgres',
                'item_id': 'rates_gcs_to_pg',
                'bucket_name': 'source-bucket',
                'object_name': 'rates/{{ ds_nodash }}.csv',
                'target_table_name': 'warehouse.rates',
                'replace': True,
            },
        ],
    )

    followup = PostgresToBigQueryOperator(
        task_id='sync_orders_downstream',
        sql='SELECT * FROM warehouse.orders',
        destination_project_dataset_table='project.staging.orders_synced_{{ ds_nodash }}',
        postgres_conn_id='postgres_default',
        gcs_bucket='temp-bucket',
    )

    # Fan-out downstream por tabela: equivalente a group['orders_bq_to_pg']
    group.watchers['orders_bq_to_pg'] >> followup


nightly_transfers_dag()
```

Exemplo conciso com `build_multi_transfer`:

```python
from airsql.transfers import build_multi_transfer, MultiTransferExecutionMode

group = build_multi_transfer(
    task_id='nightly_transfers',
    execution_mode=MultiTransferExecutionMode.WATCHER,
    postgres_conn_id='postgres_default',
    gcp_conn_id='google_cloud_default',
    max_workers=4,
    on_item_failure='continue',
    fail_producer_on_item_failure=False,
    producer_executor='KubernetesExecutor',
    watcher_executor='LocalExecutor',
    producer_executor_config={'image': 'my-registry/airsql-worker:latest'},
    watcher_executor_config={},
    producer_kwargs={'retries': 0},
    watcher_kwargs={'retries': 2},
    transfers=[
        {
            'direction': 'gcs_to_postgres',
            'item_id': 'rates_gcs_to_pg',
            'bucket_name': 'source-bucket',
            'object_name': 'rates/{{ ds_nodash }}.csv',
            'target_table_name': 'warehouse.rates',
            'replace': True,
        },
        {
            'direction': 'gcs_to_postgres',
            'item_id': 'customers_gcs_to_pg',
            'bucket_name': 'source-bucket',
            'object_name': 'customers/{{ ds_nodash }}.csv',
            'target_table_name': 'warehouse.customers',
            'replace': True,
        },
    ],
)
```

- Em `execution_mode='single_task'`, `build_multi_transfer` rejeita com `ValueError` os argumentos exclusivos de watcher (`producer_executor`, `watcher_executor`, `producer_executor_config`, `watcher_executor_config`, `start_from_trigger`, `fail_producer_on_item_failure`, `producer_kwargs`, `watcher_kwargs`, `poke_interval`, `timeout`, `producer_task_id`, `watcher_task_id_prefix`, `prefix_group_id`, `parent_group`, `tooltip` e `ui_color` fora dos padrões).
- O comportamento de `deferrable` depende do modo de execução:
    - Em `execution_mode='single_task'`, `deferrable` é encaminhado como padrão compartilhado de transferência e validado contra os parâmetros aceitos pelas direções, portanto só é aceito quando alguma direção em `transfers` o declara (e levanta `ValueError` quando combinado com `max_workers > 1`).
    - Em `execution_mode='watcher'` (`MultiTransferTaskGroup`), `deferrable` (padrão `True`) é um parâmetro explícito do sensor watcher que controla se os watchers são adiados para o triggerer, sendo sempre aceito independentemente das direções.
- Em modo watcher, `on_item_failure` tem padrão `'continue'` (e `fail_producer_on_item_failure` não informado segue `on_item_failure == 'fail_fast'`), enquanto `execution_mode='single_task'` tem padrão `on_item_failure='fail_fast'`.

#### Início Direto pelo Triggerer (`start_from_trigger=True`)

Por padrão (`start_from_trigger=None`), os sensores watcher habilitam `start_from_trigger=True` automaticamente quando `deferrable=True` no Airflow 2.10+ e 3.x (com `StartTriggerArgs` disponível), iniciando diretamente no triggerer sem subir um worker ou pod frio apenas para chamar `defer()`. A configuração sobrevive ao round-trip de `DagSerialization` (o trigger é reconstruído a partir de kwargs serializáveis). Em versões anteriores do Airflow, manter `start_from_trigger=None` (ou definir `start_from_trigger=False` / `deferrable=False`) faz fallback gracioso para o caminho normal de execução/polling; passar `start_from_trigger=True` explícito sem `StartTriggerArgs` ou com `deferrable=False` levanta `ValueError`.

#### Retentativa por Item (`try_number > 1`)

- Em uma retentativa (`try_number > 1`), o trigger emite `retry_fallback` imediatamente (e `execute()` / `execute_complete()` também protegem `try_number > 1`) para que **apenas a transferência que falhou seja reexecutada** — nunca o lote inteiro nem os itens irmãos.
- O fallback usa staging isolado e escopado por tentativa (`temp/multi_transfer_watcher/...`), força `deferrable=False` nas configs do operador filho (convertendo qualquer `TaskDeferred` inesperado em `AirflowException`), propaga `on_kill()` ao filho ativo e retorna um dict com esquema compatível e `fallback_executed=True` (note que `task_id` é `<watcher>_item_<n>`).
- **Advertência de coordenação de retentativas:** ao depender de retentativas por watcher (`watcher_kwargs={'retries': 2}`), configure `producer_kwargs={'retries': 0}`. Caso contrário, uma retentativa do produtor e o fallback do watcher podem executar o mesmo item duas vezes. Observe também que a retentativa do watcher vai direto ao fallback, sem rechecar se o produtor já concluiu o item após erro de trigger ou timeout.

#### Skip, Falha e Crash do Produtor, Cancelamento e Reutilização de Checkpoint (`#58`)

- Quando o produtor entra em estado terminal, o trigger recheca o XCom do item e também os XComs de fallback do lote (`multi_transfer_results` e `return_value`), evitando corridas de visibilidade de XCom.
- Estados tratados: `producer_skipped` (skip), `producer_failed` (falha), `missing_result` (falha), `timeout` (`AirflowSensorTimeout`, ou skip com `soft_fail=True`) e erros de trigger com credenciais mascaradas.
- Reutilização de checkpoint (`#58`): na retentativa do produtor, itens concluídos restaurados do `task_state_store` são republicados via XCom com `from_checkpoint=True`, sem reexecução.
- Cancelamento cooperativo (`on_kill()`): o produtor publica payloads `'cancelled'` com a flag `not_started` precisa e levanta `AirflowException` mesmo com `fail_on_item_failure=False`. No fallback não idempotente (`append` / `WRITE_APPEND`), aplica-se `non_idempotent_retry_policy='fail' | 'replay' | 'skip'` — a ambiguidade só é ignorada quando o status anterior é `'cancelled'` e `not_started=True`.

#### Paridade de Assets e OpenLineage

`producer.inlets` e `producer.outlets` permanecem vazios (`emit_asset=False`). A união de `inlets`/`outlets` dos watchers e as facets OpenLineage coincidem com as do `MultiTransferOperator` em task única, respeitando `emit_asset=False` por item (um item com `emit_asset=False` não expõe assets no watcher) e removendo incondicionalmente URIs transitórias `_airsql_xstg_*` / `_airsql_xjoin_*`. Cada `MultiTransferWatcherSensor` publica métricas de escrita em `outlet_events[asset].extra` quando o item conclui uma escrita real com sucesso e suprime seu auto-outlet do AirSQL quando `dry_run=True` (preservando quaisquer `outlets` explícitos fornecidos por você). `asset_partition_key` funciona tanto como padrão compartilhado quanto por item, sendo emitido **somente** para itens bem-sucedidos fora de dry-run (nunca para itens com falha, pulados ou em dry-run).

!!! warning "Advertência sobre KubernetesExecutor"
    Mesmo com `start_from_trigger=True`, o Airflow **ainda cria um pod Kubernetes para o `execute_complete()` de cada watcher** quando o trigger dispara. O despertar simultâneo de muitos consumidores pode gargalar o agendamento de pods e a alta concorrência. Mantenha o `MultiTransferOperator` padrão em task única no `KubernetesExecutor` puro, ou use Multi-Executor (`producer_executor='KubernetesExecutor'` com `watcher_executor='CeleryExecutor'` ou `'LocalExecutor'`).

#### Benchmark Medido de Topologia (30 Transferências no PostgreSQL 16)

Ambiente: PostgreSQL 16.16 (`postgres:16-alpine`), Python 3.12.16, Airflow 3.4.1, 2 vCPUs, 30 tabelas independentes `gcs_to_postgres` × 2.000 linhas cada (60.000 linhas no total, CSV, `replace=True`), `FakeGCSStore` em memória, 1 aquecimento + 3 execuções cronometradas em subprocessos isolados.

| Configuração | Mediana (s) | Mín–máx (s) | Pico de conexões PG | Mediana de tracemalloc (MiB) | `ru_maxrss` do subprocesso (MiB) |
| --- | ---: | ---: | ---: | ---: | ---: |
| `n_independent_serial` (30 `GCSToPostgresOperator` sequenciais) | 1.6887 | 1.4467–1.7999 | 1 | 0.106 (0.104–0.118) | 255.14 |
| `n_independent_mw4` (30 `GCSToPostgresOperator`, `ThreadPoolExecutor(max_workers=4)`) | 1.1535 | 1.0687–1.6212 | 4 | 0.315 (0.313–0.323) | 259.46 |
| `single_task_mw1` (`MultiTransferOperator(max_workers=1)`) | 1.8808 | 1.8284–1.8827 | 1 | 0.599 (0.597–0.605) | 255.80 |
| `single_task_mw4` (`MultiTransferOperator(max_workers=4)`) | 1.2997 | 1.1926–1.3765 | 4 | 0.637 (0.619–0.752) | 262.21 |
| `watcher_mw4` (`MultiTransferTaskGroup(max_workers=4)`) | 1.3041 | 1.2970–1.3928 | 4 | 0.814 (0.800–0.937) | 262.12 |

Para `watcher_mw4`, a mediana do produtor foi `1.2476 s`; o overhead in-process de 30 triggers + `execute_complete` teve mediana de `4.13 ms` (`4.03–5.48 ms`). Esses tempos são locais e in-process: excluem latência de scheduler, executor e inicialização de pods do Airflow, e **não** prometem um ganho de velocidade fixo.

#### Comparação de Topologias por Executor (`N=30` transferências)

| Executor | Topologia | Inicializações de task/pod (N=30) | Visibilidade por tabela no grafo | Fan-out downstream por tabela | Retentativa por item | Recomendação de uso |
| --- | --- | --- | --- | --- | --- | --- |
| `LocalExecutor` | `single_task` | 1 task | Não | Não | Por task (checkpoints `#58` pulam itens concluídos no Airflow >= 3.3) | Padrão econômico; ideal quando não precisa de granularidade por tabela |
| `LocalExecutor` | `watcher` (`start_from_trigger=True`) | 1 produtor + 30 sensores leves in-process | Sim | Sim | Sim | Use quando precisar de visibilidade e fan-out por tabela sem custo de pods |
| `LocalExecutor` | `N` tasks independentes | 30 tasks | Sim | Sim | Sim | Alternativa simples sem checkpoint de lote nem padrões compartilhados |
| `CeleryExecutor` | `single_task` | 1 task despachada | Não | Não | Por task (checkpoints `#58` pulam itens concluídos no Airflow >= 3.3) | Padrão econômico |
| `CeleryExecutor` | `watcher` (`start_from_trigger=True`) | 1 produtor + 30 despertares leves Celery | Sim | Sim | Sim | Boa opção com watchers Celery/Local; combine com `producer_kwargs={'retries': 0}` |
| `CeleryExecutor` | `N` tasks independentes | 30 tasks despachadas | Sim | Sim | Sim | Só quando cada tabela precisa ser uma task isolada |
| `KubernetesExecutor` | `single_task` | 1 pod | Não | Não | Por task (checkpoints `#58` pulam itens concluídos no Airflow >= 3.3) | Recomendado no `KubernetesExecutor` puro |
| `KubernetesExecutor` | `watcher` (`start_from_trigger=True`) | 1 + 30 = 31 pods (cada `execute_complete()` sobe um pod) | Sim | Sim | Sim | Evite no K8s puro; risco de gargalo no agendamento de pods |
| `KubernetesExecutor` | `N` tasks independentes | 30 pods | Sim | Sim | Sim | Só se precisar de independência total por tabela e puder pagar 30 pods |
| Multi-Executor (`KubernetesExecutor` no produtor + `CeleryExecutor`/`LocalExecutor` nos watchers) | `watcher` (`start_from_trigger=True`) | 1 pod K8s + 30 despertares leves Celery/Local | Sim | Sim | Sim | Recomendado para watcher em Kubernetes: produtor pesado em pod e watchers leves no executor de sensores |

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
