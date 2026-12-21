---
icon: lucide/zap
description: "Execução assíncrona nativa limitada para I/O independente de metadados com limites por conexão, ordem anti-starvation, offloading não bloqueante de hooks síncronos e redação de segredos em erros (#72)."
---

# I/O Assíncrono Limitado para Metadados

O módulo `airsql.async_metadata` sobrepõe operações independentes e curtas de I/O de metadados — introspecção de schemas em múltiplas fontes, verificação de existência de tabelas e resolução de catálogos de schema — usando concorrência limitada com `asyncio` nativo (issue `#72` do AirSQL).

## Fronteira de Escopo e Não-Objetivos

- **Estritamente para I/O independente e curto de metadados.** Use esta camada para paralelizar buscas de schema, checagens de existência e resolução de catálogos entre tabelas e conexões sem serializar round trips.
- **Não substitui triggers deferrable do Airflow.** Jobs remotos longos em warehouses e sensores permanecem em triggers deferrable (`BigQueryInsertJobTrigger`, `PostgresSqlSensorTrigger` e watcher triggers).
- **Zero novas dependências de runtime.** Implementado apenas com a biblioteca padrão do Python (`asyncio`, `concurrent.futures`, `contextlib`, `contextvars`, `functools`, `inspect`) e o helper existente `redact_secret_text()` do AirSQL.
- **Zero imports opcionais antecipados.** Importar `airsql.async_metadata` nunca importa `sqlglot`, `psycopg`, `google.cloud.bigquery`, `duckdb`, `trino` ou `datafusion`. A resolução padrão de backend (`airsql.backends.resolve_backend`) ocorre de forma *lazy* somente quando nenhum `fetcher`/`checker` customizado é informado.

## Modelo de Concorrência e Anti-Starvation

Cada lote é governado por `BoundedAsyncConfig`:

- **Limite por conexão:** `max_concurrency_per_conn` (padrão `DEFAULT_MAX_CONCURRENCY_PER_CONN = 4`) cria um `asyncio.Semaphore` por `conn_id` distinto no lote.
- **Limite global opcional:** `max_total_concurrency` (padrão `None`) cria um `asyncio.Semaphore` compartilhado entre todas as conexões quando configurado.
- **Ordem hierárquica de aquisição:** Cada task sempre adquire `conn_sem` **antes** de `global_sem` via `contextlib.AsyncExitStack`. Essa ordem fixa evita deadlocks e impede que uma conexão congestionada ocupe a fila do semáforo global e cause *head-of-line starvation* nas demais conexões.
- **Preservação estrita da ordem de entrada:** Independentemente da ordem de conclusão, `MetadataBatchResult.items` preserva exatamente a ordem e os índices da sequência de entrada (`tasks` ou `tables`).

`MetadataBatchResult` também expõe métricas de concorrência observada (`peak_concurrency_by_conn`, `peak_total_concurrency`, `wall_ms`, `thread_pool_workers`, `timed_out`) para que você e os benchmarks possam confirmar que os limites foram respeitados.

## Offloading Não Bloqueante de Hooks Síncronos

- **Caminho nativo assíncrono:** `is_async_callable()` desembrulha camadas aninhadas de `functools.partial` e detecta tanto coroutine functions quanto objetos assíncronos chamáveis (com método `__call__` assíncrono). Callables assíncronos rodam diretamente no event loop com `offloaded=False`; lotes apenas assíncronos alocam zero threads (`thread_pool_workers=0`).
- **Offloading em `ThreadPoolExecutor` limitado:** Callables e hooks síncronos — incluindo o caminho padrão `resolve_backend` e drivers síncronos como `PostgresHook`, `BigQueryHook`, `TrinoBackend` e `DuckDBBackend` — executam em um `ThreadPoolExecutor` por lote (`thread_name_prefix='airsql-meta'`).
- **Dimensionamento do pool:** O número de workers é calculado a partir da demanda por conexão (`sum(min(sync_count_for_conn, max_concurrency_per_conn))`), limitado por `max_total_concurrency`, `max_thread_workers` ou `DEFAULT_MAX_THREAD_WORKERS = 32` (mínimo `1` quando houver qualquer task síncrona). Quando `max_total_concurrency` e `max_thread_workers` estão ambos definidos, prevalece o menor limite.
- **Propagação de contexto:** Cada chamada enviada para thread roda via `contextvars.copy_context().run`, preservando variáveis de contexto (Airflow, logging, tracing) entre threads.
- **Segurança com threads abandonadas:** O Python não consegue interromper à força uma thread do SO em timeout ou cancelamento. Quando restam futures em execução após `per_item_timeout`, `overall_timeout` ou cancelamento, o AirSQL chama `executor.shutdown(wait=False, cancel_futures=True)` (e `wait=True` somente quando todos os futures já terminaram) para nunca bloquear o event loop. Combine sempre os timeouts do AirSQL com timeouts no backend/driver (como `statement_timeout` no PostgreSQL ou `job_timeout_ms` no BigQuery).

## Semântica de Erro, Timeout, Cancelamento e Compatibilidade Síncrona

### Políticas de Erro (`on_error`)

`on_error` aceita `MetadataErrorMode` ou as strings equivalentes:

| Política | Comportamento em falha ou timeout de item |
| --- | --- |
| `'collect'` (`MetadataErrorMode.COLLECT`, **padrão**) | Registra cada desfecho (`SUCCEEDED`, `FAILED`, `TIMED_OUT`, `CANCELLED`) em `MetadataBatchResult.items` sem abortar os itens saudáveis. Chamar `result.values()` levanta `MetadataBatchError` se algum item não tiver concluído com sucesso. |
| `'fail_fast'` (`MetadataErrorMode.FAIL_FAST`) | Cancela as demais tasks irmãs na primeira falha ou timeout, faz o drain completo e levanta `MetadataBatchError` (ou `MetadataTimeoutError` quando disparado por timeout). |

### Timeouts

- **`per_item_timeout`:** Aplicado *dentro* dos semáforos adquiridos, cobrindo apenas a execução da operação. Itens aguardando na fila de conexão ou global **não** sofrem timeout espúrio.
- **`overall_timeout`:** Limita o tempo total de relógio do lote via `asyncio.wait(..., timeout=cfg.overall_timeout)`. No modo `'collect'`, itens inacabados são marcados como `TIMED_OUT` e `MetadataBatchResult.timed_out` fica `True`. No modo `'fail_fast'`, o AirSQL levanta `MetadataTimeoutError` (subclasse tanto de `MetadataBatchError` quanto de `TimeoutError`).

### Redação de Segredos

Antes de expor mensagens de erro, `MetadataItemResult.error_message` e as mensagens de `MetadataBatchError` passam por `redact_secret_text()` de `airsql._assets`. Os métodos `MetadataItemResult.to_dict()` e `MetadataBatchResult.to_dict()` omitem os objetos crus de exceção.

### Cancelamento e Segurança contra `BaseException`

O coordenador aguarda com `asyncio.wait(..., return_when=asyncio.FIRST_EXCEPTION)`. Um `asyncio.CancelledError` externo ou qualquer `BaseException` que não seja `Exception` acorda o coordenador imediatamente, cancela e drena todas as tasks filhas (`asyncio.gather(*unfinished, return_exceptions=True)`), garantindo zero tasks penduradas, e relança a exceção de forma limpa.

### Segurança dos Wrappers Síncronos

Todos os pontos de entrada síncronos — `run_bounded`, `lookup_table_schemas`, `check_tables_exist`, `BoundedAsyncMetadataRunner.{run,lookup_table_schemas,check_tables_exist}`, `NormalizedSchemaCatalog.from_tables` e `resolve_schema_catalog` — funcionam fora de um event loop via `asyncio.run(...)`. Chamar qualquer um deles dentro de um event loop já em execução levanta `RunningEventLoopError` (subclasse de `AsyncMetadataError`) indicando exatamente qual função `*_async` você deve aguardar com `await`.

## Visão Geral da API e Exemplos de Uso

### Tarefas Genéricas Limitadas (`run_bounded_async` / `run_bounded`)

```python
import asyncio

from airsql.async_metadata import (
    BoundedAsyncConfig,
    MetadataTask,
    run_bounded,
    run_bounded_async,
)

config = BoundedAsyncConfig(
    max_concurrency_per_conn=4,
    max_total_concurrency=8,
    per_item_timeout=5.0,
    overall_timeout=15.0,
    on_error='collect',
)

tasks = [
    MetadataTask(conn_id='pg_warehouse', operation=lambda: 1, key='orders'),
    MetadataTask(conn_id='bq_analytics', operation=lambda: 2, key='events'),
]

# Síncrono (fora de um event loop)
sync_result = run_bounded(tasks, config=config)
assert sync_result.all_succeeded
print(sync_result.values())  # (1, 2) na ordem de entrada

# Assíncrono (dentro de um event loop)
async_result = asyncio.run(run_bounded_async(tasks, config=config))
```

### Busca de Schemas e Verificação de Existência de Tabelas

```python
from airsql import Table
from airsql.async_metadata import (
    BoundedAsyncConfig,
    BoundedAsyncMetadataRunner,
    check_tables_exist,
    check_tables_exist_async,
    lookup_table_schemas,
    lookup_table_schemas_async,
)

tables = [
    Table(conn_id='pg_warehouse', table_name='public.orders'),
    Table(conn_id='bq_analytics', table_name='analytics.events'),
]

# Helpers diretos (resolução padrão de backend roda de forma lazy em threads)
schemas = lookup_table_schemas(tables, max_concurrency_per_conn=4)
exists = check_tables_exist(tables, max_concurrency_per_conn=4)

# Runner reutilizável com configuração vinculada
runner = BoundedAsyncMetadataRunner(
    BoundedAsyncConfig(max_concurrency_per_conn=3, max_total_concurrency=6)
)
runner_schemas = runner.lookup_table_schemas(tables)
runner_exists = runner.check_tables_exist(tables)


async def inspect_async():
    s = await lookup_table_schemas_async(tables, max_concurrency_per_conn=4)
    e = await check_tables_exist_async(tables, max_concurrency_per_conn=4)
    rs = await runner.lookup_table_schemas_async(tables)
    re = await runner.check_tables_exist_async(tables)
    return s, e, rs, re
```

### Resolução de Catálogo de Schema para Análise SQL

`resolve_schema_catalog_async` / `resolve_schema_catalog` (exportados por `airsql.analysis`) encapsulam `NormalizedSchemaCatalog.from_tables_async` / `from_tables` e retornam um `SchemaCatalogLookupResult` combinando o `NormalizedSchemaCatalog` imutável com o `MetadataBatchResult` subjacente. Buscas com falha ou schema vazio são omitidas de `catalog`, mas permanecem visíveis em `batch` e `failed_tables`:

```python
from airsql import Table
from airsql.analysis import (
    NormalizedSchemaCatalog,
    analyze_sql,
    resolve_schema_catalog,
    resolve_schema_catalog_async,
)
from airsql.async_metadata import BoundedAsyncConfig

tables = [
    Table(conn_id='pg_warehouse', table_name='public.orders'),
    Table(conn_id='pg_warehouse', table_name='public.customers'),
]
config = BoundedAsyncConfig(max_concurrency_per_conn=4, max_total_concurrency=8)


# Fluxo assíncrono
async def analyze_with_catalog():
    res = await resolve_schema_catalog_async(
        tables,
        dialect='postgres',
        config=config,
    )
    # Ponto de entrada equivalente via classmethod:
    # res = await NormalizedSchemaCatalog.from_tables_async(
    #     tables, dialect='postgres', config=config
    # )
    return analyze_sql(
        'SELECT o.id, c.email FROM public.orders o JOIN public.customers c ON o.customer_id = c.id',
        dialect='postgres',
        schema=res.catalog.to_schema_input(),
    )


# Wrapper síncrono (fora de um event loop)
res = resolve_schema_catalog(tables, dialect='postgres', config=config)
analysis = analyze_sql(
    'SELECT o.id FROM public.orders o',
    dialect='postgres',
    schema=res.catalog.to_schema_input(),
)
```

### Símbolos Exportados (`airsql.async_metadata`)

| Categoria | Símbolos |
| --- | --- |
| Constantes | `DEFAULT_MAX_CONCURRENCY_PER_CONN` (`4`), `DEFAULT_MAX_THREAD_WORKERS` (`32`) |
| Funções | `run_bounded_async`, `run_bounded`, `lookup_table_schemas_async`, `lookup_table_schemas`, `check_tables_exist_async`, `check_tables_exist`, `is_async_callable` |
| Runner e modelos | `BoundedAsyncMetadataRunner`, `BoundedAsyncConfig`, `MetadataTask`, `MetadataItemResult`, `MetadataBatchResult` |
| Enums e aliases | `MetadataErrorMode`, `MetadataItemStatus`, `ErrorMode`, `TableSchemaValue`, `TableSchemaFetcher`, `TableExistsChecker`, `BackendResolver` |
| Exceções | `AsyncMetadataError`, `RunningEventLoopError`, `MetadataBatchError`, `MetadataTimeoutError` |

## Resultados Medidos no Benchmark

Todos os números abaixo foram registrados literalmente a partir de:

```bash
uv run python benchmarks/async_metadata_benchmark.py
```

| Campo | Valor |
| --- | --- |
| Timestamp (UTC) | `2026-12-21T06:46:03.599188+00:00` |
| Python | `3.12.16` |
| Plataforma | `Linux-7.0.0-1017-oracle-aarch64-with-glibc2.43` |
| CPUs | `2` |
| Fixture | `3` conexões (`pg_warehouse`, `pg_billing`, `bq_analytics`) x `6` tabelas = `18` tabelas |
| Repetições | `3` |
| Soma de I/O simulado | `375` ms (`12 + ((idx * 7) % 19)` ms por tabela) |

| Scenario | Median (ms) | Speedup | Peak Total | Peak by Conn | Workers | Order | Heartbeat |
| --- | ---: | ---: | ---: | --- | ---: | :---: | --- |
| `async_sequential` | 382.324 | 1.00x | 1 | bq_analytics=1, pg_billing=1, pg_warehouse=1 | 0 | ok | - |
| `async_per_conn_bounded` | 53.410 | 7.16x | 9 | bq_analytics=3, pg_billing=3, pg_warehouse=3 | 0 | ok | - |
| `async_global_bounded` | 106.013 | 3.61x | 4 | bq_analytics=2, pg_billing=2, pg_warehouse=2 | 0 | ok | - |
| `sync_hook_sequential` | 382.457 | 1.00x | 1 | bq_analytics=1, pg_billing=1, pg_warehouse=1 | 1 | ok | - |
| `sync_hook_offloaded_bounded` | 79.707 | 4.80x | 6 | bq_analytics=3, pg_billing=3, pg_warehouse=3 | 6 | ok | 15 ticks, max lag 1.067 ms |

Veja [Conceitos Fundamentais](../core-concepts.md#io-assincrono-limitado-para-metadados) para entender como o I/O assíncrono limitado para metadados se encaixa no modelo geral de execução e segurança do AirSQL.
