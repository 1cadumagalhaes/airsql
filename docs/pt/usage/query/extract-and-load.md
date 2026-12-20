---
description: "@sql.extract_and_load copia o resultado de uma consulta de uma conexão para uma tabela em outra, em uma única task."
---

# Extrair e Carregar

O decorator `@sql.extract_and_load` combina a extração via SQL e a carga em tabela em uma única task compatível com a TaskFlow API. Entre conexões diferentes, o AirSQL usa roteamento automático baseado em capacidades e, no fallback genérico (`#41`), streaming Arrow limitado em lotes — sem carregar todo o resultado em um DataFrame pandas.

## Uso

```python
from airsql import sql, Table


@sql.extract_and_load(
    output_table=Table(conn_id='postgres_conn', table_name='analytics.daily_summary'),
    source_conn='bigquery_conn',
    if_exists='replace',
)
def extract_daily_summary():
    return """
    SELECT
        DATE(created_at) as summary_date,
        COUNT(*) as total_records,
        AVG(amount) as avg_amount
    FROM transactions
    WHERE DATE(created_at) = '{{ ds }}'
    GROUP BY 1
    """


load_task = extract_daily_summary()
```

### Parâmetros

| Parâmetro | Tipo | Obrigatório | Descrição |
|-----------|------|-------------|-----------|
| `output_table` | `Table` | Sim | Referência da tabela de destino |
| `source_conn` | `str` | Sim | ID de conexão do banco de dados de origem |
| `if_exists` | `str` | Não | Comportamento: `'append'`, `'replace'`, `'fail'`, `'truncate'` |
| `timestamp_column` | `str` | Não | Coluna a preencher com o timestamp atual |
| `sql_file` | `str` | Não | Caminho para o arquivo SQL |
| `dry_run` | `bool` | Não | Se True, simula sem gravar |
| `batch_size` | `int` | Não | Linhas por lote no streaming entre conexões (padrão: `50_000`; *keyword-only* em `SQLToTableOperator`) |
| `staging_path` | `StoragePathLike \| None` | Não | Caminho/URI base para staging Parquet em object storage; aceita templates Jinja (*keyword-only* em `SQLToTableOperator`) |
| `staging_routes` | `Sequence[StagingRoute]` | Não | Rotas de staging permitidas para roteamento automático entre conexões (padrão: `()`) |
| `planner_policy` | `PlannerPolicy \| None` | Não | Política do planner de roteamento; usa `default_operator_routing_policy()` quando omitida |
| `source_capabilities` | `ConnectorCapabilities \| None` | Não | Overrides declarados de capacidade da conexão de origem |
| `target_capabilities` | `ConnectorCapabilities \| None` | Não | Overrides declarados de capacidade da conexão de destino |
| `schema_contract` | `SchemaContract \| None` | Não | Contrato de esquema aplicado na validação e evolução de colunas |
| `estimated_rows` | `int \| None` | Não | Estimativa opcional de linhas para decisões do planner |
| `estimated_bytes` | `int \| None` | Não | Estimativa opcional de bytes para decisões do planner |
| `**template_vars` | `Any` | Não | Variáveis passadas para o template Jinja |

Os parâmetros `batch_size`, `staging_path`, `staging_routes`, `planner_policy`, `source_capabilities`, `target_capabilities`, `schema_contract`, `estimated_rows` e `estimated_bytes` são *keyword-only* em `SQLToTableOperator` e encaminhados automaticamente pelos decorators `@sql.*` de escrita em tabela.

## Exemplos

### Carregamento Entre Bancos de Dados

```python
@sql.extract_and_load(
    output_table=Table(conn_id='postgres_conn', table_name='warehouse.events'),
    source_conn='bigquery_conn',
    if_exists='replace',
)
def sync_events():
    return """
    SELECT *
    FROM analytics.events
    WHERE DATE(event_time) = '{{ ds }}'
    """
```

### Adicionar Dados Diários

```python
@sql.extract_and_load(
    output_table=Table(conn_id='postgres_conn', table_name='archive.all_orders'),
    source_conn='postgres_staging',
    if_exists='append',
)
def archive_orders():
    return """
    SELECT * FROM orders
    WHERE created_at >= '{{ ds }}'
      AND created_at < '{{ tomorrow_ds }}'
    """
```

### Com Rastreamento de Timestamp

```python
@sql.extract_and_load(
    output_table=Table(conn_id='postgres_conn', table_name='audit.sync_log'),
    source_conn='bigquery_conn',
    if_exists='append',
    timestamp_column='loaded_at',
)
def log_sync():
    return """
    SELECT
        table_name,
        row_count,
        CURRENT_TIMESTAMP() as sync_time
    FROM metadata.table_stats
    """
```

### Usando Arquivos SQL

```python
@sql.extract_and_load(
    output_table=Table(conn_id='postgres_conn', table_name='reports.complex_report'),
    source_conn='bigquery_conn',
    sql_file='sql/complex_report.sql',
    if_exists='replace',
)
def generate_report(report_date):
    pass
```

### Com Variáveis de Template

```python
@sql.extract_and_load(
    output_table=Table(
        conn_id='postgres_conn', table_name='reports.{{ region }}_metrics'
    ),
    source_conn='bigquery_conn',
    if_exists='replace',
    region='us-west',
)
def regional_metrics(date_filter):
    return """
    SELECT * FROM metrics
    WHERE region = '{{ region }}'
      AND date = '{{ date_filter }}'
    """
```

### Modo Dry Run

```python
@sql.extract_and_load(
    output_table=Table(conn_id='postgres_conn', table_name='test.preview'),
    source_conn='bigquery_conn',
    dry_run=True,
)
def preview_data():
    return 'SELECT * FROM large_table LIMIT 1000'
```

## Como Funciona

1. Planeja a estratégia de execução via `plan_transfer_execution()` (veja [Roteamento Automático de Estratégia Cross-Connection](index.md#roteamento-automatico-de-estrategia-cross-connection))
2. No caminho genérico limitado (`bounded_generic`, `#41`), lê a origem em lotes limitados por `batch_size` (padrão `50_000`) sem materializar DataFrames pandas:
   - **PostgreSQL**: cursor nomeado no servidor (`_airsql_xconn_<hex>`) com `fetchmany` e `SET LOCAL TRANSACTION READ ONLY` em conexão dedicada
   - **BigQuery**: leitura Arrow paginada (`to_arrow_iterable` com `max_queue_size=2` e `max_stream_count=1` quando suportado, ou fallback por páginas/linhas), sem `.to_dataframe()`
3. Grava os lotes em staging e realiza uma única publicação lógica no destino, com rollback atômico e limpeza em falhas no meio do stream:
   - **PostgreSQL**: tabela temporária `ON COMMIT DROP` na mesma transação da publicação
   - **BigQuery**: tabela de staging (`<destino>_airsql_stg_<hex>`) com expiração de 24h e remoção em bloco `finally` (emitindo warning de melhor esforço se a exclusão falhar)
4. Retorna uma string de resumo com a contagem de linhas

### Benchmark de Pico de RSS em Subprocesso Limpo (PostgreSQL 16)

Medições de uma única execução representativa em subprocessos Python limpos contra PostgreSQL 16, com `batch_size=5_000` e `payload_bytes_per_row=495.4` (~99 MB de payload bruto em 200.000 linhas). Os valores absolutos variam entre execuções. O `/proc/self/status` `VmHWM` é reportado como métrica primária de pico de RSS porque, no Linux, `fork+exec` herda o `ru_maxrss` do processo pai do `pytest`:

| Linhas | Pico `VmHWM` (MiB) | Tempo (s) |
| ---: | ---: | ---: |
| 10.000 | 290.87 | 0.867 |
| 50.000 | 305.09 | 4.461 |
| 200.000 | 296.95 | 6.469 |

Entre 10.000 e 200.000 linhas (fator 20x), o pico `VmHWM` variou `+6.08 MiB` (`1.021x`), permanecendo aproximadamente estável ao longo do aumento de 20x (limitado por `batch_size`).

## Integração com a TaskFlow API

Este decorator é compatível com a TaskFlow API e pode ser usado em dependências:

```python
from airflow.sdk import dag
from airsql import sql, Table


@dag(schedule='@daily')
def my_dag():

    @sql.extract_and_load(
        output_table=Table(conn_id='postgres_conn', table_name='staging.raw_data'),
        source_conn='bigquery_conn',
        if_exists='replace',
    )
    def extract_raw():
        return "SELECT * FROM source WHERE date = '{{ ds }}'"

    @sql.query(output_table=Table(conn_id='postgres_conn', table_name='reports.final'))
    def process(raw_data):
        return f'SELECT * FROM {raw_data} WHERE valid = true'

    raw_data = extract_raw()
    process(raw_data)


my_dag()
```

## Pipelines Baseados em Arquivos (`@sql.export` e `@sql.load`)

Use `@sql.export` e `@sql.load` para mover grandes resultados de consultas SQL entre tasks separadas do Airflow via arquivos Parquet, sem passar linhas pelo XCom ou manter DataFrames inteiros em memória.

### Quando Usar `@sql.export` + `@sql.load`

| Padrão | Melhor Para | Perfil de Memória e XCom |
|--------|-------------|--------------------------|
| `@sql.export` + `@sql.load` | Pipelines grandes entre bancos ou múltiplas tasks em `file://`, `gs://`, `s3://`, `abfs://` ou `memory://` | Memória limitada a O(`batch_size`) em streaming; **zero linhas no XCom** (compatível com o backend XCom padrão do Airflow) |
| `@sql.extract_and_load` | Cópia simples SQL→tabela em uma única task quando você não precisa separar retries de extração e carga | Uma única task com roteamento automático entre conexões e streaming Arrow limitado a O(`batch_size`) no fallback genérico |
| `@sql.dataframe` | Conjuntos pequenos ou médios que exigem transformação em Python/pandas antes da carga | Materializa o DataFrame completo em memória e trafega pelo XCom |

### Exemplo Rápido

```python
from airflow.sdk import ObjectStoragePath
from airsql import Table, sql

orders_src = Table(conn_id='postgres_conn', table_name='public.orders')
orders_dst = Table(conn_id='bigquery_default', table_name='my-project.analytics.orders')


@sql.export(
    path=ObjectStoragePath('s3://analytics-staging/orders/{{ ds }}/orders.parquet'),
    source_conn='postgres_conn',
    source_table=orders_src,
    storage_conn_id='aws_default',
    batch_size=50_000,
    max_rows_per_file=250_000,
)
def export_orders():
    return """
    SELECT order_id, status, total_amount, updated_at
    FROM public.orders
    WHERE updated_at >= '{{ ds }}'
      AND updated_at < '{{ tomorrow_ds }}'
    """


@sql.load(output_table=orders_dst, if_exists='replace')
def load_orders(export_ref):
    return export_ref
```

### Parâmetros de `@sql.export`

| Parâmetro | Tipo | Padrão | Descrição |
|-----------|------|--------|-----------|
| `path` | `StoragePathLike` | Obrigatório | URI de destino, padrão glob/sharded, caminho local ou `ObjectStoragePath`. Aceita templates Jinja. |
| `source_conn` | `str \| None` | `None` | ID de conexão do banco de origem (inferido de um único `source_table` quando omitido). |
| `sql_file` | `str \| None` | `None` | Caminho para um arquivo `.sql` (com ou sem extensão). |
| `source_table` | `Table \| Sequence[Table] \| None` | `None` | Tabela(s) de origem opcional(is) para inlets de lineage e inferência padrão de `source_conn`. |
| `storage_conn_id` | `str \| None` | `None` | ID de conexão do Airflow para autenticação em object storage remoto (apenas keyword). |
| `batch_size` | `int` | `50_000` | Número de linhas buscadas por lote em streaming (apenas keyword). |
| `max_rows_per_file` | `int \| None` | `None` | Limite opcional de linhas por shard Parquet (apenas keyword). |
| `shard_size_mb` | `float \| None` | `None` | Limite aproximado opcional de tamanho por shard Parquet em MiB (apenas keyword). |
| `compression` | `str \| None` | `'snappy'` | Codec Parquet: `'snappy'`, `'zstd'`, `'gzip'`, `'brotli'`, `'lz4'`, `'none'` ou `None` (apenas keyword). |
| `dry_run` | `bool` | `False` | Valida os metadados da consulta sem gravar objetos Parquet (apenas keyword). |
| `**template_vars` | `object` | — | Variáveis Jinja, kwargs do operador Airflow (`task_id`, `retries`, `outlets`) ou opções de execução (`query_params`, `location`). |

### Parâmetros de `@sql.load`

| Parâmetro | Tipo | Padrão | Descrição |
|-----------|------|--------|-----------|
| `output_table` | `Table` | Obrigatório | `Table` de destino no PostgreSQL ou BigQuery. |
| `path` | `Any` | `None` | Origem Parquet (dict de referência de export, `ObjectStoragePath`, URI, glob, sequência de caminhos ou `XComArg`). Quando passado explicitamente no decorator, o corpo da função decorada **não** é invocado (consistente com `sql_file=`). |
| `if_exists` | `str` | `'append'` | Modo de escrita: `'append'`, `'replace'`, `'truncate'` ou `'fail'` (apenas keyword). |
| `storage_conn_id` | `str \| None` | `None` | ID de conexão do Airflow para autenticação em object storage remoto (apenas keyword). |
| `batch_size` | `int` | `50_000` | Linhas transmitidas por lote de escrita (apenas keyword). |
| `create_if_missing` | `bool` | `True` | Cria `output_table` quando ela não existe (apenas keyword). |
| `create_if_empty` | `bool` | `True` | Cria `output_table` mesmo quando os arquivos Parquet têm zero linhas (apenas keyword). |
| `evolve_schema` | `bool` | `False` | Permite evolução aditiva de esquema ao carregar em tabela existente (apenas keyword). |
| `timestamp_column` | `str \| None` | `None` | Coluna opcional preenchida com o timestamp UTC atual da carga (apenas keyword). |
| `dry_run` | `bool` | `False` | Valida opções e referência de origem sem ler arquivos ou gravar linhas (apenas keyword). |
| `**extra_kwargs` | `object` | — | Kwargs do operador Airflow (`task_id`, `retries`, `pool`, `inlets`, `outlets`), opções de execução (`location`, `lock_timeout`, `statement_timeout`, `job_timeout_ms`, `priority`, `maximum_bytes_billed`) ou variáveis de template. |

### Referência de Caminho no XCom e Representação Multi-Shard

`@sql.export` retorna um dicionário compacto em JSON nativo, compatível com o backend XCom padrão do Airflow (~200–350 bytes, tamanho O(1) independentemente da quantidade de linhas ou shards):

```json
{
  "kind": "airsql.parquet_export",
  "version": 1,
  "format": "parquet",
  "path": "s3://analytics-staging/orders/2026-01-15/orders-a1b2c3d4e5f6-*.parquet",
  "sharded": true,
  "shard_count": 3,
  "row_count": 620000,
  "empty": false,
  "storage_conn_id": "aws_default",
  "dry_run": false
}
```

- `path` é sempre uma URI limpa, sem prefixo `conn_id@` embutido; `storage_conn_id` é transportado separadamente.
- **Modo arquivo único**: grava diretamente na URI de destino quando nem `max_rows_per_file` nem `shard_size_mb` são definidos e `path` não termina com `'/'` nem contém `'*'`.
- **Modo sharded**: ativado por `max_rows_per_file`, `shard_size_mb`, prefixo de diretório terminado em `'/'` ou template glob com `'*'`:
  - Cada tentativa gera um nonce único (`<tag>`), gravando `<stem>-<tag>-00000.parquet`, `<stem>-<tag>-00001.parquet`, … (ou `part-<tag>-00000.parquet` para prefixo `'/'`, ou substituindo `'*'` por `<tag>-00000`).
  - A referência retornada contém o padrão glob da tentativa (`<stem>-<tag>-*.parquet`), preservando a ordem lexicográfica de escrita.
  - Na carga, `@sql.load` expande o glob e valida que a quantidade de arquivos encontrados é exatamente igual a `shard_count` antes de tocar na tabela de destino.
- **Entradas explícitas aceitas por `@sql.load`**: dict de referência de `@sql.export`, `ObjectStoragePath`, string de URI, `pathlib.Path`, string glob ou sequência não vazia de caminhos. Caminhos que terminam com `'/'` (apenas diretório) são rejeitados — informe um arquivo concreto ou um glob `/*.parquet`.

### Semântica de `if_exists` (`append`, `replace`, `truncate`, `fail`)

| Modo | PostgreSQL (transação atômica via Arrow→CSV `COPY FROM STDIN`) | BigQuery |
|------|----------------------------------------------------------------|----------|
| `append` | Valida compatibilidade (ou evolui esquema com `evolve_schema=True`), cria a tabela se permitido e anexa linhas via `COPY`. | `WRITE_APPEND` (adiciona `ALLOW_FIELD_ADDITION` quando `evolve_schema=True`). |
| `replace` | Executa `DROP TABLE IF EXISTS` e `CREATE TABLE`, carregando as linhas na mesma transação. | `WRITE_TRUNCATE` (substitui dados e esquema a partir do Parquet). |
| `truncate` | Valida compatibilidade **antes** de executar `TRUNCATE TABLE` e recarrega as linhas na mesma transação. | `WRITE_TRUNCATE`. |
| `fail` | Lança `ValueError` se o destino existir; caso contrário, cria e carrega. | Lança `ValueError` se o destino existir; caso contrário, usa `WRITE_EMPTY`. |

Caminhos de execução no BigQuery:

- **Caminho rápido nativo no GCS**: quando todos os shards são `gs://`/`gcs://` sem filesystem customizado anexado e `timestamp_column` é `None`, o AirSQL chama `load_table_from_uri` diretamente.
- **Shard único em streaming**: um único shard fora do GCS (ou GCS com filesystem customizado anexado ou `timestamp_column`) usa `load_table_from_file`.
- **Multi-shard atômico com staging**: múltiplos shards fora do caminho rápido nativo do GCS (caminhos não-GCS, filesystem customizado anexado ou quando `timestamp_column` está definido) são carregados em uma tabela temporária de staging (`<dst>_airsql_stg_<hex>`), com evolução opcional do esquema de destino, `copy_table` atômico para o destino e limpeza da tabela de staging em bloco `finally`.

### Matriz de Comportamento para Resultados Vazios

Com 0 linhas, `@sql.export` sempre grava **1 arquivo Parquet válido preservando o esquema**, com `empty=True`, `row_count=0` e `shard_count=1`.

Quando `@sql.load` recebe uma entrada Parquet com 0 linhas:

| `if_exists` | Tabela Existente | Tabela Ausente (`create_if_empty=True`, `create_if_missing=True`) | Tabela Ausente (`create_if_empty=False`, `create_if_missing=True`) | Tabela Ausente (`create_if_missing=False`) |
|-------------|------------------|-------------------------------------------------------------------|--------------------------------------------------------------------|--------------------------------------------|
| `append` | No-op (mantém as linhas existentes; PG ainda valida a compatibilidade do esquema antes, lançando `ValueError` em tipos incompatíveis) | Cria tabela vazia (PG: `CREATE TABLE`; BQ: load job) | Ignora criação/carga (retorna 0) | PG: lança `ValueError`; BQ: ignora se `create_if_empty=False`, senão `CREATE_NEVER` falha o job |
| `replace` | **Substitui** a tabela preenchida por 0 linhas (PG: drop+recreate; BQ: `WRITE_TRUNCATE`) | Cria tabela vazia | PG: drop se existir / ignora criação; BQ: ignora o job | PG: drop se existir / cria se `create_if_empty=True`; BQ: ignora se `create_if_empty=False`, senão `CREATE_NEVER` |
| `truncate` | **Trunca** a tabela preenchida para 0 linhas (PG: `TRUNCATE TABLE`; BQ: `WRITE_TRUNCATE`) | Cria tabela vazia | Ignora criação/carga (retorna 0) | PG: lança `ValueError`; BQ: ignora se `create_if_empty=False`, senão `CREATE_NEVER` |
| `fail` | Lança `ValueError` | Cria tabela vazia | Ignora criação/carga (retorna 0) | PG: ignora `create_if_missing` (cria se `create_if_empty=True`, senão ignora); BQ: ignora se `create_if_empty=False`, senão `CREATE_NEVER` falha o job |

Uma referência de export em modo `dry_run=True` é rejeitada por `@sql.load` sem `dry_run=True`, evitando tentar carregar arquivos inexistentes.

### Fidelidade de Esquema e Tipos

- **Nulos**: preserva `NULL` em todos os tipos de coluna.
- **Decimais exatos**: usa Arrow `decimal128` / `decimal256` (nunca converte para float). Para colunas `NUMERIC` sem precisão definida no PostgreSQL, a escala é fixada a partir do primeiro lote com escala mínima `9`; se um lote posterior exceder a precisão/escala, o export lança `ValueError` recomendando `CAST(... AS NUMERIC(p, s))` na consulta.
- **Tipos temporais**: preserva `TIMESTAMPTZ` / `TIMESTAMP` com fuso horário em UTC, `TIMESTAMP` / `DATETIME` ingênuos sem offset de fuso, `DATE` e `TIME`.
- **Binários, JSON e arrays**: preserva `BYTEA`, `JSON` / `JSONB` (atenção: no PostgreSQL, `if_exists='replace'` cria uma nova coluna `TEXT` para JSON; para manter `JSONB`, use uma tabela existente com `truncate` ou `append`) e arrays `REPEATED` do BigQuery.
- **Evolução de esquema e segurança**: `evolve_schema=True` executa `ALTER TABLE ... ADD COLUMN IF NOT EXISTS` no PostgreSQL e ativa `ALLOW_FIELD_ADDITION` no BigQuery (para `append`). No PostgreSQL, incompatibilidades de tipo são validadas e rejeitadas **antes** de `TRUNCATE TABLE`.

### Comportamento de Retries

- **`@sql.export`**: em falhas no meio da exportação, o AirSQL remove todos os shards pertencentes à tentativa via tokens de posse, preservando arquivos não relacionados preexistentes. Retries em modo sharded geram um novo nonce por tentativa, de modo que shards órfãos de tentativas anteriores nunca são misturados ao resultado. Retries de arquivo único sobrescrevem de forma limpa.
- **`@sql.load`**:
  - `replace` e `truncate` são idempotentes entre retries (rollback de transação única no PostgreSQL; load atômico ou staging + `copy_table` no BigQuery).
  - `append` faz rollback de falhas parciais antes do commit, mas retries após commit de `append` **não são deduplicados**. Prefira `replace`/`truncate` ou um `@sql.merge` posterior se você precisar de idempotência estrita em retries.
  - `fail` rejeita deterministicamente novos retries após o commit da tabela de destino.

### Esquemas de Storage e Extras

- Instale `airsql[dataframe]` (`pyarrow`) para leitura e escrita Parquet.
- Caminhos locais `file://` funcionam sem dependências adicionais de nuvem.
- Esquemas de nuvem (`gs://`, `s3://`, `abfs://`) são resolvidos de forma preguiçosa (*lazy*) pelos providers de `ObjectStoragePath` do Airflow, sem importar SDKs de nuvem durante o parsing da DAG.

## Operações Relacionadas

- [`@sql.extract_and_merge`](extract-and-merge.md) - Extrair e fazer merge/upsert
- [`@sql.query`](query.md) - Executar SQL e gravar em tabela
- [`@sql.load_dataframe`](load-dataframe.md) - Carregar DataFrame diretamente
