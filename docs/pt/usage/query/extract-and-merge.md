---
description: "@sql.extract_and_merge faz a mesma travessia entre conexões, mas com merge no destino em vez de substituição."
---

# Extrair e Fazer Merge

O decorator `@sql.extract_and_merge` combina a extração via SQL e o merge/upsert em tabela em uma única task compatível com a TaskFlow API. Entre conexões diferentes, o AirSQL usa roteamento automático baseado em capacidades e streaming Arrow limitado em lotes com staging (`#41`), sem materializar DataFrames pandas.

## Uso

```python
from airsql import sql, Table


@sql.extract_and_merge(
    output_table=Table(conn_id='postgres_conn', table_name='public.users'),
    conflict_columns=['id'],
    source_conn='bigquery_conn',
)
def sync_users():
    return """
    SELECT id, name, email, updated_at
    FROM staging_users
    WHERE processed = true
    """


merge_task = sync_users()
```

### Parâmetros

| Parâmetro | Tipo | Obrigatório | Descrição |
|-----------|------|-------------|-----------|
| `output_table` | `Table` | Sim | Referência da tabela de destino |
| `conflict_columns` | `List[str]` | Sim | Colunas para detecção de conflito |
| `update_columns` | `List[str]` | Não | Colunas a atualizar (padrão: todas exceto as de conflito) |
| `source_conn` | `str` | Sim | ID de conexão do banco de dados de origem |
| `timestamp_column` | `str` | Não | Coluna a preencher com o timestamp atual |
| `sql_file` | `str` | Não | Caminho para o arquivo SQL |
| `update_where` | `str` | Não | Predicado opcional no `DO UPDATE ... WHERE` para filtrar atualizações |
| `dry_run` | `bool` | Não | Se True, simula sem gravar |
| `batch_size` | `int` | Não | Linhas por lote no streaming entre conexões (padrão: `50_000`; *keyword-only* em `SQLToTableOperator`) |
| `staging_path` | `StoragePathLike \| None` | Não | Caminho/URI base para staging Parquet em object storage; aceita templates Jinja (*keyword-only* em `SQLToTableOperator`) |
| `staging_routes` | `Sequence[StagingRoute]` | Não | Rotas de staging permitidas para roteamento automático entre conexões (padrão: `()`) |
| `planner_policy` | `PlannerPolicy \| None` | Não | Política do planner de roteamento; usa `default_operator_routing_policy()` quando omitida |
| `schema_contract` | `SchemaContract \| None` | Não | Contrato de esquema aplicado na validação e evolução de colunas |
| `**template_vars` | `Any` | Não | Variáveis passadas para o template Jinja |

Os parâmetros `batch_size`, `staging_path`, `staging_routes`, `planner_policy` e `schema_contract` (além de `source_capabilities`, `target_capabilities`, `estimated_rows` e `estimated_bytes`) são *keyword-only* em `SQLToTableOperator` e encaminhados automaticamente pelos decorators `@sql.*` de escrita em tabela. O parâmetro `pre_truncate` está disponível em `@sql.merge`, `SQLMergeOperator` e `modes.Merge`.

## Exemplos

### Conflito em Coluna Única

```python
@sql.extract_and_merge(
    output_table=Table(conn_id='postgres_conn', table_name='inventory.products'),
    conflict_columns=['sku'],
    source_conn='bigquery_conn',
)
def sync_products():
    return """
    SELECT sku, name, quantity, price
    FROM product_updates
    WHERE DATE(updated_at) = '{{ ds }}'
    """
```

### Conflito em Chave Composta

```python
@sql.extract_and_merge(
    output_table=Table(conn_id='postgres_conn', table_name='analytics.daily_metrics'),
    conflict_columns=['metric_date', 'metric_name'],
    update_columns=['metric_value'],
    source_conn='bigquery_conn',
)
def update_daily_metrics():
    return """
    SELECT
        metric_date,
        metric_name,
        metric_value
    FROM metrics_source
    WHERE metric_date = '{{ ds }}'
    """
```

### Atualização Seletiva de Colunas

Atualize apenas colunas específicas em caso de conflito:

```python
@sql.extract_and_merge(
    output_table=Table(conn_id='postgres_conn', table_name='public.users'),
    conflict_columns=['user_id', 'event_date'],
    update_columns=['event_count', 'last_updated'],
    source_conn='bigquery_conn',
)
def merge_user_events():
    return """
    SELECT
        user_id,
        event_date,
        COUNT(*) as event_count,
        CURRENT_TIMESTAMP() as last_updated
    FROM raw_events
    WHERE event_date = '{{ ds }}'
    GROUP BY user_id, event_date
    """
```

### Com Rastreamento de Timestamp

```python
@sql.extract_and_merge(
    output_table=Table(conn_id='postgres_conn', table_name='audit.change_log'),
    conflict_columns=['change_id'],
    timestamp_column='loaded_at',
    source_conn='bigquery_conn',
)
def sync_changes():
    return """
    SELECT change_id, entity, action
    FROM change_events
    WHERE processed = false
    """
```

### Usando Arquivos SQL

```python
@sql.extract_and_merge(
    output_table=Table(conn_id='postgres_conn', table_name='public.users'),
    conflict_columns=['id'],
    sql_file='sql/user_merge.sql',
    source_conn='bigquery_conn',
)
def merge_users(run_date):
    pass
```

### Modo Dry Run

```python
@sql.extract_and_merge(
    output_table=Table(conn_id='postgres_conn', table_name='test.preview'),
    conflict_columns=['id'],
    source_conn='bigquery_conn',
    dry_run=True,
)
def preview_merge():
    return 'SELECT * FROM updates LIMIT 100'
```

## Como Funciona

1. Planeja a estratégia de execução via `plan_transfer_execution()` (veja [Roteamento Automático de Estratégia Cross-Connection](index.md#roteamento-automatico-de-estrategia-cross-connection))
2. No caminho genérico limitado em múltiplos lotes (`bounded_generic`, `#41`), lê a origem em lotes Arrow de tamanho `batch_size` (padrão `50_000`) e grava cada lote em uma tabela de staging com uma coluna de sequência monotônica `_airsql_seq`:
   - **Deduplicação *last-row-wins* entre lotes**: quando a mesma chave de conflito aparece mais de uma vez ao longo dos lotes, prevalece a última linha recebida — no PostgreSQL via `DISTINCT ON (...) ... ORDER BY ..., _airsql_seq DESC` (`BIGSERIAL`) e no BigQuery via `QUALIFY ROW_NUMBER() OVER (PARTITION BY ... ORDER BY _airsql_seq DESC) = 1` (`int64`).
   - **Coluna reservada `_airsql_seq`**: se a consulta de origem ou a tabela de destino já contiver `_airsql_seq` (comparação *case-insensitive*), a execução falha com `ValueError`.
   - **Evolução de esquema (`schema_contract`)**: colunas novas são adicionadas antes do merge apenas quando há linhas carregadas (origens vazias ignoram `ADD COLUMN` no destino). Quando novas colunas estão sendo adicionadas, qualquer `conflict_columns` ausente na tabela de destino existente levanta `ValueError` antes do staging; as `conflict_columns` já precisam existir na tabela de destino.
   - **`pre_truncate`**: no modo `Merge(pre_truncate=True)` (por exemplo via `@sql.merge` ou `SQLMergeOperator`), se a origem retornar 0 linhas a operação lança `ValueError` e não trunca o destino.
3. Executa o merge/upsert de forma atômica, com rollback e limpeza do staging em falhas no meio do stream:
   - **PostgreSQL**: tabela temporária `ON COMMIT DROP` na mesma transação do upsert.
   - **BigQuery**: tabela de staging com expiração de 24h e remoção em bloco `finally` (emitindo warning de melhor esforço se a exclusão falhar).
   - Se as colunas de conflito coincidirem: faz UPDATE das colunas especificadas
   - Se não houver correspondência: faz INSERT da nova linha
4. Retorna a referência da tabela de destino como string

## Integração com a TaskFlow API

```python
from airflow.sdk import dag
from airsql import sql, Table


@dag(schedule='@daily')
def my_dag():

    @sql.extract_and_merge(
        output_table=Table(conn_id='postgres_conn', table_name='warehouse.dimensions'),
        conflict_columns=['dim_id'],
        source_conn='bigquery_conn',
    )
    def sync_dimensions():
        return "SELECT * FROM dim_updates WHERE date = '{{ ds }}'"

    @sql.query(
        output_table=Table(conn_id='postgres_conn', table_name='reports.fact_table')
    )
    def process_facts():
        return "SELECT * FROM source_facts WHERE date = '{{ ds }}'"

    dimensions = sync_dimensions()
    facts = process_facts()
    facts.set_upstream(dimensions)


my_dag()
```

## Operações Relacionadas

- [`@sql.extract_and_load`](extract-and-load.md) - Extrair e carregar (sem merge)
- [`@sql.merge`](merge.md) - Fazer merge de resultados de consulta SQL
- [`@sql.merge_dataframe`](merge-dataframe.md) - Fazer merge de DataFrame diretamente
