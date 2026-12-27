---
description: "@sql.merge faz upsert das linhas de uma consulta nas colunas de conflito, com a lista de atualização que você declarar."
---

# Merge/Upsert

O decorator `@sql.merge` e o `SQLMergeOperator` executam SQL e fazem merge (upsert) dos resultados em uma tabela, atualizando linhas existentes ou inserindo novas com base nas colunas de conflito.

## Uso com Operador

```python
from airsql.operators import SQLMergeOperator
from airsql import Table

merge_task = SQLMergeOperator(
    task_id='upsert_users',
    sql='SELECT id, name, email, updated_at FROM staging_users',
    output_table=Table(conn_id='postgres_conn', table_name='public.users'),
    conflict_columns=['id'],
    update_columns=['name', 'email', 'updated_at'],
    source_conn='postgres_conn',
    pre_truncate=False,
)

merge_task.execute(context)
```

### Parâmetros

| Parâmetro | Tipo | Obrigatório | Descrição |
|-----------|------|-------------|-----------|
| `task_id` | `str` | Sim | Identificador único da task |
| `sql` | `str` | Sim | Consulta SQL a ser executada |
| `output_table` | `Table` | Sim | Referência da tabela de destino |
| `conflict_columns` | `List[str]` | Sim | Colunas para detecção de conflito (cláusula ON) |
| `update_columns` | `List[str]` | Não | Colunas a atualizar em conflito (padrão: todas exceto as de conflito) |
| `source_conn` | `str` | Sim | ID de conexão do banco de dados de origem |
| `pre_truncate` | `bool` | Não | Se True, trunca antes do merge |
| `update_where` | `str` | Não | Predicado opcional no `DO UPDATE ... WHERE` para filtrar atualizações |
| `dry_run` | `bool` | Não | Se True, simula sem gravar |
| `dynamic_params` | `dict` | Não | Parâmetros para mapeamento dinâmico de tasks |

## Uso com Decorator

```python
from airsql import sql, Table


@sql.merge(
    output_table=Table(conn_id='postgres_conn', table_name='public.users'),
    conflict_columns=['id'],
    source_conn='postgres_conn',
)
def upsert_users():
    return 'SELECT id, name, email, updated_at FROM staging_users'


merge_task = upsert_users()
```

## Exemplos

### Conflito em Coluna Única

```python
@sql.merge(
    output_table=Table(conn_id='postgres_conn', table_name='public.products'),
    conflict_columns=['sku'],
    source_conn='postgres_conn',
)
def sync_products():
    return """
    SELECT sku, name, price, updated_at
    FROM staging_products
    """
```

### Conflito em Chave Composta

```python
@sql.merge(
    output_table=Table(conn_id='postgres_conn', table_name='analytics.daily_metrics'),
    conflict_columns=['metric_date', 'metric_name'],
    source_conn='postgres_conn',
)
def update_metrics():
    return """
    SELECT 
        metric_date,
        metric_name,
        metric_value,
        updated_at
    FROM raw_metrics
    """
```

### Atualização Seletiva de Colunas

Atualize apenas colunas específicas em caso de conflito:

```python
@sql.merge(
    output_table=Table(conn_id='postgres_conn', table_name='public.users'),
    conflict_columns=['id'],
    update_columns=['name', 'email', 'last_login'],
    source_conn='postgres_conn',
)
def update_user_profiles():
    return """
    SELECT id, name, email, last_login, created_at
    FROM user_updates
    """
```

### Pré-Truncate Antes do Merge

```python
@sql.merge(
    output_table=Table(conn_id='postgres_conn', table_name='reporting.current_state'),
    conflict_columns=['entity_id'],
    pre_truncate=True,
    source_conn='postgres_conn',
)
def rebuild_current_state():
    return """
    SELECT entity_id, state_value, updated_at
    FROM entity_snapshot
    WHERE is_current = true
    """
```

### Merge a partir do BigQuery

```python
@sql.merge(
    output_table=Table(conn_id='postgres_conn', table_name='warehouse.synced_data'),
    conflict_columns=['id'],
)
def merge_from_bigquery(source_table):
    return 'SELECT * FROM {{ source_table }}'


task = merge_from_bigquery(
    source_table=Table(conn_id='bigquery_conn', table_name='analytics.export_data')
)
```

### Usando Arquivos SQL

```python
@sql.merge(
    output_table=Table(conn_id='postgres_conn', table_name='public.users'),
    conflict_columns=['user_id', 'event_date'],
    update_columns=['event_count', 'last_updated'],
    sql_file='sql/user_events_merge.sql',
)
def merge_user_events(run_date):
    pass
```

## Como o Merge Funciona

1. Executa a consulta SQL para obter os dados de origem
2. Carrega os resultados em um DataFrame pandas
3. Insere as linhas usando a semântica de upsert específica do backend
4. Retorna a referência da tabela como string

Para destinos PostgreSQL, o AirSQL usa `INSERT ... ON CONFLICT ... DO UPDATE` e
converte valores escalares de pandas, NumPy e PyArrow para valores nativos do Python antes
de executar o merge. Linhas existentes só são atualizadas quando os valores selecionados são
diferentes, usando uma guarda `IS DISTINCT FROM` para evitar atualizações físicas sem efeito (*no-op*).

### Exemplo PostgreSQL (SQL Gerado)

```sql
INSERT INTO users (id, name, email, updated_at)
VALUES (?, ?, ?, ?)
ON CONFLICT (id) 
DO UPDATE SET 
    name = EXCLUDED.name,
    email = EXCLUDED.email,
    updated_at = EXCLUDED.updated_at
WHERE (users.name, users.email, users.updated_at)
IS DISTINCT FROM (EXCLUDED.name, EXCLUDED.email, EXCLUDED.updated_at)
```

Isso reduz WAL, *dead tuples* e desgaste de índices em merges grandes onde muitas linhas
já contêm os mesmos valores.

## Casos de Uso

| Cenário | Colunas de Conflito | Colunas de Atualização |
|---------|---------------------|------------------------|
| Sincronização de usuários | `user_id` | Todas exceto `created_at` |
| Métricas diárias | `date`, `metric_name` | Apenas `value` |
| Estoque de produtos | `sku` | `quantity`, `price` |
| Deduplicação de eventos | `event_id` | Nenhuma (apenas inserção) |

## Tabelas Temporárias

Tabelas temporárias são descartadas automaticamente após o merge:

```python
temp_table = Table(conn_id='postgres_conn', table_name='temp.staging', temporary=True)


@sql.merge(output_table=temp_table, conflict_columns=['id'])
def process_batch():
    return 'SELECT * FROM batch_data'
```

## Slowly Changing Dimension Tipo 2 (SCD2)

O modo declarativo `modes.SCD2` mantém histórico completo de dimensões usando
SQL nativo e transacional no warehouse de destino, sem trazer dados para o
worker Python. Você pode invocá-lo via `@sql.query(output_table=..., mode=modes.SCD2(...))`,
`SQLQueryOperator(..., mode=modes.SCD2(...))`, `SQLToTableOperator(..., mode=modes.SCD2(...))`
ou diretamente pelo método `execute_sql_to_table` de `PostgresBackend` e
`BigQueryBackend`.

> **Nota:** intencionalmente **não existe decorator `@sql.scd2`**. Invoque
> `modes.SCD2(...)` por meio de `@sql.query(output_table=..., mode=modes.SCD2(...))`,
> `SQLQueryOperator(..., mode=modes.SCD2(...))`,
> `SQLToTableOperator(..., mode=modes.SCD2(...))` ou `execute_sql_to_table(...)`
> em `PostgresBackend` / `BigQueryBackend`.
> `PostgresBackend.write_dataframe` e `BigQueryBackend.write_dataframe` rejeitam
> `modes.SCD2` com `TypeError`, enquanto `TrinoBackend` e `DuckDBBackend` falham
> de forma fechada (*fail-closed*) com `ValueError` tanto em
> `execute_sql_to_table` quanto em `write_dataframe`.

### Uso com `@sql.query`

```python
from airsql import Table, modes, sql


@sql.query(
    output_table=Table(
        conn_id='postgres_conn',
        table_name='warehouse.dim_customers',
        db_type='postgres',
    ),
    source_conn='postgres_conn',
    mode=modes.SCD2(
        business_keys=('customer_id',),
        tracked_columns=('full_name', 'plan_tier'),
        effective_at_column='updated_at',
        duplicate_key_policy='deduplicate_latest',
        late_arrival_policy='error',
    ),
)
def sync_dim_customers():
    return """
    SELECT customer_id, full_name, plan_tier, updated_at
    FROM staging.customers
    """
```

### Uso com `SQLToTableOperator` (ou `SQLQueryOperator`)

```python
from datetime import UTC, datetime

from airsql import Table, modes
from airsql.operators import SQLToTableOperator

scd2_customers = SQLToTableOperator(
    task_id='sync_dim_customers',
    sql="""
    SELECT customer_id, full_name, plan_tier, updated_at
    FROM staging.customers
    """,
    output_table=Table(
        conn_id='postgres_conn',
        table_name='warehouse.dim_customers',
        db_type='postgres',
    ),
    source_conn='postgres_conn',
    mode=modes.SCD2(
        business_keys=('customer_id',),
        tracked_columns=('full_name', 'plan_tier'),
        effective_at_column='updated_at',
        duplicate_key_policy='deduplicate_latest',
        late_arrival_policy='error',
    ),
)
```

Você também pode usar um timestamp de corte fixo e determinístico com
`effective_at` (por exemplo, `datetime(2026, 1, 15, 0, 0, tzinfo=UTC)` ou uma
string ISO-8601 com fuso horário explícito) em vez de `effective_at_column`.

### Uso direto com Backends

```python
from datetime import UTC, datetime

from airsql import Table, modes
from airsql.backends.bigquery import BigQueryBackend
from airsql.backends.postgres import PostgresBackend

pg = PostgresBackend(conn_id='postgres_conn')
pg.execute_sql_to_table(
    'SELECT customer_id, full_name, plan_tier FROM staging.customers',
    target=Table(
        conn_id='postgres_conn',
        table_name='warehouse.dim_customers',
        db_type='postgres',
    ),
    mode=modes.SCD2(
        business_keys=('customer_id',),
        effective_at=datetime(2026, 1, 15, 0, 0, tzinfo=UTC),
    ),
)

bq = BigQueryBackend(conn_id='bigquery_conn', location='us-central1')
bq.execute_sql_to_table(
    'SELECT customer_id, full_name, plan_tier, updated_at FROM staging.customers',
    target=Table(
        conn_id='bigquery_conn',
        table_name='analytics.dim_customers',
        db_type='bigquery',
        location='us-central1',
    ),
    mode=modes.SCD2(
        business_keys=('customer_id',),
        tracked_columns=('full_name', 'plan_tier'),
        effective_at_column='updated_at',
        open_valid_to='9999-12-31T00:00:00+00:00',
        is_current_column=None,
    ),
)
```

### Parâmetros de `modes.SCD2`

| Parâmetro | Tipo | Padrão | Descrição |
|-----------|------|--------|-----------|
| `business_keys` | `tuple[str, ...]` | *(obrigatório)* | Colunas que identificam a entidade de negócio (não podem conter `NULL` na origem) |
| `tracked_columns` | `tuple[str, ...] \| None` | `None` | Colunas comparadas para detectar novas versões; quando `None`, resolve automaticamente todas as colunas de dados exceto `business_keys`, `effective_at_column` e `deduplicate_order_by` |
| `valid_from_column` | `str` | `'valid_from'` | Nome da coluna de início da vigência (inclusive) |
| `valid_to_column` | `str` | `'valid_to'` | Nome da coluna de fim da vigência (exclusivo) |
| `open_valid_to` | `datetime \| str \| None` | `None` | Sentinela UTC opcional para linhas correntes (`None` grava `NULL` em `valid_to_column`) |
| `is_current_column` | `str \| None` | `'is_current'` | Flag booleana indicando a versão corrente (`None` desabilita a coluna) |
| `effective_at` | `datetime \| str \| None` | `None` | Timestamp UTC único para todo o lote (exige fuso horário explícito; mutuamente exclusivo com `effective_at_column`) |
| `effective_at_column` | `str \| None` | `None` | Coluna da origem com o timestamp de vigência de cada linha (cast para `TIMESTAMPTZ` / `TIMESTAMP`; mutuamente exclusivo com `effective_at`) |
| `duplicate_key_policy` | `Literal['error', 'deduplicate_latest']` | `'error'` | Como tratar chaves de negócio duplicadas no mesmo lote (`'error'` levanta `SCD2DuplicateKeyError`; `'deduplicate_latest'` ordena por `deduplicate_order_by` ou `effective_at_column` com `DESC NULLS LAST` e mantém uma linha por chave) |
| `late_arrival_policy` | `Literal['error', 'ignore']` | `'error'` | Como tratar linhas tardias ou conflitantes em relação ao histórico existente |
| `deduplicate_order_by` | `tuple[str, ...] \| None` | `None` | Colunas de ordenação (`DESC NULLS LAST`) usadas quando `duplicate_key_policy='deduplicate_latest'` (usa `effective_at_column` automaticamente se omitido). Inclua colunas suficientes para desempatar de forma única, pois a escolha entre linhas empatadas não é especificada pelo SQL |

As validações de configuração exigem nomes de coluna não vazios, sem espaços
nas extremidades nem caracteres de controle, sem uso de colunas internas
reservadas (`_airsql_scd2_eff_at`, `_airsql_scd2_action`, `_airsql_scd2_op`,
`_airsql_scd2_rn`), e sem sobreposição entre `business_keys`, `tracked_columns`
e colunas de histórico. `effective_at_column` não pode colidir com
`business_keys`, `tracked_columns`, `valid_to_column` ou `is_current_column`
(mas pode coincidir com `valid_from_column`).

### Intervalos de Validade e Semântica de Linha Corrente

- **Intervalo semiaberto `[valid_from, valid_to)`:** cada versão é válida desde
  `valid_from` (inclusive) até `valid_to` (exclusivo). Quando uma chave muda, a
  versão anterior recebe `valid_to = effective_at` e a nova inicia com
  `valid_from = effective_at`.
- **Linhas abertas (`NULL` vs sentinela UTC):** por padrão (`open_valid_to=None`),
  linhas correntes mantêm `valid_to` como `NULL`. Ao informar `open_valid_to`,
  o valor é normalizado para UTC ISO-8601 e usado como limite superior aberto
  (com `effective_at < open_valid_to` obrigatório).
- **Flag `is_current_column` opcional:** com o padrão `'is_current'`, a versão
  corrente é marcada como `TRUE` e versões fechadas como `FALSE`. Com
  `is_current_column=None`, nenhuma coluna booleana é criada ou atualizada, e a
  identificação de linha corrente usa `valid_to IS NULL` (ou
  `valid_to IS NOT DISTINCT FROM open_valid_to`).
- **Timestamps UTC determinísticos:** `effective_at` e `open_valid_to` são
  convertidos para UTC ISO-8601 e recebem cast explícito para `TIMESTAMPTZ` no
  PostgreSQL e `TIMESTAMP` no BigQuery. Quando nem `effective_at` nem
  `effective_at_column` são definidos, o plano usa o instante UTC atual
  (`datetime.now(UTC)`).
- **Colunas de controle exclusivas da origem:** na criação inicial da tabela,
  `effective_at_column` e as colunas de `deduplicate_order_by` que não estejam
  em `business_keys` nem em `tracked_columns` explícitas são excluídas do
  esquema de destino. Na resolução automática de `tracked_columns`,
  `effective_at_column` e `deduplicate_order_by` também são excluídas.

### Detecção de Mudanças Segura para `NULL`

A comparação entre o lote de origem e a linha corrente usa `IS DISTINCT FROM`
para cada coluna em `tracked_columns`:

- `NULL -> valor` e `valor -> NULL` são tratados como mudança real, fechando a
  versão anterior e inserindo uma nova.
- `NULL -> NULL` e alterações apenas em colunas não rastreadas são *no-op* (não
  geram nova versão).
- Chaves de negócio ausentes do lote de origem permanecem intocadas no destino.

### Políticas de Chaves Duplicadas e Chegada Tardia

- **`duplicate_key_policy`:**
  - `'error'` *(padrão)*: detecta chaves duplicadas na origem antes de alterar a
    tabela de destino, levanta `SCD2DuplicateKeyError` e faz rollback.
  - `'deduplicate_latest'`: ordena linhas duplicadas por chave de negócio usando `deduplicate_order_by` (ou `effective_at_column` quando `deduplicate_order_by` for `None`) `DESC NULLS LAST` via `ROW_NUMBER() OVER (PARTITION BY <business_keys> ORDER BY <colunas> DESC NULLS LAST)` e mantém apenas a linha `rn = 1`. Exige `effective_at_column` ou `deduplicate_order_by`. Inclua colunas de ordenação suficientes para desempatar de forma única e garantir seleção determinística, pois a escolha entre linhas empatadas com chaves de ordenação idênticas não é especificada pelo SQL.
- **`late_arrival_policy`:**
  - `'error'` *(padrão)*: levanta `SCD2LateArrivalError` se alguma linha tiver
    `effective_at < valid_from` da versão corrente, sobrepor qualquer intervalo
    fechado `[valid_from, valid_to)`, ou apresentar mudança conflitante no mesmo
    `effective_at` da linha corrente.
  - `'ignore'`: descarta do stage apenas as linhas tardias ou conflitantes e
    processa normalmente as demais linhas válidas do mesmo lote.

### Replay Idempotente e Recuperação de Falhas

- **Idempotência:** reexecutar um lote idêntico com o mesmo `effective_at`
  classifica as linhas existentes como `'unchanged'` (*no-op*), sem fechar nem
  inserir versões duplicadas.
- **Validação prévia de origem:** chaves de negócio nulas, valores nulos em
  `effective_at_column` ou `effective_at_column >= open_valid_to` levantam
  `SCD2ValidationError` antes de qualquer modificação persistida.
- **Rollback atômico:** qualquer erro de validação ou SQL desfaz a transação
  inteira sem deixar linhas parcialmente fechadas, preservando intervalos
  `[valid_from, valid_to)` sem sobreposição e exatamente uma linha corrente por
  chave de negócio.

### Execução Nativa no Warehouse e Matriz de Suporte

| Backend | Comportamento com `modes.SCD2` |
|---------|--------------------------------|
| **PostgreSQL** (`PostgresBackend`) | SQL nativo transacional com tabelas temporárias `ON COMMIT DROP`, `LOCK TABLE ... IN SHARE ROW EXCLUSIVE MODE`, e `UPDATE` de fechamento executado **antes** do `INSERT` das novas versões — compatível com índices únicos parciais `WHERE is_current` e chaves substitutas `BIGSERIAL`. |
| **BigQuery** (`BigQueryBackend`) | Script SQL nativo com guardas de validação (`RAISE USING MESSAGE`) antes de `CREATE TABLE ... AS SELECT` na carga inicial e `BEGIN TRANSACTION; ... MERGE ...; COMMIT TRANSACTION;` com `EXCEPTION WHEN ERROR THEN ROLLBACK TRANSACTION; RAISE;` em tabelas existentes. |
| **Trino** (`TrinoBackend`) | Rejeição *fail-closed* com `ValueError` explícito tanto em `execute_sql_to_table` quanto em `write_dataframe`, informando que `scd2` não é suportado e que a materialização declarativa requer `PostgresBackend` ou `BigQueryBackend`. |
| **DuckDB** (`DuckDBBackend`) | Rejeição *fail-closed* com `ValueError` explícito tanto em `execute_sql_to_table` quanto em `write_dataframe`, informando que `DuckDBBackend` é somente leitura para consultas locais limitadas; use `PostgresBackend` ou `BigQueryBackend`. |

> **DataFrames:** `PostgresBackend.write_dataframe` e
> `BigQueryBackend.write_dataframe` rejeitam `modes.SCD2` com `TypeError`,
> enquanto `TrinoBackend` e `DuckDBBackend` falham de forma fechada
> (*fail-closed*) com `ValueError` tanto em `execute_sql_to_table` quanto em
> `write_dataframe` — use `execute_sql_to_table` em `PostgresBackend` ou
> `BigQueryBackend` para execução SQL nativa no warehouse.

## Operações Relacionadas

- [`@sql.query`](query.md) - Gravar resultados em uma tabela
- [`@sql.append`](append.md) - Adicionar sem detecção de conflitos
- [`@sql.merge_dataframe`](merge-dataframe.md) - Fazer merge de DataFrame diretamente
