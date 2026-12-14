---
description: "Carregue arquivos CSV, JSONL ou Parquet do Google Cloud Storage diretamente para uma tabela PostgreSQL."
---

# GCS para PostgreSQL

Importe dados de arquivos do Google Cloud Storage diretamente para tabelas PostgreSQL.

## Uso do Operador

```python
from airsql.transfers import GCSToPostgresOperator

import_data = GCSToPostgresOperator(
    task_id='gcs_to_pg_import',
    bucket_name='data-bucket',
    object_name='exports/users.jsonl',
    target_table_name='staging.import_table',
    postgres_conn_id='postgres_default',
    gcp_conn_id='google_cloud_default',
)
```

### Parâmetros

| Parâmetro | Tipo | Obrigatório | Descrição |
|-----------|------|-------------|-----------|
| `target_table_name` | `str` | Sim | Tabela PostgreSQL (`schema.table`) |
| `bucket_name` | `str` | Sim | Nome do bucket GCS |
| `object_name` | `str` | Sim | Caminho do objeto no GCS |
| `postgres_conn_id` | `str` | Sim | ID da conexão PostgreSQL |
| `gcp_conn_id` | `str` | Não | ID da conexão GCP |
| `conflict_columns` | `Sequence[str]` | Não | Colunas para resolução de conflito em upsert |
| `replace` | `bool` | Não | Substituir conteúdo da tabela (padrão: `False`) |
| `delete_where` | `str` | Não | Predicado `WHERE` para exclusão antes da inserção (mutuamente exclusivo com `replace`, `conflict_columns`, `partition_column`) |
| `partition_column` | `str` | Não | Coluna de partição para troca atômica de partições (*partition swap*) |
| `update_where` | `str` | Não | Predicado opcional no `DO UPDATE ... WHERE` durante upserts |
| `create_if_missing` | `bool` | Não | Criar tabela se ausente (padrão: `False`) |
| `create_if_empty` | `bool` | Não | Criar tabela vazia se a origem estiver vazia (padrão: `False`) |
| `evolve_schema` | `bool` | Não | Adicionar colunas novas automaticamente quando a tabela já existe (padrão: `False`) |
| `primary_key` | `Sequence[str]` | Não | Colunas de chave primária ao criar tabela |
| `grant_table_privileges` | `bool` | Não | Opt-in: conceder privilégios `ALL` para `PUBLIC` (padrão: `False`) |
| `source_schema` | `Mapping[str, str]` | Não | Tipos das colunas de origem para coerção de tipos |
| `postgres_type_overrides` | `Mapping[str, str]` | Não | Dicas de tipo PostgreSQL por coluna usadas ao criar tabelas de destino |
| `audit_cols_to_exclude` | `Iterable[str]` | Não | Colunas excluídas do `UPDATE` em upserts |
| `lock_timeout` | `int \| str` | Não | Timeout de lock no PostgreSQL para operações DDL/DML |
| `statement_timeout` | `int \| str` | Não | Timeout de execução no PostgreSQL |
| `batch_size` | `int` | Não | Linhas lidas e carregadas por lote (padrão: `50000`) |
| `emit_asset` | `bool` | Não | Emitir `inlets`/`outlets` de `Asset` do Airflow (padrão: `True`) |
| `dry_run` | `bool` | Não | Simular sem gravar (padrão: `False`) |

## Exemplos

### Importação Básica

```python
import_task = GCSToPostgresOperator(
    task_id='import_data',
    bucket_name='data-bucket',
    object_name='exports/users.csv',
    target_table_name='staging.users',
    postgres_conn_id='postgres_default',
)
```

### Importação JSONL

```python
import_task = GCSToPostgresOperator(
    task_id='import_jsonl',
    bucket_name='data-bucket',
    object_name='exports/events.jsonl',
    target_table_name='staging.events',
    postgres_conn_id='postgres_default',
)
```

### Importação Parquet

```python
import_task = GCSToPostgresOperator(
    task_id='import_parquet',
    bucket_name='data-bucket',
    object_name='exports/data.parquet',
    target_table_name='warehouse.data',
    postgres_conn_id='postgres_default',
)
```

### Com Upsert

Os upserts usam `conflict_columns` para identificar linhas existentes. O AirSQL carrega as linhas recebidas em uma tabela temporária no PostgreSQL e, em seguida, executa uma única instrução `INSERT ... SELECT ... ON CONFLICT` baseada em conjunto na tabela de destino.

```python
import_task = GCSToPostgresOperator(
    task_id='upsert_data',
    bucket_name='data-bucket',
    object_name='exports/user_updates.parquet',
    target_table_name='public.users',
    postgres_conn_id='postgres_default',
    conflict_columns=['id'],
)
```

Se o arquivo de entrada contiver chaves de conflito duplicadas, o AirSQL mantém a última linha antes de carregar a tabela temporária. Isso evita o erro `ON CONFLICT DO UPDATE command cannot affect row a second time` do PostgreSQL, mantendo o comportamento prático anterior de *last-write-wins*.

### Substituir Tabela

```python
import_task = GCSToPostgresOperator(
    task_id='replace_table',
    bucket_name='data-bucket',
    object_name='exports/full_export.jsonl',
    target_table_name='warehouse.full_data',
    postgres_conn_id='postgres_default',
    replace=True,
)
```

### Criar Tabela Se Ausente

```python
import_task = GCSToPostgresOperator(
    task_id='import_or_create',
    bucket_name='data-bucket',
    object_name='exports/new_table.csv',
    target_table_name='staging.new_table',
    postgres_conn_id='postgres_default',
    create_if_missing=True,
)
```

### Criar Se a Origem Estiver Vazia

```python
import_task = GCSToPostgresOperator(
    task_id='import_empty',
    bucket_name='data-bucket',
    object_name='exports/might_be_empty.csv',
    target_table_name='staging.data',
    postgres_conn_id='postgres_default',
    create_if_empty=True,
)
```

### Com Schema de Origem

```python
import_task = GCSToPostgresOperator(
    task_id='import_with_schema',
    bucket_name='data-bucket',
    object_name='exports/data.parquet',
    target_table_name='public.data',
    postgres_conn_id='postgres_default',
    source_schema={'id': 'INTEGER', 'amount': 'FLOAT', 'created_at': 'TIMESTAMP'},
)
```

### Com Sobrescrita de Tipos PostgreSQL

Use `postgres_type_overrides` para forçar tipos de coluna específicos quando `create_if_missing` ou `create_if_empty` precisarem criar a tabela de destino.

```python
import_task = GCSToPostgresOperator(
    task_id='import_with_type_hints',
    bucket_name='data-bucket',
    object_name='exports/data.parquet',
    target_table_name='public.data',
    postgres_conn_id='postgres_default',
    create_if_missing=True,
    source_schema={
        'followers_count': 'INT64',
        'account_views_count': 'INT64',
    },
    postgres_type_overrides={
        'followers_count': 'BIGINT',
        'account_views_count': 'BIGINT',
    },
)
```

### Dry Run

```python
import_task = GCSToPostgresOperator(
    task_id='test_import',
    bucket_name='data-bucket',
    object_name='exports/large_file.parquet',
    target_table_name='staging.test',
    postgres_conn_id='postgres_default',
    dry_run=True,
)
```

## Como Funciona

1. Baixa o arquivo do GCS
2. Detecta o formato pela extensão do arquivo (`parquet`, `csv`, `jsonl`; arquivos Avro não são suportados e são rejeitados)
3. Lê os dados em lotes com memória limitada (`batch_size`)
4. Faz a coerção dos tipos de coluna para corresponder ao schema do PostgreSQL
5. Trata colunas JSON automaticamente
6. Insere, substitui, realiza troca de partição (incluindo partições diárias em UTC para `TIMESTAMP`/`TIMESTAMPTZ` com intervalo `[início, início + 1 dia)`) ou faz upsert dos dados no PostgreSQL

O AirSQL transmite gravações para o PostgreSQL usando `COPY` do PostgreSQL (`COPY FROM STDIN` via psycopg3) em vez de depender do `pandas.to_sql` ou de inserção linha a linha nos caminhos críticos de carga. Isso preserva inteiros anuláveis, booleanos, floats e valores escalares baseados em PyArrow ao carregar arquivos Parquet, CSV ou JSONL em colunas do PostgreSQL.

## Formatos Suportados

| Formato | Extensão | Caso de Uso |
|---------|----------|-------------|
| CSV | `.csv` | Dados tabulares simples |
| JSONL | `.jsonl` | Dados aninhados, colunas JSON |
| Parquet | `.parquet` | Armazenamento colunar, analytics |

O formato é detectado automaticamente a partir do nome do arquivo. Formatos fora de Parquet, CSV e JSONL (como Avro) são rejeitados.

## Modo Upsert

Use colunas de conflito para merge/upsert:

```python
import_task = GCSToPostgresOperator(
    task_id='merge_updates',
    bucket_name='data-bucket',
    object_name='updates/products.csv',
    target_table_name='public.products',
    postgres_conn_id='postgres_default',
    conflict_columns=['sku'],
    # Only update these columns on conflict
)
```

O modo upsert é otimizado para lotes maiores:

1. As linhas são carregadas em uma tabela temporária de staging usando `COPY` do PostgreSQL.
2. O AirSQL deduplica as linhas em staging via SQL com `DISTINCT ON` por `conflict_columns` (mantendo a última linha na ordem de carga) e insere na tabela de destino com `ON CONFLICT`.
3. As linhas existentes só são atualizadas quando os valores selecionados são realmente diferentes.

Para linhas inalteradas, o AirSQL adiciona uma guarda `IS DISTINCT FROM` para evitar atualizações físicas desnecessárias. Isso reduz WAL, dead tuples, desgaste de índices e trabalho de autovacuum em tabelas PostgreSQL grandes.

O SQL gerado é equivalente a:

```sql
CREATE TEMP TABLE _upsert_target_xxx
(LIKE target INCLUDING DEFAULTS)
ON COMMIT DROP;

INSERT INTO target AS target (id, name, updated_at)
SELECT staging.id, staging.name, staging.updated_at
FROM _upsert_target_xxx AS staging
ON CONFLICT (id) DO UPDATE SET
    name = EXCLUDED.name,
    updated_at = EXCLUDED.updated_at
WHERE (target.name, target.updated_at)
IS DISTINCT FROM (EXCLUDED.name, EXCLUDED.updated_at);
```

## Coerção de Tipos

Faz a coerção automática de tipos entre BigQuery e PostgreSQL:

| BigQuery | PostgreSQL |
|----------|------------|
| `INT64` / `INTEGER` | `BIGINT` |
| `FLOAT` / `FLOAT64` | `DOUBLE PRECISION` |
| `NUMERIC` / `BIGNUMERIC` | `NUMERIC` |
| `BOOLEAN` / `BOOL` | `BOOLEAN` |
| `STRING` | `TEXT` |
| `BYTES` | `BYTEA` |
| `DATE` | `DATE` |
| `DATETIME` | `TIMESTAMP` |
| `TIME` | `TIME` |
| `TIMESTAMP` | `TIMESTAMPTZ` |
| `JSON` | `JSONB` |

### PyArrow e Tipos Anuláveis

Ao carregar dados em Parquet ou baseados em Arrow, o pandas pode expor valores como dtypes de extensão anuláveis ou objetos escalares do PyArrow. O AirSQL converte esses valores para escalares nativos do Python antes de gravar no PostgreSQL, garantindo que `BIGINT`, `BOOLEAN`, `DOUBLE PRECISION` e colunas anuláveis recebam valores tipados em vez de texto.
