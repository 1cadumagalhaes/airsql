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
| `bucket_name` | `str \| None` | Não* | Nome do bucket GCS (interface legada para GCS; mutuamente exclusivo com `source_path`) |
| `object_name` | `str \| Sequence[str] \| None` | Não* | Caminho(s) do(s) objeto(s) no GCS (interface legada para GCS; mutuamente exclusivo com `source_path`) |
| `source_path` | `ObjectStoragePath \| str \| Path \| Sequence[...]` | Não* | Caminho(s) portátil(is) de origem (com suporte a templates Jinja; mutuamente exclusivo com `bucket_name`/`object_name`) |
| `storage_conn_id` | `str \| None` | Não | ID de conexão do Airflow resolvido em runtime para `source_path` quando não estiver embutido no caminho |
| `postgres_conn_id` | `str` | Sim | ID da conexão PostgreSQL |
| `gcp_conn_id` | `str` | Não | ID da conexão GCP |
| `conflict_columns` | `Sequence[str]` | Não | Colunas para resolução de conflito em upsert |
| `replace` | `bool` | Não | Substituir conteúdo da tabela (padrão: `False`; retrocompatível — usa `TRUNCATE` legado quando `replace_mode` é `None`/`'truncate'`) |
| `replace_mode` | `Literal['truncate', 'reader_safe'] \| None` | Não | Modo de substituição (*keyword-only*; padrão: `None` → `'truncate'` quando `replace=True`). Use `'reader_safe'` para substituição completa sem `AccessExclusiveLock` nem DDL no destino |
| `replace_writer_lock` | `Literal['serialize', 'fail_fast'] \| None` | Não | Estratégia de lock consultivo para escritores concorrentes (*keyword-only*; padrão: `None` → `'serialize'` quando `replace_mode='reader_safe'`). Requer `replace=True` e `replace_mode='reader_safe'` |
| `allow_empty_snapshot` | `bool \| None` | Não | Permite que um snapshot vazio válido apague as linhas do destino (*keyword-only*; padrão: `None` → `True` quando `replace_mode='reader_safe'`). Requer `replace=True` e `replace_mode='reader_safe'` |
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

*Informe `source_path` ou ambos `bucket_name` e `object_name`.

## Caminhos Portáteis com `ObjectStoragePath`

O `airsql.File` continua reservado para templates SQL, enquanto `airflow.sdk.ObjectStoragePath` é a fronteira portátil para E/S de arquivos nas transferências. Use `source_path` para ler de sistemas locais, S3, Azure, memória ou GCS com uma única interface. Os parâmetros legados `bucket_name`/`object_name` continuam totalmente suportados para GCS.

### Exemplos

```python
from airflow.sdk import ObjectStoragePath
from airsql.transfers import GCSToPostgresOperator

# Sistema de arquivos local
local_load = GCSToPostgresOperator(
    task_id='local_to_pg',
    source_path=ObjectStoragePath('file:///data/exports/users.parquet'),
    target_table_name='staging.users',
    postgres_conn_id='postgres_default',
)

# S3 com conn_id do Airflow e template Jinja (resolvido em runtime)
s3_load = GCSToPostgresOperator(
    task_id='s3_to_pg',
    source_path='s3://analytics-bucket/exports/{{ ds }}/events.jsonl',
    storage_conn_id='aws_default',
    target_table_name='staging.events',
    postgres_conn_id='postgres_default',
)

# GCS (mantém GCSHook nativo quando nenhum filesystem fsspec customizado está anexado)
gcs_load = GCSToPostgresOperator(
    task_id='gcs_to_pg_path',
    source_path=ObjectStoragePath('gs://data-bucket/exports/users.csv'),
    gcp_conn_id='google_cloud_default',
    target_table_name='staging.users',
    postgres_conn_id='postgres_default',
)
```

### Esquemas de URI Suportados e Extras de Provedor

| Esquema(s) | Provedor e Filesystem | Instalação / Extra |
|------------|-----------------------|--------------------|
| `file` | `fsspec` embutido (`LocalFileSystem`) | Nenhum provedor cloud extra necessário |
| `gs`, `gcs` | `apache-airflow-providers-google` + `gcsfs` | `uv add "airsql[google]"` (ou `pip install "airsql[google]"`) — hook nativo GCS e carga nativa por URI no BigQuery |
| `s3`, `s3a` | `apache-airflow-providers-amazon` + `s3fs` | `uv add apache-airflow-providers-amazon s3fs` (ou `pip install "apache-airflow-providers-amazon[s3fs]"`) |
| `abfs`, `abfss`, `wasb`, `wasbs`, `az` | `apache-airflow-providers-microsoft-azure` + `adlfs` | `uv add apache-airflow-providers-microsoft-azure adlfs` (ou `pip install "apache-airflow-providers-microsoft-azure" adlfs`) |
| `memory` | `fsspec` embutido (`MemoryFileSystem`) | Registrar via `airflow.sdk.io.attach('memory', fs=MemoryFileSystem())` |

!!! note "Resolução lazy, provedores ausentes e inferência de Asset"
    - **Laziness no parse da DAG**: o AirSQL remove prefixos `conn_id@` em tempo de parse da DAG e resolve conexões e filesystems de nuvem apenas em runtime.
    - **`MissingStorageProviderError`**: quando o pacote do provedor ou filesystem não está instalado em runtime, o AirSQL lança `MissingStorageProviderError` (subclasse de `ImportError`) com o comando exato de instalação.
    - **Caminho nativo GCS**: cargas `gs://`/`gcs://` de um único bucket e uma única conexão efetiva preservam o `GCSHook` nativo sempre que não houver filesystem `fsspec` customizado nem opções extras de armazenamento anexadas.
    - **`Asset` inlets automáticos**: strings sem esquema, relativas ou apenas com template (sem `://`) ignoram a inferência automática de `Asset` no parse da DAG para evitar resolver o diretório de trabalho (CWD) do host.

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

### Substituição Completa Segura para Leitores (`reader_safe`)

Use `replace=True` com `replace_mode='reader_safe'` para substituir uma tabela inteira no PostgreSQL sem bloquear consultas de leitura com `AccessExclusiveLock` e sem executar DDL no destino.

#### Como Funciona

1. **Validação prévia de schema**: valida o schema de origem contra a tabela de destino antes de adquirir locks ou gravar dados.
2. **Lock consultivo de 64 bits por OID**: adquire `pg_advisory_xact_lock` (ou `pg_try_advisory_xact_lock` em modo `fail_fast`) baseado no OID da tabela de destino para coordenar escritores concorrentes.
3. **Staging temporário sem lock exclusivo**: cria `CREATE TEMP TABLE ... ON COMMIT DROP AS SELECT <colunas_correspondentes> FROM target WITH NO DATA`, mantendo apenas `AccessShareLock` no destino durante todo o `COPY` de staging.
4. **Substituição atômica e curta**: executa `DELETE FROM target` seguido de `INSERT INTO target (...) SELECT ... FROM temp` dentro da mesma transação (apenas `RowExclusiveLock`).

Esse fluxo não executa `TRUNCATE`, *rename*, *drop*, *partition swap* nem qualquer DDL na tabela de destino. Ele preserva o OID, views dependentes, *grants*, índices secundários e tabelas particionadas, e nunca escala silenciosamente para DDL bloqueante.

```python
import_task = GCSToPostgresOperator(
    task_id='replace_table_reader_safe',
    bucket_name='data-bucket',
    object_name='exports/full_export.parquet',
    target_table_name='warehouse.full_data',
    postgres_conn_id='postgres_default',
    replace=True,
    replace_mode='reader_safe',
    replace_writer_lock='serialize',
    allow_empty_snapshot=True,
)
```

#### Combinações Legadas e Tabela de Migração

| Flags atuais | Comportamento | Migração |
|--------------|---------------|----------|
| `replace=False` (padrão) | `LoadAppend()` (inalterado) | Sem ação necessária |
| `replace=True` ou `replace=True, replace_mode='truncate'` | `LoadReplace()` (`TRUNCATE`, `AccessExclusiveLock`, inalterado) | Para evitar bloqueio de leitores, adicione `replace_mode='reader_safe'` |
| `replace=True, replace_mode='reader_safe'` | `LoadReaderSafeReplace` (sem `AccessExclusiveLock`, sem DDL no destino) | Já no modo seguro para leitores |
| `replace_mode` com `replace=False` | `ValueError` | Defina `replace=True` ou remova `replace_mode` |
| `replace_writer_lock` ou `allow_empty_snapshot` sem `replace_mode='reader_safe'` | `ValueError` | Defina `replace=True, replace_mode='reader_safe'` ou remova esses argumentos |
| `replace_mode='reader_safe'` + `conflict_columns` / `delete_where` / `partition_column` | `ValueError` (mutuamente exclusivos) | Use apenas um modo de escrita por tarefa |
| `replace_mode='reader_safe'` + `create_if_missing` / `create_if_empty` / `evolve_schema` | `ValueError` (DDL no destino proibido) | Crie ou evolua a tabela previamente fora do modo `reader_safe` |

#### Snapshot Vazio Válido vs Entrada Ausente / Inválida

Quando `allow_empty_snapshot=True` (padrão em `reader_safe`), um snapshot vazio **válido** apaga todas as linhas do destino de forma transacional:

- **Vazio válido (destino esvaziado transacionalmente com `allow_empty_snapshot=True`)**:
  - Parquet com 0 linhas e schema compatível
  - CSV apenas com cabeçalho e schema compatível
  - JSONL de 0 bytes com `source_schema`
- **Rejeitado (destino preservado)**:
  - Objeto ausente ou wildcard sem correspondência (`FileNotFoundError`)
  - CSV de 0 bytes, mesmo com `source_schema` (`ValueError`)
  - JSONL de 0 bytes sem `source_schema` (`ValueError`)
  - Schema vazio incompatível (`ValueError`)
  - Qualquer snapshot vazio quando `allow_empty_snapshot=False` (`ValueError`)

!!! warning "Diferença importante de migração"
    O `replace=True` legado (`TRUNCATE`) ainda trata origem vazia como *no-op*, mantendo as linhas antigas no destino. Em `replace_mode='reader_safe'`, um snapshot vazio válido substitui o destino por `0` linhas quando `allow_empty_snapshot=True`. Use `allow_empty_snapshot=False` se quiser que snapshots vazios falhem explicitamente e preservem os dados anteriores.

#### Escritores Concorrentes

- `replace_writer_lock='serialize'` (**padrão**): enfileira substituições concorrentes na mesma tabela usando `pg_advisory_xact_lock` e respeita `lock_timeout`.
- `replace_writer_lock='fail_fast'`: usa `pg_try_advisory_xact_lock` e lança `ConcurrentSnapshotReplaceError` imediatamente se outra substituição `reader_safe` estiver em andamento, sem gastar I/O de staging.

#### Foreign Keys, Triggers e Sequences

- **Foreign Keys**:
  - Quando o destino é tabela **filha**, o `INSERT` valida as chaves no pai; uma chave órfã causa *rollback* da transação inteira.
  - Quando o destino é tabela **pai** referenciada por `NO ACTION`, o `DELETE` falha (`ForeignKeyViolation`, com *rollback*).
  - Constraints `DEFERRABLE INITIALLY DEFERRED` passam se a chave referenciada permanecer no novo snapshot e falham no `COMMIT` caso seja removida.
- **Triggers**:
  - Triggers `BEFORE`/`AFTER DELETE` e `BEFORE`/`AFTER INSERT` disparam uma vez no destino (nunca na tabela temporária de staging).
  - Triggers `BEFORE`/`AFTER TRUNCATE` nunca disparam.
  - Um trigger `BEFORE INSERT` que suprime todas as linhas (`RETURN NULL`) aborta e faz *rollback* quando há linhas em staging (`> 0`).
- **Sequences**:
  - Colunas `SERIAL` ou `GENERATED BY DEFAULT AS IDENTITY` omitidas no arquivo de entrada nunca são resetadas e avançam exatamente `N` (não `2*N`).
  - IDs explícitos presentes no arquivo são inseridos literalmente, sem avançar ou resetar a sequence.

!!! warning "Cuidado com `ON DELETE CASCADE`"
    O `DELETE` transacional propaga a exclusão para as tabelas filhas **mesmo se a mesma chave pai for reinserida** logo em seguida pelo `INSERT`. Não use `reader_safe` em tabelas pai referenciadas por `ON DELETE CASCADE` se você espera preservar os filhos.

#### Tabelas Particionadas

O modo `reader_safe` funciona em tabelas `PARTITION BY RANGE` existentes via `DELETE + INSERT` transacional, preservando os OIDs da tabela pai e das partições filhas (sem `DETACH`, `ATTACH` ou *rename* DDL).

#### Benchmark e Trade-offs Operacionais vs `TRUNCATE`

Medições reais em PostgreSQL 16, em uma tabela de 20.000 linhas com chave primária + índice secundário e um leitor concorrente contínuo:

| Métrica | `replace_mode='reader_safe'` | `replace=True` legado (`TRUNCATE`) |
|---------|------------------------------|------------------------------------|
| Duração de `AccessExclusiveLock` | `0,0 ms` (`0` ocorrências) | `497,3 ms` (`87` ocorrências) |
| Latência p95 / máx. do leitor | `17,2 ms` / `24,6 ms` (`121` consultas, `0` erros) | `47,5 ms` / `498,9 ms` (`36` consultas, `0` erros) |
| WAL gerado | `6.240.392` bytes (~`5,95 MiB`) | `4.049.536` bytes (~`3,86 MiB`) |
| *Dead tuples* criadas | `20.000` | `0` |
| Tempo total da carga | `975,0 ms` | `756,6 ms` |

!!! note "Ajuste de autovacuum e WAL"
    Em substituições frequentes de tabelas grandes, monitore o *autovacuum* para garantir que ele acompanhe as *dead tuples* geradas pelo `DELETE` e dimensione WAL e *checkpoints* considerando aproximadamente `1,5x` de amplificação de escrita em relação ao `TRUNCATE`.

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
