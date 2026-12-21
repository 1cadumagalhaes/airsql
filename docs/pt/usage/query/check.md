---
description: "@sql.check transforma uma condição SQL em um portão de qualidade de dados: a task falha quando a consulta indica."
---

# Verificações de Qualidade de Dados

O decorator `@sql.check` e o `SQLCheckOperator` executam verificações de qualidade de dados em SQL que passam se todos os valores retornados forem verdadeiros (*truthy*). Ambos compartilham a mesma definição lógica (`op.definition` / `op.inspect_static()`) e aceitam SQL inline, um objeto `File` ou `sql_file`, resolvido de forma preguiçosa (*lazy*) em tempo de execução da task.

## Uso com Operador

```python
from airsql.operators import SQLCheckOperator

check_task = SQLCheckOperator(
    task_id='check_no_nulls',
    sql='SELECT COUNT(*) = 0 FROM users WHERE id IS NULL',
    source_conn='postgres_conn',
    retries=2,
)

check_task.execute(context)
```

### Parâmetros

| Parâmetro | Tipo | Obrigatório | Descrição |
|-----------|------|-------------|-----------|
| `task_id` | `str` | Sim | Identificador único da task |
| `sql` | `str \| File` | Não | Consulta SQL de verificação ou referência `File`, lida de forma preguiçosa em tempo de execução (obrigatória a menos que `sql_file` seja informado) |
| `sql_file` | `str \| Path` | Não | Caminho para um arquivo SQL lido de forma preguiçosa em tempo de execução (alternativa a `sql`) |
| `source_conn` | `str` | Condicional | ID de conexão do banco de dados (obrigatório para checks em banco; omita ao usar `file_sources`) |
| `retries` | `int` | Não | Número de tentativas (padrão: 1) |
| `conn_id` | `str` | Não | Parâmetro alternativo de conexão |
| `query_params` | `Mapping[str, Any]` | Não | Parâmetros vinculados encaminhados à execução da consulta |
| `location` | `str` | Não | Localização do job no BigQuery (resolução: `location` → `hook_params['location']` → `Table.location` de entrada correspondente → `extra.location` da conexão → `'us-central1'`) |
| `maximum_bytes_billed` | `int` | Não | Limite máximo de bytes faturados no BigQuery |
| `lock_timeout` | `int \| str` | Não | `lock_timeout` da sessão no PostgreSQL |
| `statement_timeout` | `int \| str` | Não | `statement_timeout` da sessão no PostgreSQL |
| `timeout_seconds` | `float` | Não | Timeout em segundos (número finito positivo); deriva o menor `statement_timeout` no PostgreSQL e `job_timeout_ms` no BigQuery, roteando checks do PostgreSQL pelo `PostgresBackend` |
| `file_sources` | `Mapping[str, Any]` | Não | Fontes nomeadas locais ou `ObjectStoragePath` para checks de arquivo via DataFusion (*keyword-only*; mutuamente exclusivo com `conn_id`/`source_conn` e `deferrable=True`) |
| `file_check_policy` | `FileCheckPolicy` | Não | Política de execução limitada para checks de arquivo no DataFusion (*keyword-only*; exige `file_sources`) |
| `allowed_directories` | `Sequence[str \| Path]` | Não | Diretórios locais aprovados para checks de arquivos locais (*keyword-only*; exige `file_sources`) |
| `storage_conn_id` | `str` | Não | ID de conexão padrão do Airflow para fontes remotas em object storage (*keyword-only*; exige `file_sources`) |

## Uso com Decorator

```python
from airsql import sql


@sql.check(conn_id='postgres_conn')
def check_no_nulls():
    return 'SELECT COUNT(*) = 0 FROM users WHERE id IS NULL'


check_task = check_no_nulls()
```

Chamar a função decorada retorna um `XComArg` do Airflow encapsulando um `SQLCheckOperator` (use `.operator` para inspecionar o operador encapsulado). O corpo da função ou `sql_file` é avaliado uma vez por tentativa da task em tempo de execução, nunca durante o parsing da DAG; a função pode retornar uma string SQL ou um `airsql.File`.

### Parâmetros

| Parâmetro | Tipo | Obrigatório | Descrição |
|-----------|------|-------------|-----------|
| `conn_id` | `str` | Não | ID de conexão do banco de dados |
| `source_conn` | `str` | Não | Parâmetro alternativo de conexão |
| `sql_file` | `str` | Não | Caminho para um arquivo SQL lido de forma preguiçosa em tempo de execução |
| `query_params` | `Mapping[str, Any]` | Não | Parâmetros vinculados encaminhados à execução da consulta |
| `location` | `str` | Não | Localização do job no BigQuery (resolução: `location` → `Table.location` de entrada correspondente → `extra.location` da conexão → `'us-central1'`) |
| `maximum_bytes_billed` | `int` | Não | Limite máximo de bytes faturados no BigQuery |
| `lock_timeout` | `int \| str` | Não | `lock_timeout` da sessão no PostgreSQL |
| `statement_timeout` | `int \| str` | Não | `statement_timeout` da sessão no PostgreSQL |
| `timeout_seconds` | `float` | Não | Timeout em segundos (número finito positivo); deriva o menor `statement_timeout` no PostgreSQL e `job_timeout_ms` no BigQuery, roteando checks do PostgreSQL pelo `PostgresBackend` |
| `file_sources` | `Mapping[str, Any]` | Não | Fontes nomeadas locais ou `ObjectStoragePath` para checks de arquivo via DataFusion (*keyword-only*; mutuamente exclusivo com `conn_id`/`source_conn` e `deferrable=True`) |
| `file_check_policy` | `FileCheckPolicy` | Não | Política de execução limitada para checks de arquivo no DataFusion (*keyword-only*; exige `file_sources`) |
| `allowed_directories` | `Sequence[str \| Path]` | Não | Diretórios locais aprovados para checks de arquivos locais (*keyword-only*; exige `file_sources`) |
| `storage_conn_id` | `str` | Não | ID de conexão padrão do Airflow para fontes remotas em object storage (*keyword-only*; exige `file_sources`) |
| `**template_vars` | `Any` | Não | Variáveis passadas para o template Jinja |

## Exemplos

### Verificação de Nulos

```python
@sql.check(conn_id='postgres_conn')
def test_no_null_ids():
    return 'SELECT COUNT(*) = 0 FROM users WHERE id IS NULL'
```

### Verificação de Contagem de Linhas

```python
@sql.check(conn_id='postgres_conn')
def test_has_data():
    return "SELECT COUNT(*) > 0 FROM daily_data WHERE date = '{{ ds }}'"
```

### Verificação de Faixa de Valores

```python
@sql.check(conn_id='bigquery_conn')
def test_value_range():
    return """
    SELECT COUNT(*) = 0 
    FROM metrics 
    WHERE value < 0 OR value > 1000
    """
```

### Verificação de Unicidade

```python
@sql.check(conn_id='postgres_conn')
def test_unique_emails():
    return """
    SELECT COUNT(*) = COUNT(DISTINCT email)
    FROM users
    """
```

### Verificação de Integridade Referencial

```python
@sql.check(conn_id='postgres_conn')
def test_foreign_keys():
    return """
    SELECT COUNT(*) = 0
    FROM orders o
    LEFT JOIN users u ON o.user_id = u.id
    WHERE u.id IS NULL
    """
```

### Múltiplas Verificações

```python
@sql.check(conn_id='postgres_conn')
def test_data_quality():
    return """
    SELECT 
        (SELECT COUNT(*) > 0 FROM users) as has_users,
        (SELECT COUNT(*) = 0 FROM users WHERE email IS NULL) as no_null_emails,
        (SELECT COUNT(*) = COUNT(DISTINCT email) FROM users) as unique_emails
    """
```

### Usando Referências a Tabelas

```python
from airsql import sql, Table


@sql.check(conn_id='postgres_conn')
def test_table_quality(table):
    return f"""
    SELECT COUNT(*) = 0 
    FROM {{ table }} 
    WHERE id IS NULL OR created_at IS NULL
    """


check = test_table_quality(
    table=Table(conn_id='postgres_conn', table_name='public.orders')
)
```

### Usando Arquivos SQL

```python
@sql.check(conn_id='postgres_conn', sql_file='checks/daily_quality_check.sql')
def daily_quality_check(date_param):
    pass
```

### Com Variáveis de Template

```python
@sql.check(conn_id='bigquery_conn', min_rows=1000)
def test_min_rows(date_filter):
    return """
    SELECT COUNT(*) >= {{ min_rows }}
    FROM events
    WHERE DATE(event_time) = '{{ date_filter }}'
    """
```

## Compatibilidade com Testes dbt

As verificações do AirSQL são compatíveis com padrões de teste do dbt:

### Teste Not Null

```python
@sql.check(conn_id='postgres_conn')
def test_id_not_null(table):
    return 'SELECT COUNT(*) = 0 FROM {{ table }} WHERE id IS NULL'
```

### Teste Unique

```python
@sql.check(conn_id='postgres_conn')
def test_id_unique(table):
    return 'SELECT COUNT(*) = COUNT(DISTINCT id) FROM {{ table }}'
```

### Teste Accepted Values

```python
@sql.check(conn_id='postgres_conn')
def test_status_values(table):
    return """
    SELECT COUNT(*) = 0 
    FROM {{ table }} 
    WHERE status NOT IN ('active', 'inactive', 'pending')
    """
```

## Comportamento

A verificação passa quando:
1. A consulta retorna pelo menos uma linha
2. Todos os valores na(s) linha(s) retornada(s) são verdadeiros (*truthy* — avaliam como `True` em Python)

A verificação falha quando:
1. A consulta não retorna nenhuma linha
2. Qualquer valor na(s) linha(s) retornada(s) é falso (`0`, `NULL`, `FALSE`, string vazia)

## Backends Airflow 3 e Campos de Template

- **BigQuery (`google_cloud_platform`)**: `SQLCheckOperator` e `@sql.check` suportam nativamente conexões `google_cloud_platform` do BigQuery no Airflow 3 sem chamar `get_pandas_df`, encaminhando `location`, `query_params` e `maximum_bytes_billed`. A localização do BigQuery é resolvida na ordem: `location` → `hook_params['location']` → `Table.location` de entrada correspondente (de `source_table` ou de argumentos de tabela) → `extra.location` da conexão do Airflow → `'us-central1'`; localizações conflitantes entre tabelas de entrada emitem aviso e caem para a conexão/padrão.
- **PostgreSQL**: Suporta `lock_timeout`, `statement_timeout` e `timeout_seconds` (número finito positivo) por sessão de verificação; quando qualquer um desses timeouts é informado, a execução é roteada pelo `PostgresBackend` usando o menor timeout efetivo entre `timeout_seconds` e `statement_timeout`.
- **`template_fields`**: `sql`, `conn_id`, `database`, `hook_params`, `parameters`, `template_vars`, `query_params`.

## Regras de Qualidade SQL Reutilizáveis (`@sql.check.not_null`, `@sql.check.unique`, `@sql.check.freshness` e `airsql.checks`)

O AirSQL disponibiliza decorators reutilizáveis de qualidade diretamente no namespace `sql.check` (`@sql.check.not_null`, `@sql.check.unique`, `@sql.check.freshness`), além das funções auxiliares em `airsql.checks` (`not_null`, `unique`, `freshness`). Como são métodos de `sql.check`, o inventário de decorators `@sql.*` de nível superior permanece em **17** e você não precisa escrever boilerplate com `SQLCheckOperator`.

### Exemplos Direto com Decorators

```python
from datetime import timedelta

from airsql import Table, sql

orders = Table(conn_id='postgres_conn', table_name='analytics.orders')
customers = Table(conn_id='bigquery_conn', table_name='core.customers')


# 1. Verificações de não nulidade (coluna única e múltiplas colunas)
@sql.check.not_null(table=orders, columns='order_id')
def check_order_id_present() -> None:
    pass


@sql.check.not_null(
    table=orders,
    columns=['order_id', 'customer_id'],
    where="status != 'cancelled'",
)
def check_order_keys_not_null() -> None:
    pass


# 2. Verificações de unicidade (coluna única e chave composta)
@sql.check.unique(table=customers, columns='email')
def check_unique_email() -> None:
    pass


@sql.check.unique(
    table=orders,
    columns=['tenant_id', 'external_order_id'],
    allow_nulls=True,
)
def check_unique_tenant_order() -> None:
    pass


# 3. Verificação de atualidade (freshness) com timedelta e fuso horário IANA
@sql.check.freshness(
    table=orders,
    timestamp_column='updated_at',
    max_age=timedelta(hours=2),
    column_timezone='America/Sao_Paulo',
)
def check_orders_freshness() -> None:
    pass
```

Para asserções personalizadas de domínio, continue usando `@sql.check` com vinculação segura de parâmetros via `query_params`, ou retorne objetos de regra de `airsql.checks` (`not_null`, `unique`, `freshness`) dinamicamente:

```python
from airsql import checks, sql


@sql.check(
    conn_id='postgres_conn',
    query_params={'min_amount': 0},
)
def check_non_negative_totals():
    return """
    SELECT COUNT(*) = 0
    FROM analytics.orders
    WHERE amount < %(min_amount)s
    """


@sql.check(conn_id='postgres_conn')
def check_dynamic_rule(table, column: str):
    return checks.not_null(table, column)
```

### Mapeamento Dinâmico (`.expand(...)`) e Bloqueio Downstream

Tasks decoradas com regras suportam mapeamento dinâmico do Airflow 3 e bloqueiam tasks downstream usando `>>`:

```python
@sql.check.not_null(table=orders)
def check_required_column(columns: str) -> None:
    pass


# Opção 1: mapear diretamente sobre @sql.check.not_null
null_gates = check_required_column.expand(
    columns=['order_id', 'customer_id', 'created_at']
)


# Opção 2: mapear sobre @sql.check retornando airsql.checks.not_null(...)
@sql.check(conn_id='postgres_conn')
def check_col(column: str):
    return checks.not_null(orders, column)


mapped_checks = check_col.expand(column=['order_id', 'customer_id'])

# Tasks downstream permanecem bloqueadas se qualquer verificação falhar
[null_gates, mapped_checks, check_orders_freshness()] >> publish_task
```

### Semântica das Regras de Qualidade

| Regra / Aspecto | Padrão | Comportamento e Opções |
|---|---|---|
| `not_null` (`NotNullRule`) | `allow_empty=False` | Falha se qualquer `NULL` aparecer em qualquer coluna de `columns`. Não expõe `allow_nulls`. |
| `unique` (`UniqueRule`) — nulos | `allow_nulls=False` | Com `allow_nulls=False`, qualquer `NULL` em qualquer coluna da chave falha. Com `allow_nulls=True`, linhas com chaves `NULL` são ignoradas (semântica SQL `UNIQUE`), mas combinações não nulas duplicadas continuam falhando. |
| `freshness` (`FreshnessRule`) — nulos | `allow_nulls=False` | Com `allow_nulls=False`, qualquer timestamp `NULL` falha. Com `allow_nulls=True`, linhas com `NULL` são ignoradas no cálculo de `MAX(timestamp_column)`; uma tabela não vazia com todos os timestamps `NULL` continua falhando. |
| Comportamento em tabela vazia (`allow_empty`) | `allow_empty=False` | Padrão explícito nas três regras: uma tabela vazia ou fatia `where` vazia **falha** por padrão para capturar cargas truncadas ou ausentes. Defina `allow_empty=True` para permitir que tabelas/fatias vazias passem. |
| `max_age` (`FreshnessRule`) | `timedelta` positivo obrigatório | Precisa satisfazer `max_age > timedelta(0)` (lança `ValueError` caso contrário). |
| `reference_time` (`FreshnessRule`) | `None` (UTC do engine) | Rejeita `datetime` ingênuos (*naive*) com `ValueError`, normaliza `datetime` com fuso horário para UTC e usa por padrão o UTC do engine: `CURRENT_TIMESTAMP` (PostgreSQL) / `CURRENT_TIMESTAMP()` (BigQuery). |
| `column_timezone` (`FreshnessRule`) | `None` (coluna com UTC) | Fuso horário IANA validado via `zoneinfo.ZoneInfo`. Converte colunas de timestamp *naive* (`(col AT TIME ZONE '<tz>')` no PostgreSQL, `TIMESTAMP(col, '<tz>')` no BigQuery); `None` compara `TIMESTAMPTZ` / `TIMESTAMP` em UTC diretamente. |

## Reutilizando `@sql.check` em Substituições em Staging

Você pode reutilizar qualquer função decorada com `@sql.check`, `@sql.check.not_null`, `@sql.check.unique` ou `@sql.check.freshness` — **sem invocá-la** (passe a referência `meu_check`, não `meu_check()`) — diretamente em `@sql.replace` ou `SQLReplaceOperator`, mantendo o total de **17** decorators `@sql.*`:

```python
from datetime import timedelta

from airsql import Table, sql
from airsql.staging import post_publish_check

target = Table(conn_id='postgres_conn', table_name='reports.daily_summary')


@sql.check.not_null(table=target, columns=['date', 'total'])
def check_summary_not_null() -> None:
    pass


@sql.check.freshness(
    table=target,
    timestamp_column='date',
    max_age=timedelta(days=2),
)
def check_summary_freshness() -> None:
    pass


@sql.replace(
    output_table=target,
    source_conn='postgres_conn',
    checks=[check_summary_not_null],
    post_publish_checks=[
        check_summary_freshness,
        post_publish_check(
            name='live_check',
            sql='SELECT COUNT(*) > 0 FROM {{ table }}',
        ),
    ],
)
def refresh_daily_summary():
    return 'SELECT DATE(created_at) AS date, COUNT(*) AS total FROM orders GROUP BY 1'
```

### Validação em Staging Pré-Publicação vs. Verificações Pós-Publicação

| Dimensão | Validação em Staging Pré-Publicação (`checks=[...]`, `#88`) | Verificações ao Vivo Pós-Publicação (`post_publish_checks=[...]` ou `@sql.check` downstream) |
|---|---|---|
| Alvo da execução | Tabela candidata isolada por tentativa **antes** da promoção | Tabela viva de destino **após** o commit da escrita |
| Efeito de falha na tabela viva | Aborta a promoção; dados inválidos nunca ficam visíveis aos leitores | **Não** faz rollback da tabela já publicada; bloqueia tasks downstream / dispara alertas |
| Comportamento de auto-outlets na falha | Suprimidos | Suprimidos em falha de `post_publish_checks`; `@sql.check` downstream bloqueia as próximas tasks |
| Caso de uso típico | Invariantes de dados e estrutura (`not_null`, `unique`, contagens, faixas) | Asserções de SLA, freshness e monitoramento após publicação |

- **Helpers `airsql.staging`**: use `pre_publish_check(...)` e `post_publish_check(...)` para fixar fases explicitamente ou sobrescrever opções ao montar um `StagedValidationConfig`. Misturar fases entre `checks` e `post_publish_checks` lança `ValueError`. Veja todos os detalhes em [`replace.md`](replace.md).

## Validando Arquivos em Object Storage (`@sql.check` + `airsql[datafusion]`)

`@sql.check` e `SQLCheckOperator` podem avaliar verificações SQL somente leitura diretamente sobre arquivos locais e URIs `ObjectStoragePath` (`file://`, `gs://`, `s3://`, `abfs://`, etc.) usando Apache DataFusion.

### Instalação e Garantia de Importação Preguiçosa (*Lazy*)

```bash
uv add "airsql[datafusion]"
# ou
pip install "airsql[datafusion]"
```

`datafusion` é estritamente opcional (nunca entra nos perfis `core` ou `default`) e é importado apenas em tempo de execução da task — nunca durante o parsing da DAG. Se `airsql[datafusion]` estiver ausente quando um check de arquivo rodar, o AirSQL levanta `MissingExtraError` com os comandos de instalação.

### Parâmetros e Política de Execução

- **`file_sources`**: `Mapping[str, FileCheckSource | ObjectStoragePath | str | Path]` mapeando aliases SQL para entradas de arquivo (`parquet`, `csv`, `json`, `avro` — inferidos pelo sufixo/diretório ou declarados via `FileCheckSource(..., file_format=...)`).
- **`allowed_directories`**: `Sequence[str | Path]` de diretórios locais aprovados e validados por `validate_approved_path()`.
- **`file_check_policy`**: `FileCheckPolicy` configurando limite de memória (`memory_limit_mb=256`), limite de spill (`max_spill_mb=512`), `threads=2`, `spill_parent_dir`, `spill_poll_interval_seconds=0.025`, `available_os_memory_mb`, `enforce_os_headroom=True`, `allow_remote_object_stores=True`, `parquet_pruning=True` e `strict_single_column=False`.
- **`storage_conn_id`**: ID de conexão padrão do Airflow para fontes remotas em object storage (sobrescrito por fonte com `FileCheckSource(path=..., conn_id=...)`).
- **`last_file_check_stats`**: `FileCheckExecutionStats` preenchido no `SQLCheckOperator` (`.operator.last_file_check_stats`) após a execução.
- **Exclusão mútua**: `file_sources` não pode ser combinado com `conn_id`/`source_conn` de banco (`ValueError`) nem com `deferrable=True` (`ValueError`). Informar `file_check_policy`, `allowed_directories` ou `storage_conn_id` sem `file_sources` também lança `ValueError`.

### Avaliação Completa, Segurança e Guardas de Recursos (ADR `#87`)

- **Avaliação sobre toda a fonte (sem amostragem de 100 linhas):** o DataFusion avalia o check SQL sobre todo o conjunto de dados — violações após a linha 100 são capturadas. A materialização em massa fica explicitamente fora de escopo (`BulkMaterializationError`); as linhas retornadas são limitadas a `.limit(2)` apenas para detectar ambiguidade.
- **`SQLOptions` somente leitura:** o DataFusion executa com `with_allow_ddl(False)`, `with_allow_dml(False)` e `with_allow_statements(False)`, rejeitando DDL, DML e múltiplas instruções SQL.
- **Confinamento de caminhos (`validate_approved_path`):** rejeita bytes nulos, metacaracteres glob (`*`, `?`, `[`, `]`), travessia / raízes não aprovadas fora de `allowed_directories` e hosts não vazios em URIs `file://`.
- **Memória limitada e limpeza determinística de spill:** configura `fair_spill_pool` com `memory_limit_mb`, isola arquivos temporários em um `SpillDirectoryGuard` por tentativa com limpeza determinística em `finally` e executa um monitor externo de diretório de spill que lança `SpillCapExceededError` ao ultrapassar `max_spill_mb`.
- **Headroom de memória do SO (ADR `#87`):** `validate_datafusion_os_headroom()` valida `+160–270 MiB` de folga de memória do SO acima de `memory_limit_mb` (lançando `ValueError` abaixo de `+160 MiB` com `enforce_os_headroom=True`, ou emitindo `ResourceWarning` com `enforce_os_headroom=False` ou abaixo de `+270 MiB`).
- **Integração com object stores remotos:** em `apache-airflow-providers-common-sql >= 3.2.0`, stores remotos (`gs://`, `s3://`, `abfs://`) são registrados nativamente via integração DataFusion `ObjectStore` do Common SQL; na `1.31.0`, o AirSQL usa fallback com staging em blocos limitados dentro do diretório de spill protegido.

### Semântica de Resultados de Verificação

Os checks em arquivos seguem as mesmas regras de verdade (*truthiness*) do `@sql.check` em banco, acrescidas de guardas estritos de ambiguidade:

| Resultado da Consulta | Desfecho |
|---|---|
| Valor único verdadeiro ou linha única com todas as colunas verdadeiras | **Passa** |
| Valor falso (`False`, `0`, `0.0`, `Decimal('0')`, `''`) | **Falha** (`AirflowException`) |
| `NULL` (`None`) ou `NaN` (`float('nan')`, `Decimal('NaN')`) | **Falha** (`AirflowException`) |
| Conjunto vazio (`0` linhas) | **Falha** (`AirflowException`: `... returned zero rows`) |
| Resultado ambíguo com múltiplas linhas (`> 1` linhas) | **Falha** (`AirflowException`: `Ambiguous check result...`) em checks de arquivo; nunca materializa em massa |
| Linha única com múltiplas colunas e `FileCheckPolicy(strict_single_column=True)` | **Falha** (`AirflowException`: `Ambiguous check result...`) |

### Exemplo Completo: DAG de Validação de Arquivo Pré-Carga

Veja [`examples/file_check_preload_dag.py`](https://github.com/1cadumagalhaes/airsql/blob/main/examples/file_check_preload_dag.py) para um portão pré-carga em Parquet seguido por `@sql.load` e regras de qualidade pós-carga:

```python
from datetime import UTC, datetime, timedelta

from airflow.sdk import DAG, ObjectStoragePath

from airsql import Table, sql

STAGING_DIR = '/opt/airflow/data/staging'
STAGED_ORDERS_PATH = ObjectStoragePath(
    'file:///opt/airflow/data/staging/orders_{{ ds }}.parquet'
)
STAGED_ORDERS_TABLE = Table(
    conn_id='analytics_pg',
    table_name='analytics.orders',
    db_type='postgres',
)

with DAG(
    dag_id='file_check_preload_example',
    schedule='@daily',
    start_date=datetime(2026, 1, 1, tzinfo=UTC),
    catchup=False,
    tags=['airsql', 'file-check', 'datafusion', 'quality-rules'],
) as dag:

    @sql.check(
        file_sources={'staged_orders': STAGED_ORDERS_PATH},
        allowed_directories=[STAGING_DIR],
    )
    def validate_staged_orders() -> str:
        """Bloqueia a carga caso asserções sobre o Parquet completo falhem."""
        return """
        WITH summary AS (
            SELECT
                COUNT(*) AS row_count,
                COALESCE(SUM(CASE WHEN amount < 0 THEN 1 ELSE 0 END), 0) AS neg_amounts,
                COALESCE(
                    SUM(CASE WHEN order_id IS NULL OR customer_id IS NULL THEN 1 ELSE 0 END),
                    0
                ) AS null_keys
            FROM staged_orders
        ),
        dups AS (
            SELECT COUNT(*) AS dup_keys
            FROM (
                SELECT order_id
                FROM staged_orders
                WHERE order_id IS NOT NULL
                GROUP BY order_id
                HAVING COUNT(*) > 1
            ) t
        )
        SELECT
            summary.row_count > 0
            AND summary.neg_amounts = 0
            AND summary.null_keys = 0
            AND dups.dup_keys = 0 AS passed
        FROM summary
        CROSS JOIN dups
        """

    @sql.load(
        output_table=STAGED_ORDERS_TABLE,
        path=STAGED_ORDERS_PATH,
    )
    def load_orders() -> None:
        """Carrega os pedidos validados do Parquet para o PostgreSQL."""

    @sql.check.not_null(
        table=STAGED_ORDERS_TABLE,
        columns=['order_id', 'customer_id'],
        allow_empty=False,
    )
    def check_orders_not_null() -> None:
        """Verifica se colunas-chave não contêm NULL após a carga."""

    @sql.check.freshness(
        table=STAGED_ORDERS_TABLE,
        timestamp_column='updated_at',
        max_age=timedelta(hours=2),
    )
    def check_orders_freshness() -> None:
        """Verifica se os timestamps carregados atendem ao SLA de freshness."""

    (
        validate_staged_orders()
        >> load_orders()
        >> [check_orders_not_null(), check_orders_freshness()]
    )
```

## Retries

Adicione lógica de retry para falhas transitórias passando kwargs do Airflow para `@sql.check(...)`:

```python
from datetime import timedelta


@sql.check(
    conn_id='postgres_conn',
    retries=3,
    retry_delay=timedelta(minutes=5),
)
def check_with_retry():
    return 'SELECT COUNT(*) > 0 FROM late_arriving_data'


check_task = check_with_retry()
```

Você também pode sobrescrever kwargs da task por chamada com `.override(...)`, por exemplo `check_with_retry.override(retries=3, retry_delay=timedelta(minutes=5))()`. Como a função decorada retorna um `XComArg`, use `check_task.operator` (em vez de mutar atributos) quando precisar inspecionar ou ajustar o operador encapsulado.

## Operações Relacionadas

- Sensors para monitorar disponibilidade de dados: [Guia de Sensors](../sensors/index.md)
