---
description: "@sql.replace troca o conteúdo da tabela de destino em uma única etapa, mantendo o schema que você já tem."
---

# Substituir Tabela

O decorator `@sql.replace` e o `SQLReplaceOperator` executam SQL e substituem completamente o conteúdo da tabela de destino.

## Uso com Operador

```python
from airsql.operators import SQLReplaceOperator
from airsql import Table

replace_task = SQLReplaceOperator(
    task_id='refresh_daily_report',
    sql='SELECT DATE(created_at) as date, COUNT(*) as total FROM orders GROUP BY 1',
    output_table=Table(conn_id='postgres_conn', table_name='reports.daily_summary'),
    source_conn='postgres_conn',
)

replace_task.execute(context)
```

### Parâmetros

| Parâmetro | Tipo | Obrigatório | Descrição |
|-----------|------|-------------|-----------|
| `task_id` | `str` | Sim | Identificador único da task |
| `sql` | `str` | Sim | Consulta SQL a ser executada |
| `output_table` | `Table` | Sim | Referência da tabela de destino |
| `source_conn` | `str` | Sim | ID de conexão do banco de dados de origem |
| `dry_run` | `bool` | Não | Se True, simula sem gravar |
| `replace_mode` | `'truncate' \| 'reader_safe' \| None` | Não | Estratégia de substituição (*keyword-only*): `None` (`drop` + `recreate`), `'truncate'` ou `'reader_safe'` |
| `replace_writer_lock` | `'serialize' \| 'fail_fast'` | Não | Lock de escrita concorrente quando `replace_mode='reader_safe'` (*keyword-only*, padrão: `'serialize'`; `'fail_fast'` lança `ConcurrentSnapshotReplaceError`) |
| `allow_empty_snapshot` | `bool` | Não | Permite publicar snapshot com 0 linhas quando `replace_mode='reader_safe'` (*keyword-only*, padrão: `True`; `False` rejeita com `ValueError`) |
| `checks` | `CheckInput \| Sequence[CheckInput] \| None` | Não | Checks pré-publicação executados contra o candidato isolado antes da promoção (*keyword-only*) |
| `post_publish_checks` | `CheckInput \| Sequence[CheckInput] \| None` | Não | Checks *opt-in* executados estritamente após a promoção contra a tabela viva de destino (*keyword-only*) |
| `publication_strategy` | `'auto' \| 'in_place' \| 'swap'` | Não | Estratégia de publicação após validação (*keyword-only*, padrão: `'auto'`) |
| `staging_schema` | `str \| None` | Não | Schema alternativo no PostgreSQL para tabelas candidatas de staging (*keyword-only*, sem pontos) |
| `staging_dataset` | `str \| None` | Não | Dataset alternativo no BigQuery para tabelas candidatas de staging (*keyword-only*) |
| `validation_timeout` | `float \| None` | Não | Timeout total em segundos (número finito positivo) para a validação em staging (*keyword-only*) |
| `approval_token` | `ApprovalToken \| Mapping[str, Any] \| Callable \| None` | Não | Token de aprovação (ou callable de 1 ou 2 argumentos) validado contra o `ExecutionPlanFingerprint` antes da promoção (*keyword-only*) |
| `approval_secret_key` | `bytes \| None` | Não | Chave HMAC em bytes não vazia usada para verificar `approval_token` (*keyword-only*) |
| `staged_validation` | `StagedValidationConfig \| None` | Não | Configuração consolidada de validação em staging (*keyword-only*; incompatível com os parâmetros individuais acima) |
| `dynamic_params` | `dict` | Não | Parâmetros para mapeamento dinâmico de tasks |

## Uso com Decorator

```python
from airsql import sql, Table


@sql.replace(
    output_table=Table(conn_id='postgres_conn', table_name='reports.daily_summary'),
    source_conn='postgres_conn',
)
def refresh_daily_report():
    return """
    SELECT DATE(created_at) as date, COUNT(*) as total
    FROM orders
    GROUP BY DATE(created_at)
    """


report_task = refresh_daily_report()
```

No decorator `@sql.replace`, use os argumentos equivalentes `method='replace' | 'truncate' | 'reader_safe'`, `writer_lock='serialize' | 'fail_fast'` (*keyword-only*, padrão `'serialize'`) e `allow_empty_snapshot=True | False` (*keyword-only*, padrão `True`):

```python
@sql.replace(
    output_table=Table(conn_id='postgres_conn', table_name='reports.daily_summary'),
    source_conn='postgres_conn',
    method='reader_safe',
    writer_lock='fail_fast',
    allow_empty_snapshot=False,
)
def refresh_daily_summary_safe():
    return """
    SELECT DATE(created_at) as date, COUNT(*) as total
    FROM orders
    GROUP BY DATE(created_at)
    """
```

Passar `writer_lock` diferente de `'serialize'` ou `allow_empty_snapshot` diferente de `True` quando `method != 'reader_safe'` lança `ValueError`.

O decorator `@sql.replace` também aceita os mesmos parâmetros *keyword-only* de validação em staging de `SQLReplaceOperator`: `checks`, `post_publish_checks`, `publication_strategy` (`'auto' | 'in_place' | 'swap'`, padrão `'auto'`), `staging_schema`, `staging_dataset`, `validation_timeout`, `approval_token`, `approval_secret_key` e `staged_validation` (`StagedValidationConfig`). Nenhum novo decorator `@sql.*` é adicionado.

## Exemplos

### Atualização de Cache

```python
@sql.replace(
    output_table=Table(conn_id='postgres_conn', table_name='cache.active_users_cache'),
    source_conn='postgres_conn',
)
def refresh_user_cache():
    return """
    SELECT id, name, email, last_login
    FROM users 
    WHERE last_login > CURRENT_DATE - INTERVAL '30 days'
    """
```

### Substituição de View Materializada

```python
@sql.replace(
    output_table=Table(
        conn_id='bigquery_conn', table_name='reporting.mart_user_metrics'
    )
)
def rebuild_user_metrics():
    return """
    SELECT 
        user_id,
        COUNT(*) as total_orders,
        SUM(amount) as total_spent,
        MAX(order_date) as last_order_date
    FROM orders
    GROUP BY user_id
    """
```

### Substituição Entre Bancos de Dados

```python
@sql.replace(
    output_table=Table(conn_id='postgres_conn', table_name='warehouse.external_data')
)
def sync_from_bigquery(source_table):
    return 'SELECT * FROM {{ source_table }}'


task = sync_from_bigquery(
    source_table=Table(conn_id='bigquery_conn', table_name='analytics.user_scores')
)
```

### Atualização Particionada por Data

```python
@sql.replace(
    output_table=Table(
        conn_id='postgres_conn', table_name='reports.current_month_summary'
    )
)
def monthly_summary():
    return """
    SELECT 
        DATE_TRUNC('month', created_at) as month,
        COUNT(*) as total_orders,
        SUM(amount) as revenue
    FROM orders
    WHERE created_at >= DATE_TRUNC('month', CURRENT_DATE)
    GROUP BY 1
    """
```

### Usando Arquivos SQL

```python
@sql.replace(
    output_table=Table(conn_id='postgres_conn', table_name='analytics.kpi_dashboard'),
    sql_file='sql/kpi_dashboard.sql',
)
def refresh_kpis(report_date):
    pass
```

## Replace vs Truncate vs Reader-Safe

| Operação | Comportamento | Caso de Uso |
|----------|---------------|-------------|
| `replace` | Remove a tabela e a recria com os novos dados (`method='replace'` / `replace_mode=None`, padrão) | O schema pode mudar; atualização completa |
| `truncate` | Trunca a tabela, preserva a estrutura (`method='truncate'` / `replace_mode='truncate'`) | Mesmo schema; apenas dados novos |
| `reader_safe` | Constrói um snapshot temporário e troca o conteúdo sob lock advisory em uma única transação (`method='reader_safe'` / `replace_mode='reader_safe'`); **apenas PostgreSQL** | Leitores concorrentes não podem observar 0 linhas nem perda de OID/índices |

A operação `replace` padrão:

1. Remove completamente a tabela existente
2. Cria uma nova tabela com os resultados da consulta
3. NÃO preserva índices, constraints ou valores padrão (*defaults*)

### Semântica de `reader_safe`

- **PostgreSQL**:
  - Exige que a tabela de destino já exista e seja regular ou particionada (`relkind` `'r'` ou `'p'`).
  - Adquire um lock advisory transacional (`pg_advisory_xact_lock` com `'serialize'`, ou `pg_try_advisory_xact_lock` com `'fail_fast'`, que lança `ConcurrentSnapshotReplaceError` se houver outro replace ativo) indexado pelo OID da tabela.
  - Materializa o novo resultado em uma tabela temporária `ON COMMIT DROP` antes de tocar na tabela viva.
  - Executa `DELETE FROM <tabela>` e `INSERT INTO <tabela> SELECT ... FROM <snapshot>` na mesma transação, preservando o OID, índices, constraints e permissões para que leitores concorrentes nunca vejam 0 linhas.
  - Rejeita snapshot vazio com `ValueError` quando `allow_empty_snapshot=False` e aborta se uma origem não vazia inserir 0 linhas no destino.
- **BigQuery (*fail-closed*)**: `reader_safe` não é suportado em destinos BigQuery e lança `ValueError('reader_safe replace is not supported for BigQuery targets')` — nunca é rebaixado silenciosamente para um `replace` destrutivo.

## Validação em Staging Antes da Publicação

Quando você configura `checks`, `post_publish_checks`, `staged_validation` ou qualquer opção de staging em `@sql.replace` ou `SQLReplaceOperator`, o AirSQL materializa os resultados da consulta em uma tabela candidata isolada por tentativa, executa os checks pré-publicação sobre essa candidata e só então promove os dados para a tabela viva de destino.

### Exemplo Básico com `@sql.check` e `airsql.staging`

Passe funções decoradas com `@sql.check` **sem invocá-las** (sem `()`), ou envolva checks com `pre_publish_check` / `post_publish_check` / `StagedValidationConfig` de `airsql.staging`:

```python
from airsql import Table, sql
from airsql.staging import (
    StagedValidationConfig,
    post_publish_check,
    pre_publish_check,
)

target_table = Table(conn_id='postgres_conn', table_name='reports.daily_summary')


@sql.check(conn_id='postgres_conn', timeout_seconds=10.0)
def check_non_empty(table):
    return 'SELECT COUNT(*) > 0 FROM {{ table }}'


@sql.check(conn_id='postgres_conn')
def check_live_freshness():
    return 'SELECT MAX(date) >= CURRENT_DATE - 1 FROM reports.daily_summary'


@sql.replace(
    output_table=target_table,
    source_conn='postgres_conn',
    method='reader_safe',
    checks=[check_non_empty],
    post_publish_checks=[check_live_freshness],
    validation_timeout=30.0,
)
def refresh_daily_summary():
    return """
    SELECT DATE(created_at) AS date, COUNT(*) AS total
    FROM orders
    GROUP BY 1
    """
```

Com `StagedValidationConfig`, você pode declarar explicitamente as fases e políticas sem misturar argumentos individuais:

```python
config = StagedValidationConfig(
    pre_publish_checks=(pre_publish_check(check_non_empty),),
    post_publish_checks=(post_publish_check(check_live_freshness),),
    publication_strategy='auto',
    staging_schema='staging_tmp',
    validation_timeout=60.0,
)


@sql.replace(
    output_table=target_table,
    source_conn='postgres_conn',
    staged_validation=config,
)
def refresh_with_config():
    return 'SELECT DATE(created_at) AS date, COUNT(*) AS total FROM orders GROUP BY 1'
```

### Mapeamento Virtual-para-Físico e Reescrita de SQL

Checks pré-publicação que referenciam a tabela de destino são redirecionados automaticamente para a tabela candidata isolada antes da execução:

- **Reescrita AST com `sqlglot` (principal)**: quando `sqlglot` está instalado, o AirSQL reescreve as referências de tabela via AST (`rewrite_sql_tables`), usando `pg_temp` explícito para tabelas temporárias de sessão no PostgreSQL e sem forçar `'public'` para alvos não qualificados ou em outros schemas.
- **Fallback lexer *core-safe***: sem `sqlglot`, um tokenizador consciente da sintaxe SQL reescreve referências em `FROM`/`JOIN` preservando CTEs (`WITH`), literais de string, *dollar-quoting* (`$$...$$` / `$tag$...$tag$`), comentários (`--`, `/* ... */`, `#` no BigQuery) e aliases implícitos.
- **Variáveis de template e arquivos SQL**: `{{ table }}`, `{{ source_table }}`, `{{ candidate }}` (além de `{{ target }}`, `{{ target_table }}` e `{{ candidate_table }}` na fase pré-publicação) são vinculados à candidata na fase `pre_publish` e ao destino vivo na fase `post_publish`. Checks que usam `airsql.File` ou `sql_file` também são suportados e têm suas variáveis `Table` correspondentes rebindadas.

### Separação Explícita de `post_publish_checks`

- `post_publish_checks` é uma fase *opt-in* executada **estritamente após** a promoção, diretamente contra a tabela viva `target`.
- Misturar fases — por exemplo, passar `post_publish_check(...)` em `checks` ou `pre_publish_check(...)` em `post_publish_checks` — lança `ValueError` imediatamente na configuração.
- Se um check pós-publicação falhar (`StagedCheckFailedError`), estourar o prazo (`StagedCheckTimeoutError`) ou levantar uma exceção inesperada (`StagedValidationError`), a exceção mantém `promoted=True`, anexa o `publish_result` completo (também salvo em `op.last_staged_result`) e **suprime auto-outlets** para evitar sinalização de sucesso parcial.

### Isolamento por Tentativa e Limpeza Garantida

- Cada execução gera um `AttemptStagingIdentity` derivado de `(dag_id, run_id, task_id, map_index, try_number)` + nonce aleatório, condensado em um token SHA-256 de 16 caracteres.
- Os nomes de candidatos seguem `_airsql_stg_<slug>_<token>`, respeitando o limite de `<= 63` bytes para identificadores no PostgreSQL (`_PG_SLUG_MAX = 28`) e até 48 caracteres no slug para BigQuery.
- A limpeza da tabela candidata ocorre em bloco `finally` tanto no sucesso quanto em `StagedCheckFailedError`, `StagedCheckTimeoutError`, aprovação obsoleta (`StaleApprovalError`) ou conflito concorrente (`ConcurrentSnapshotReplaceError`). Mensagens de erro e logs redatam segredos automaticamente.

### Identidade Estável de Relação no PostgreSQL

- Com `publication_strategy='auto'` (quando a tabela já existe), `publication_strategy='in_place'` ou `method='reader_safe'`, a promoção preserva o **OID**, views dependentes, *foreign keys*, grants (permissões) e índices por meio de `DELETE`/`TRUNCATE` + `INSERT` transacional sob advisory lock, sem impor swaps via `ALTER TABLE RENAME`.
- Se `writer_lock='fail_fast'` detectar outro escritor ativo ou se o OID da tabela de destino mudar entre a captura do snapshot e a promoção, é lançada `ConcurrentSnapshotReplaceError`.
- `publication_strategy='swap'` é *opt-in* e permitido apenas para `Replace(truncate=False, reader_safe=False)` (lança `ValueError` com `reader_safe=True` ou `truncate=True`). Nessa estratégia, o novo schema completo é materializado (`project_to_target=False`) e o backup temporário é removido com `DROP TABLE` sem `CASCADE`.

### Substituição em Staging no BigQuery

- Materializa a consulta em uma tabela candidata isolada por tentativa (`_airsql_stg_<slug>_<token>` em `staging_dataset` ou no dataset de destino), preservando `partition_by`, `partition_type`, `cluster_by`, `location` e `schema_fields`.
- Avalia `SchemaContract` com `allow_target_ddl=False`, rejeitando colunas aditivas (`SchemaContractError`) e diffs incompatíveis antes de tocar na tabela ativa.
- Captura `exists`, `etag`, `modified` e `created` antes da validação e valida o estado na promoção, lançando `ConcurrentSnapshotReplaceError` em caso de alteração concorrente.
- Promove atomicamente por cópia com `WRITE_TRUNCATE`.
- Em timeout durante `run_staged_check`, tenta cancelar o job no BigQuery (*best-effort*) e lança `StagedCheckTimeoutError`.

### Gate Opcional de Aprovação (`ApprovalToken`)

Você pode acoplar a promoção ao gate `#86` de `ApprovalToken` / `ExecutionPlanFingerprint` usando `approval_token` e `approval_secret_key`:

- `approval_token` aceita um `ApprovalToken`, um `Mapping` ou um callable de 1 argumento `(plan)` ou 2 argumentos `(plan, context)`.
- A assinatura e a atualidade contra o `ExecutionPlanFingerprint` são verificadas **depois** da validação em staging e **antes** de modificar o alvo vivo; qualquer divergência ou expiração lança `StaleApprovalError` sem tocar a tabela de destino.

### Preservação do `Asset` Lógico e Garantia de Zero Falso Update

- O `Asset` lógico canônico (`airsql://database/<conn_id>/<fq_table>`) e as métricas de escrita só são emitidos **após** a validação e promoção (incluindo eventuais `post_publish_checks`) serem concluídas com sucesso.
- Tabelas candidatas de staging nunca são emitidas como `Asset`s.
- Auto-outlets permanecem suprimidos em falhas de check, timeout, rejeição de contrato ou snapshot vazio, aprovação obsoleta, conflito concorrente ou falha pós-publicação.

### Guardas *Fail-Closed*

As seguintes combinações são rejeitadas explicitamente (sem fallback silencioso):

- `deferrable=True` com validação em staging (`ValueError`).
- Execução cross-engine com `sources=...` e validação em staging (`ValueError`).
- Modos de escrita diferentes de `Replace` (`Append`, `Merge`, `DeleteInsert`, `ExecuteDDL`, `FailIfExists`) com validação em staging (`ValueError`).
- Dialetos não suportados além de `postgres` e `bigquery`, como Trino ou DuckDB (`ValueError`).
- Combinação de `staged_validation=StagedValidationConfig(...)` com opções individuais como `checks`, `post_publish_checks`, `publication_strategy != 'auto'`, `staging_schema`, `staging_dataset`, `validation_timeout`, `approval_token` ou `approval_secret_key` (`ValueError`).
- `dry_run=True` segue o fluxo padrão de dry-run sem criar nem promover tabelas candidatas.

## Comportamento

1. Na mesma conexão, executa a consulta server-side no destino; entre conexões, planeja a rota de transferência e faz streaming em lotes limitados (ou via snapshot no `reader_safe`)
2. Aplica a estratégia selecionada (`replace`, `truncate` ou `reader_safe`)
3. Retorna a referência da tabela como string

## Notas Importantes

- No modo `replace` padrão, a tabela é **removida e recriada** — todos os índices, constraints e defaults são perdidos
- Use `@sql.truncate` (ou `method='truncate'`) para preservar a estrutura da tabela
- Use `method='reader_safe'` no PostgreSQL quando leitores concorrentes não puderem observar uma tabela vazia durante a atualização
- A operação é atômica — ou sucesso completo ou nenhuma alteração

## Operações Relacionadas

- [`@sql.check`](check.md) - Portões de qualidade de dados reutilizáveis em validação em staging
- [`@sql.truncate`](truncate.md) - Truncar preservando a estrutura
- [`@sql.query`](query.md) - Modo append com pré-truncate opcional
- [`@sql.append`](append.md) - Adicionar aos dados existentes
