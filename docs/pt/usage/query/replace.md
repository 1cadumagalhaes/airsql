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

- [`@sql.truncate`](truncate.md) - Truncar preservando a estrutura
- [`@sql.query`](query.md) - Modo append com pré-truncate opcional
- [`@sql.append`](append.md) - Adicionar aos dados existentes
