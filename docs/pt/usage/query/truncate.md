---
description: "@sql.truncate esvazia uma tabela e a recarrega, mantendo a estrutura — a atualização completa mais barata."
---

# Truncar e Recarregar

O decorator `@sql.truncate` e o `SQLTruncateOperator` truncam os dados de uma tabela preservando sua estrutura e, em seguida, inserem novos dados.

## Uso com Operador

```python
from airsql.operators import SQLTruncateOperator
from airsql import Table

truncate_task = SQLTruncateOperator(
    task_id='reload_daily_data',
    sql="SELECT * FROM source WHERE date = '{{ ds }}'",
    output_table=Table(conn_id='postgres_conn', table_name='warehouse.daily_events'),
    source_conn='postgres_conn',
)

truncate_task.execute(context)
```

### Parâmetros

| Parâmetro | Tipo | Obrigatório | Descrição |
|-----------|------|-------------|-----------|
| `task_id` | `str` | Sim | Identificador único da task |
| `sql` | `str` | Sim | Consulta SQL a ser executada |
| `output_table` | `Table` | Sim | Referência da tabela de destino |
| `source_conn` | `str` | Sim | ID de conexão do banco de dados de origem |
| `dry_run` | `bool` | Não | Se True, simula sem gravar |
| `dynamic_params` | `dict` | Não | Parâmetros para mapeamento dinâmico de tasks |

## Uso com Decorator

```python
from airsql import sql, Table


@sql.truncate(
    output_table=Table(conn_id='postgres_conn', table_name='warehouse.daily_events'),
    source_conn='postgres_conn',
)
def reload_daily_data():
    return "SELECT * FROM source WHERE date = '{{ ds }}'"


reload_task = reload_daily_data()
```

## Exemplos

### Recarga Diária de Partição

```python
@sql.truncate(
    output_table=Table(conn_id='postgres_conn', table_name='analytics.today_events')
)
def reload_todays_events():
    return """
    SELECT * FROM raw_events 
    WHERE DATE(event_time) = CURRENT_DATE
    """
```

### Atualização de Tabela de Staging

```python
@sql.truncate(
    output_table=Table(conn_id='postgres_conn', table_name='staging.import_data'),
    source_conn='postgres_conn',
)
def refresh_staging():
    return """
    SELECT * FROM external_source
    WHERE processed = false
    """
```

### Recarga de Tabela de Cache

```python
@sql.truncate(
    output_table=Table(conn_id='postgres_conn', table_name='cache.user_summary'),
    source_conn='postgres_conn',
)
def rebuild_cache():
    return """
    SELECT 
        user_id,
        COUNT(*) as event_count,
        MAX(event_time) as last_event
    FROM events
    WHERE event_time > CURRENT_DATE - INTERVAL '7 days'
    GROUP BY user_id
    """
```

### Recarga Entre Bancos de Dados

```python
@sql.truncate(
    output_table=Table(conn_id='postgres_conn', table_name='reporting.bq_sync')
)
def sync_from_bigquery(source):
    return 'SELECT * FROM {{ source }}'


task = sync_from_bigquery(
    source=Table(conn_id='bigquery_conn', table_name='analytics.user_metrics')
)
```

## Truncate vs Replace

| Operação | Estrutura | Índices | Constraints | Sequences |
|----------|-----------|---------|-------------|-----------|
| `truncate` | Preservada | Preservados | Preservadas | Reiniciadas |
| `replace` | Recriada | Perdidos | Perdidas | Perdidas |

Use `truncate` quando:
- Você quiser preservar a estrutura da tabela (índices, constraints)
- O schema for estável e você só precisar de dados novos
- Você quiser manter os grants e permissões existentes

## Comportamento

1. Trunca a tabela de destino (mais rápido que DELETE)
2. Reinicia as sequences (contadores de auto-incremento)
3. Preserva a estrutura da tabela, índices e constraints
4. Insere os novos dados
5. Retorna a referência da tabela como string

## Tabelas Temporárias

Ao usar tabelas marcadas com `temporary=True`, elas são descartadas automaticamente após a operação:

```python
temp_table = Table(conn_id='postgres_conn', table_name='temp.staging', temporary=True)


@sql.truncate(output_table=temp_table)
def stage_data():
    return 'SELECT * FROM raw_data'
```

## Operações Relacionadas

- [`@sql.replace`](replace.md) - Remover e recriar a tabela
- [`@sql.query`](query.md) - Consulta com pré-truncate opcional
- [`@sql.append`](append.md) - Adicionar aos dados existentes
