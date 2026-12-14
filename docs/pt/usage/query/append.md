---
description: "@sql.append grava as linhas de uma consulta em uma tabela existente sem recriá-la."
---

# Adicionar à Tabela

O decorator `@sql.append` e o `SQLAppendOperator` executam SQL e adicionam os resultados a uma tabela existente.

## Uso com Operador

```python
from airsql.operators import SQLAppendOperator
from airsql import Table

append_task = SQLAppendOperator(
    task_id='append_daily_data',
    sql="SELECT * FROM source WHERE date = '{{ ds }}'",
    output_table=Table(conn_id='postgres_conn', table_name='warehouse.daily_events'),
    source_conn='postgres_conn',
)

append_task.execute(context)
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


@sql.append(
    output_table=Table(conn_id='postgres_conn', table_name='warehouse.daily_events'),
    source_conn='postgres_conn',
)
def append_daily_data():
    return "SELECT * FROM source_table WHERE date = '{{ ds }}'"


append_task = append_daily_data()
```

## Exemplos

### Carregamento Incremental de Dados

```python
@sql.append(
    output_table=Table(conn_id='postgres_conn', table_name='analytics.events_archive'),
    source_conn='postgres_conn',
)
def archive_events():
    return """
    SELECT * FROM events 
    WHERE created_at >= '{{ ds }}' 
      AND created_at < '{{ tomorrow_ds }}'
    """
```

### Append de Múltiplas Fontes

```python
@sql.append(
    output_table=Table(conn_id='bigquery_conn', table_name='warehouse.combined_data')
)
def combine_sources(source_a, source_b):
    return """
    SELECT * FROM {{ source_a }}
    UNION ALL
    SELECT * FROM {{ source_b }}
    """


task = combine_sources(
    source_a=Table(conn_id='postgres_conn', table_name='public.data_v1'),
    source_b=Table(conn_id='postgres_conn', table_name='public.data_v2'),
)
```

### Usando Arquivos SQL

```python
@sql.append(
    output_table=Table(conn_id='postgres_conn', table_name='staging.incoming'),
    sql_file='sql/incremental_load.sql',
)
def incremental_load(batch_id):
    pass
```

### Modo Dry Run

```python
@sql.append(
    output_table=Table(conn_id='postgres_conn', table_name='archive.data'),
    source_conn='postgres_conn',
    dry_run=True,
)
def test_append():
    return 'SELECT * FROM source LIMIT 1000'
```

## Comportamento

1. Executa a consulta SQL contra o banco de dados de origem
2. Carrega os resultados em um DataFrame pandas
3. Adiciona o DataFrame à tabela existente
4. NÃO trunca nem modifica os dados existentes
5. Retorna a referência da tabela como string

## Tabelas Temporárias

Ao usar tabelas marcadas com `temporary=True`, elas são descartadas automaticamente após a operação de append:

```python
temp_table = Table(conn_id='postgres_conn', table_name='temp.staging', temporary=True)


@sql.append(output_table=temp_table)
def stage_data():
    return 'SELECT * FROM raw_data WHERE processed = false'
```

## Casos de Uso

| Cenário | Descrição |
|---------|-----------|
| **Carregamento Incremental** | Adicionar novos dados a tabelas históricas existentes |
| **Arquivamento de Eventos** | Adicionar eventos diários/horários a tabelas de arquivo |
| **Consolidação de Dados** | Combinar dados de múltiplas fontes em uma única tabela |
| **Staging** | Adicionar a tabelas de staging antes do processamento posterior |

## Operações Relacionadas

- [`@sql.query`](query.md) - Gravar com pré-truncate opcional
- [`@sql.replace`](replace.md) - Substituir todo o conteúdo da tabela
- [`@sql.merge`](merge.md) - Upsert com resolução de conflitos
