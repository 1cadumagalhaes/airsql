---
description: "@sql.load_dataframe grava um DataFrame pandas em uma tabela de banco de dados sem inserts manuais."
---

# Carregar DataFrame

O decorator `@sql.load_dataframe` e o `DataFrameLoadOperator` carregam um DataFrame pandas diretamente em uma tabela de banco de dados.

## Uso com Operador

```python
import pandas as pd
from airsql.operators import DataFrameLoadOperator
from airsql import Table

df = pd.DataFrame({
    'id': [1, 2, 3],
    'name': ['Alice', 'Bob', 'Charlie'],
    'value': [100, 200, 300],
})

load_task = DataFrameLoadOperator(
    task_id='load_dataframe',
    dataframe=df,
    output_table=Table(conn_id='postgres_conn', table_name='staging.loaded_data'),
    if_exists='replace',
)

load_task.execute(context)
```

### Parâmetros

| Parâmetro | Tipo | Obrigatório | Descrição |
|-----------|------|-------------|-----------|
| `task_id` | `str` | Sim | Identificador único da task |
| `dataframe` | `pd.DataFrame` | Sim | DataFrame pandas a ser carregado |
| `output_table` | `Table` | Sim | Referência da tabela de destino |
| `if_exists` | `str` | Não | Comportamento: `'append'`, `'replace'`, `'fail'`, `'truncate'` |
| `timestamp_column` | `str` | Não | Coluna a preencher com o timestamp atual |
| `dry_run` | `bool` | Não | Se True, simula sem gravar |
| `**kwargs` | `Any` | Não | Argumentos adicionais do operador |

## Uso com Decorator

### Função Retorna DataFrame

```python
from airsql import sql, Table
import pandas as pd


@sql.load_dataframe(
    output_table=Table(conn_id='postgres_conn', table_name='analytics.user_summary'),
    if_exists='replace',
)
def create_user_summary():
    return pd.DataFrame({
        'user_id': [1, 2, 3],
        'name': ['Alice', 'Bob', 'Charlie'],
        'total_orders': [10, 5, 8],
    })


load_task = create_user_summary()
```

### Carregamento Direto de DataFrame

```python
import pandas as pd

df = pd.DataFrame({'id': [1, 2], 'value': [10, 20]})


@sql.load_dataframe(
    output_table=Table(conn_id='postgres_conn', table_name='staging.data'), dataframe=df
)
def load_existing_data():
    pass
```

## Exemplos

### Substituir Conteúdo da Tabela

```python
@sql.load_dataframe(
    output_table=Table(conn_id='postgres_conn', table_name='reports.summary'),
    if_exists='replace',
)
def generate_summary():
    return pd.DataFrame({
        'metric': ['users', 'orders', 'revenue'],
        'value': [1000, 500, 25000],
    })
```

### Adicionar a Tabela Existente

```python
@sql.load_dataframe(
    output_table=Table(conn_id='postgres_conn', table_name='staging.events'),
    if_exists='append',
)
def add_events():
    return pd.DataFrame({
        'event_id': [101, 102],
        'event_type': ['click', 'purchase'],
        'timestamp': [pd.Timestamp.now(), pd.Timestamp.now()],
    })
```

### Com Coluna de Timestamp

```python
@sql.load_dataframe(
    output_table=Table(conn_id='postgres_conn', table_name='audit.changes'),
    if_exists='append',
    timestamp_column='loaded_at',
)
def track_changes():
    return pd.DataFrame({'entity_id': [1, 2], 'change_type': ['update', 'create']})
```

### Modo Dry Run

```python
@sql.load_dataframe(
    output_table=Table(conn_id='postgres_conn', table_name='test.data'),
    if_exists='replace',
    dry_run=True,
)
def test_load():
    return pd.DataFrame({'col': [1, 2, 3]})
```

## Opções de `if_exists`

| Valor | Comportamento |
|-------|---------------|
| `append` | Adiciona dados à tabela existente |
| `replace` | Remove e recria a tabela |
| `truncate` | Trunca a tabela, preserva a estrutura |
| `fail` | Lança erro se a tabela já existir |

## Tabelas Temporárias

```python
temp_table = Table(conn_id='postgres_conn', table_name='temp.staging', temporary=True)


@sql.load_dataframe(output_table=temp_table, if_exists='replace')
def create_temp_data():
    return pd.DataFrame({'id': [1, 2, 3]})
```

## Operações Relacionadas

- [`@sql.merge_dataframe`](merge-dataframe.md) - Fazer merge de DataFrame com upsert
- [`@sql.extract_and_load`](extract-and-load.md) - Extrair via SQL e carregar
- [`@sql.query`](query.md) - Executar SQL e gravar em tabela
