---
description: "@sql.merge_dataframe faz upsert de um DataFrame em uma tabela existente com base nas colunas de conflito declaradas."
---

# Merge de DataFrame

O decorator `@sql.merge_dataframe` e o `DataFrameMergeOperator` fazem merge de um DataFrame pandas em uma tabela com lógica de upsert.

## Uso com Operador

```python
import pandas as pd
from airsql.operators import DataFrameMergeOperator
from airsql import Table

df = pd.DataFrame({
    'id': [1, 2, 3],
    'name': ['Alice', 'Bob', 'Charlie'],
    'email': ['alice@example.com', 'bob@example.com', 'charlie@example.com'],
})

merge_task = DataFrameMergeOperator(
    task_id='merge_users',
    dataframe=df,
    output_table=Table(conn_id='postgres_conn', table_name='public.users'),
    conflict_columns=['id'],
    update_columns=['name', 'email'],
    pre_truncate=False,
)

merge_task.execute(context)
```

### Parâmetros

| Parâmetro | Tipo | Obrigatório | Descrição |
|-----------|------|-------------|-----------|
| `task_id` | `str` | Sim | Identificador único da task |
| `dataframe` | `pd.DataFrame` | Sim | DataFrame pandas para fazer merge |
| `output_table` | `Table` | Sim | Referência da tabela de destino |
| `conflict_columns` | `List[str]` | Sim | Colunas para detecção de conflito |
| `update_columns` | `List[str]` | Não | Colunas a atualizar (padrão: todas exceto as de conflito) |
| `timestamp_column` | `str` | Não | Coluna a preencher com o timestamp |
| `pre_truncate` | `bool` | Não | Se True, trunca antes do merge |
| `update_where` | `str` | Não | Predicado opcional no `DO UPDATE ... WHERE` para filtrar atualizações |
| `dry_run` | `bool` | Não | Se True, simula sem gravar |
| `**kwargs` | `Any` | Não | Argumentos adicionais do operador |

## Uso com Decorator

### Função Retorna DataFrame

```python
from airsql import sql, Table
import pandas as pd


@sql.merge_dataframe(
    output_table=Table(conn_id='postgres_conn', table_name='public.users'),
    conflict_columns=['id'],
)
def sync_users():
    return pd.DataFrame({
        'id': [1, 2, 3],
        'name': ['Alice', 'Bob', 'Charlie'],
        'email': ['alice@example.com', 'bob@example.com', 'charlie@example.com'],
    })


merge_task = sync_users()
```

### Merge Direto de DataFrame

```python
df = pd.DataFrame({'id': [1, 2], 'value': [10, 20]})


@sql.merge_dataframe(
    output_table=Table(conn_id='postgres_conn', table_name='staging.data'),
    conflict_columns=['id'],
    dataframe=df,
)
def merge_existing_data():
    pass
```

## Exemplos

### Conflito em Coluna Única

```python
@sql.merge_dataframe(
    output_table=Table(conn_id='postgres_conn', table_name='inventory.products'),
    conflict_columns=['sku'],
)
def update_inventory():
    return pd.DataFrame({
        'sku': ['SKU001', 'SKU002', 'SKU003'],
        'name': ['Product A', 'Product B', 'Product C'],
        'quantity': [100, 50, 75],
        'price': [19.99, 29.99, 39.99],
    })
```

### Conflito em Chave Composta

```python
@sql.merge_dataframe(
    output_table=Table(conn_id='postgres_conn', table_name='analytics.daily_metrics'),
    conflict_columns=['metric_date', 'metric_name'],
    update_columns=['metric_value'],
)
def update_daily_metrics():
    return pd.DataFrame({
        'metric_date': ['2024-01-01', '2024-01-01'],
        'metric_name': ['users', 'revenue'],
        'metric_value': [1000, 50000],
    })
```

### Atualização Seletiva de Colunas

Atualize apenas colunas específicas em caso de conflito:

```python
@sql.merge_dataframe(
    output_table=Table(conn_id='postgres_conn', table_name='public.users'),
    conflict_columns=['user_id'],
    update_columns=['name', 'last_login'],
)
def update_user_profiles():
    return pd.DataFrame({
        'user_id': [1, 2],
        'name': ['Updated Alice', 'Updated Bob'],
        'email': ['alice@example.com', 'bob@example.com'],
        'last_login': [pd.Timestamp.now(), pd.Timestamp.now()],
        'created_at': [pd.Timestamp('2023-01-01'), pd.Timestamp('2023-01-02')],
    })
```

### Pré-Truncate Antes do Merge

```python
@sql.merge_dataframe(
    output_table=Table(conn_id='postgres_conn', table_name='reporting.state'),
    conflict_columns=['entity_id'],
    pre_truncate=True,
)
def rebuild_state():
    return pd.DataFrame({
        'entity_id': [1, 2, 3],
        'state': ['active', 'inactive', 'pending'],
        'updated_at': [pd.Timestamp.now()] * 3,
    })
```

### Com Coluna de Timestamp

```python
@sql.merge_dataframe(
    output_table=Table(conn_id='postgres_conn', table_name='audit.change_log'),
    conflict_columns=['change_id'],
    timestamp_column='loaded_at',
)
def load_changes():
    return pd.DataFrame({
        'change_id': [101, 102],
        'entity': ['user', 'order'],
        'action': ['create', 'update'],
    })
```

### Modo Dry Run

```python
@sql.merge_dataframe(
    output_table=Table(conn_id='postgres_conn', table_name='test.data'),
    conflict_columns=['id'],
    dry_run=True,
)
def test_merge():
    return pd.DataFrame({'id': [1, 2], 'value': [10, 20]})
```

## Como Funciona

1. O AirSQL prepara o DataFrame e aplica colunas de timestamp automáticas, se solicitado.
2. As linhas são mescladas no destino com a semântica de upsert específica do backend.
3. Se `timestamp_column` for especificado, ele é preenchido com o timestamp atual.

Para destinos PostgreSQL, o AirSQL converte valores escalares de pandas, NumPy e PyArrow
para valores nativos do Python antes de executar `INSERT ... ON CONFLICT`. Linhas existentes
só são atualizadas quando os valores selecionados são diferentes, usando uma guarda `IS DISTINCT FROM`
para evitar atualizações físicas sem efeito (*no-op*).

### SQL Gerado (Exemplo PostgreSQL)

```sql
INSERT INTO users (id, name, email, last_login)
VALUES (?, ?, ?, ?)
ON CONFLICT (id) 
DO UPDATE SET 
    name = EXCLUDED.name,
    email = EXCLUDED.email,
    last_login = EXCLUDED.last_login
WHERE (users.name, users.email, users.last_login)
IS DISTINCT FROM (EXCLUDED.name, EXCLUDED.email, EXCLUDED.last_login)
```

## Comportamento de `update_columns`

| `update_columns` | Comportamento |
|------------------|---------------|
| `None` (padrão) | Atualiza todas as colunas exceto as colunas de conflito |
| `['col1', 'col2']` | Atualiza apenas as colunas especificadas |
| `[]` | Apenas inserção (ignora atualizações) |

## Tabelas Temporárias

```python
temp_table = Table(conn_id='postgres_conn', table_name='temp.staging', temporary=True)


@sql.merge_dataframe(output_table=temp_table, conflict_columns=['id'])
def process_batch():
    return pd.DataFrame({'id': [1, 2, 3]})
```

## Operações Relacionadas

- [`@sql.merge`](merge.md) - Fazer merge de resultados de consulta SQL
- [`@sql.load_dataframe`](load-dataframe.md) - Carregar DataFrame sem merge
- [`@sql.extract_and_merge`](extract-and-merge.md) - Extrair e fazer merge em uma única task
