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

## Operações Relacionadas

- [`@sql.query`](query.md) - Gravar resultados em uma tabela
- [`@sql.append`](append.md) - Adicionar sem detecção de conflitos
- [`@sql.merge_dataframe`](merge-dataframe.md) - Fazer merge de DataFrame diretamente
