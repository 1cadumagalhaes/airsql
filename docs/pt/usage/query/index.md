---
icon: lucide/database
description: "Todas as operações de escrita que o AirSQL suporta, de retornar um DataFrame a merge/upsert, com uso via decorator e operador."
---

# Guia de Consultas

O AirSQL oferece um conjunto abrangente de operadores e decorators para operações de consulta SQL. Cada tipo de operação suporta tanto o uso direto de operadores quanto a sintaxe baseada em decorators.

## Visão Geral

O AirSQL oferece duas formas de trabalhar com operações SQL:

| Abordagem | Descrição | Melhor Para |
|-----------|-----------|-------------|
| **Decorators** | Funções Python decoradas que retornam um `XComArg` do Airflow encapsulando um operador do AirSQL; o SQL é avaliado de forma preguiçosa em tempo de execução da task | Sintaxe limpa e pythônica; uso mais comum |
| **Operadores** | Instanciação direta de classes; suportam `sql_file` e `File` de forma preguiçosa em tempo de execução | Controle máximo; configuração dinâmica |

Ambas as abordagens compartilham a mesma definição lógica imutável: os operadores expõem `op.definition` e `op.inspect_static()`, e operadores diretos aceitam `sql_file=...` ou `sql=File(...)` com a leitura do arquivo adiada para o tempo de execução da task.

Atualizando de uma versão anterior? Veja as [Notas de Migração](../../core-concepts.md#notas-de-migracao) em Conceitos Fundamentais.

## Tipos de Operação

| Operação | Descrição | Saída |
|----------|-----------|-------|
| [`@sql.dataframe`](dataframe.md) | Executar SQL e retornar um DataFrame pandas | DataFrame |
| [`@sql.records`](records.md) | Executar SQL e retornar lista de registros (`dict` ou tuplas via `as_dict`) | Lista de registros |
| [`@sql.scalar`](scalar.md) | Executar SQL e retornar um único valor escalar | Valor escalar |
| [`@sql.query`](query.md) | Executar SQL e gravar resultados em uma tabela | Referência de tabela |
| [`@sql.append`](append.md) | Executar SQL e adicionar a uma tabela existente | Referência de tabela |
| [`@sql.replace`](replace.md) | Executar SQL e substituir todo o conteúdo da tabela (aceita `method='replace' \| 'truncate'`) | Referência de tabela |
| [`@sql.truncate`](truncate.md) | Truncar a tabela e inserir novos dados | Referência de tabela |
| [`@sql.merge`](merge.md) | Executar SQL e fazer merge/upsert na tabela | Referência de tabela |
| `@sql.delete_insert` | Excluir linhas por `delete_where` e inserir novos dados | Referência de tabela |
| [`@sql.load_dataframe`](load-dataframe.md) | Carregar um DataFrame pandas em uma tabela | None |
| [`@sql.merge_dataframe`](merge-dataframe.md) | Fazer merge/upsert de um DataFrame em uma tabela | None |
| [`@sql.extract_and_load`](extract-and-load.md) | Extrair via SQL e carregar em uma tabela | String de resumo |
| [`@sql.extract_and_merge`](extract-and-merge.md) | Extrair via SQL e fazer merge em uma tabela | String de resumo |
| [`@sql.check`](check.md) | Executar verificações de qualidade de dados | None |
| [`@sql.ddl`](ddl.md) | Executar instruções DDL | None |

## Parâmetros Comuns

A maioria das operações de consulta compartilha estes parâmetros comuns:

| Parâmetro | Tipo | Descrição |
|-----------|------|-----------|
| `output_table` | `Table` | Referência da tabela de destino |
| `source_conn` | `str` | ID de conexão do banco de dados de origem |
| `sql_file` | `str` | Caminho para o arquivo SQL (alternativa ao retorno da função) |
| `dry_run` | `bool` | Se True, simula sem gravar dados |
| `pre_truncate` | `bool` | Se True, trunca antes de gravar (quando aplicável) |
| `query_params` | `Mapping[str, Any]` | Parâmetros bindados para execução segura da consulta |
| `location` | `str` | Região/location do job no BigQuery (`source_table.location` -> `location` -> `extra.location` da conexão -> `'us-central1'`) |
| `lock_timeout` | `int \| str` | Timeout de lock no PostgreSQL |
| `statement_timeout` | `int \| str` | Timeout de execução no PostgreSQL |
| `job_timeout_ms` | `int` | Timeout de job no BigQuery em milissegundos |
| `priority` | `'INTERACTIVE' \| 'BATCH'` | Prioridade de execução no BigQuery |
| `maximum_bytes_billed` | `int` | Limite máximo de bytes faturados no BigQuery |

## Exemplos Rápidos

### Usando Decorators

```python
from airsql import sql, Table


@sql.dataframe(source_conn='postgres_conn')
def get_active_users():
    return 'SELECT * FROM users WHERE active = true'


@sql.query(
    output_table=Table(conn_id='postgres_conn', table_name='reports.daily_summary'),
    source_conn='postgres_conn',
)
def create_report():
    return 'SELECT DATE(created_at) as date, COUNT(*) as total FROM orders GROUP BY 1'


@sql.replace(
    output_table=Table(conn_id='postgres_conn', table_name='cache.user_cache'),
    source_conn='postgres_conn',
)
def refresh_cache():
    return "SELECT * FROM users WHERE last_login > CURRENT_DATE - INTERVAL '30 days'"
```

### Usando Operadores Diretamente

```python
from airsql.operators import SQLQueryOperator, SQLDataFrameOperator, SQLReplaceOperator
from airsql import Table

df_task = SQLDataFrameOperator(
    task_id='get_active_users',
    sql='SELECT * FROM users WHERE active = true',
    source_conn='postgres_conn',
)

query_task = SQLQueryOperator(
    task_id='create_report',
    sql='SELECT DATE(created_at) as date, COUNT(*) as total FROM orders GROUP BY 1',
    output_table=Table(conn_id='postgres_conn', table_name='reports.daily_summary'),
    source_conn='postgres_conn',
)

replace_task = SQLReplaceOperator(
    task_id='refresh_cache',
    sql="SELECT * FROM users WHERE last_login > CURRENT_DATE - INTERVAL '30 days'",
    output_table=Table(conn_id='postgres_conn', table_name='cache.user_cache'),
    source_conn='postgres_conn',
)
```
