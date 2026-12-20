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
| `deferrable` | `bool` | Libera o slot do worker enquanto o BigQuery executa o job remoto (padrão: `False`) |
| `durable` | `bool` | Habilita checkpoints no `task_state_store` do Airflow 3.3+ e reconciliação por `job_id` determinístico (padrão: `True`) |
| `poll_interval` | `float` | Intervalo de polling do trigger em segundos quando `deferrable=True` (padrão: `4.0`) |
| `cancel_on_kill` | `bool` | Cancela o job remoto no BigQuery quando a task é encerrada ou atinge timeout (padrão: `True`) |

Os parâmetros `deferrable`, `durable`, `poll_interval` e `cancel_on_kill` estão disponíveis nos operadores SQL, em `SQLCheckOperator`, `DataFrameLoadOperator`, `DataFrameMergeOperator`, `BigQueryCopyTableOperator`, `BigQueryLoadRecordsOperator` e em todos os decorators `@sql.*` (como argumentos *keyword-only* nos decorators). O parâmetro `job_timeout_ms` também é aceito em `DataFrameLoadOperator`, `DataFrameMergeOperator`, `BigQueryCopyTableOperator` e `BigQueryLoadRecordsOperator`.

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

## Execução Deferrable no BigQuery e Recuperação Durável

Com `deferrable=True`, o AirSQL libera o slot do worker do Airflow enquanto o BigQuery executa o job remoto, reutilizando `BigQueryInsertJobTrigger` e preservando `job_id`, `project_id`, `location` e o prazo restante (`execution_timeout` / `job_timeout_ms`) quando a task é retomada em um novo worker.

```python
from airsql import Table, sql


@sql.query(
    output_table=Table(
        conn_id='bigquery_conn',
        table_name='analytics.daily_summary',
        db_type='bigquery',
    ),
    source_conn='bigquery_conn',
    deferrable=True,
    durable=True,
    poll_interval=4.0,
    cancel_on_kill=True,
)
def build_daily_summary():
    return 'SELECT event_date, COUNT(*) AS total FROM analytics.events GROUP BY 1'
```

### Escopo e Comportamentos Preservados

- **Caminhos suportados**: operações BigQuery na mesma conexão (`query`, `append`, `replace`, `truncate`, `merge`, `delete_insert`, `ddl`, `dataframe`, `records`, `scalar`, `check`, `load_dataframe`, `merge_dataframe` incluindo as 2 fases `stage_load` -> `stage_dml`, `BigQueryCopyTableOperator` e `BigQueryLoadRecordsOperator` para `records` e `source_uris`).
- **Execução síncrona preservada**: `deferrable=False`, `dry_run=True` e cargas com `records=[]` permanecem síncronos e nunca fazem defer.
- **Erros de uso inválido**: `deferrable=True` em conexões não BigQuery ou operações *cross-DB* levanta `ValueError`.
- **Outlets e limpeza**: exatamente um outlet de `Asset` do Airflow é emitido no sucesso final da task (zero em defer, erro, cancelamento ou timeout). Tabelas temporárias e tabelas de stage em 2 fases são preservadas durante `TaskDeferred` e removidas em `execute_complete()`.
- **Compatibilidade do trigger**: `cancel_on_kill` só é repassado para `BigQueryInsertJobTrigger` quando a versão instalada de `apache-airflow-providers-google` aceita esse parâmetro.

### Recuperação Durável de Jobs

Com `durable=True` (padrão), o runtime em `src/airsql/_recovery.py` aplica checkpoints no `task_state_store` e reconciliação por `job_id` determinístico tanto em jobs BigQuery síncronos quanto em jobs diferidos (`deferrable`).

- **Gate de versão**: requer Airflow 3.3+ com `task_state_store` (usando `retention=NEVER_EXPIRE` quando suportado). Em Airflow < 3.3, sem store disponível ou com `durable=False`, a recuperação é desabilitada graciosamente.
- **Identidade determinística**: exclui `try_number` e inclui `dag_id`, `run_id`, `task_id`, `map_index`, `operation`, `phase_key`, `fingerprint` e `generation`. Isso fecha a lacuna submit-antes-do-checkpoint, permite reconectar a jobs ativos, recupera jobs concluídos sem append duplo, incrementa a geração em retries de jobs falhos (`g0 -> g1`) e isola tasks mapeadas.
- **Checkpoints sem credenciais**: apenas primitivos JSON são persistidos. Chaves e padrões de segredos, assim como payloads brutos de `records`, são rejeitados ou excluídos.

### Avaliação vs `ResumableJobMixin` e `BigQueryInsertJobOperator(durable=...)`

O runtime próprio do AirSQL preenche lacunas encontradas no `ResumableJobMixin` (Airflow 3.4.1) e no `BigQueryInsertJobOperator(durable=...)` (`apache-airflow-providers-google` 23.1.0):

| Abordagem | Limitações identificadas |
|-----------|--------------------------|
| `ResumableJobMixin` (Airflow 3.4.1) | Só grava o checkpoint *após* `submit_job()` (deixando a lacuna submit-antes-do-checkpoint sujeita a append duplo), omite `get_job_result()` na reconexão, é apenas síncrono e depende de `ABC`/`_apply_defaults`, incompatíveis com classes de backend e com o piso Airflow 3.3.1 |
| `BigQueryInsertJobOperator(durable=...)` (provider Google 23.1.0) | Usa `force_rerun=True` por padrão e lança erro em `Conflict` para jobs `DONE` em vez de recuperar o job concluído |
| AirSQL (`src/airsql/_recovery.py`) | Reutilizável para jobs síncronos e diferidos, com identidade determinística pré-submit, recuperação de resultados concluídos, retry com nova geração (`g0 -> g1`) e compatibilidade com Airflow 3.3+ |
