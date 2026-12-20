---
icon: lucide/database
description: "Referência da API para as classes de operadores, para encadear tasks com >> em vez de decorators."
---

# Referência da API de Operadores

Os operadores do AirSQL compartilham a mesma definição lógica imutável: `op.definition` retorna um `SQLTransformationDefinition` e `op.inspect_static()` retorna um `StaticSQLInspection` sem ler arquivos nem resolver conexões. Operadores diretos aceitam SQL inline, `sql=File(...)` ou `sql_file=...`; arquivos SQL são lidos de forma preguiçosa (*lazy*) em tempo de execução da task.

## Execução Deferrable e Recuperação Durável

Os operadores SQL, `SQLCheckOperator`, `DataFrameLoadOperator`, `DataFrameMergeOperator`, `BigQueryCopyTableOperator`, `BigQueryLoadRecordsOperator` e todos os decorators `@sql.*` (*keyword-only* nos decorators) aceitam:

- `deferrable: bool = False` — libera o slot do worker enquanto o BigQuery executa o job remoto (caminhos BigQuery na mesma conexão; `deferrable=True` em conexões não BigQuery ou *cross-DB* levanta `ValueError`; `dry_run=True` e `records=[]` permanecem síncronos).
- `durable: bool = True` — habilita checkpoints no `task_state_store` do Airflow 3.3+ e reconciliação por `job_id` determinístico para jobs síncronos e diferidos (desabilitado graciosamente no Airflow < 3.3, sem store ou com `durable=False`).
- `poll_interval: float = 4.0` — intervalo de polling do trigger em segundos quando `deferrable=True`.
- `cancel_on_kill: bool = True` — cancela o job remoto no BigQuery em encerramento ou timeout (repassado ao `BigQueryInsertJobTrigger` apenas quando suportado pelo provider instalado).

`DataFrameLoadOperator`, `DataFrameMergeOperator`, `BigQueryCopyTableOperator` e `BigQueryLoadRecordsOperator` também aceitam `job_timeout_ms`. Para detalhes de recuperação, identidade determinística, outlets e avaliação frente a `ResumableJobMixin` e `BigQueryInsertJobOperator(durable=...)`, consulte [Execução Deferrable no BigQuery e Recuperação Durável](../usage/query/index.md#execucao-deferrable-no-bigquery-e-recuperacao-duravel).

## BaseSQLOperator

::: airsql.operators.BaseSQLOperator
    options:
      show_root_heading: false
      show_source: false
      members: false

## SQLToTableOperator

::: airsql.operators.SQLToTableOperator
    options:
      show_root_heading: false
      show_source: false
      members: false

## SQLQueryOperator

::: airsql.operators.SQLQueryOperator
    options:
      show_root_heading: false
      show_source: false
      members: false

## SQLAppendOperator

::: airsql.operators.SQLAppendOperator
    options:
      show_root_heading: false
      show_source: false
      members: false

## SQLDataFrameOperator

::: airsql.operators.SQLDataFrameOperator
    options:
      show_root_heading: false
      show_source: false
      members: false

## SQLReplaceOperator

::: airsql.operators.SQLReplaceOperator
    options:
      show_root_heading: false
      show_source: false
      members: false

## SQLTruncateOperator

::: airsql.operators.SQLTruncateOperator
    options:
      show_root_heading: false
      show_source: false
      members: false

## SQLMergeOperator

::: airsql.operators.SQLMergeOperator
    options:
      show_root_heading: false
      show_source: false
      members: false

## DataFrameLoadOperator

::: airsql.operators.DataFrameLoadOperator
    options:
      show_root_heading: false
      show_source: false
      members: false

## DataFrameMergeOperator

::: airsql.operators.DataFrameMergeOperator
    options:
      show_root_heading: false
      show_source: false
      members: false

## SQLCheckOperator

::: airsql.operators.SQLCheckOperator
    options:
      show_root_heading: false
      show_source: false
      members: false

## SQLRecordsOperator

::: airsql.operators.SQLRecordsOperator
    options:
      show_root_heading: false
      show_source: false
      members: false

## SQLScalarOperator

::: airsql.operators.SQLScalarOperator
    options:
      show_root_heading: false
      show_source: false
      members: false

## SQLDeleteInsertOperator

::: airsql.operators.SQLDeleteInsertOperator
    options:
      show_root_heading: false
      show_source: false
      members: false
