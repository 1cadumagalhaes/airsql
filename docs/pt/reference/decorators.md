---
icon: lucide/code
description: "Referência da API para o objeto sql: cada decorator, seus parâmetros e o que ele adiciona à sua DAG."
---

# Referência da API de Decorators

O objeto `sql` fornece métodos decorator para operações SQL.

Todos os decorators SQL `@sql.*` são baseados em TaskFlow: chamar uma função decorada retorna um `XComArg` do Airflow encapsulando o operador do AirSQL (use `.operator` para inspecionar o operador encapsulado), e o callable decorado ou `sql_file` é avaliado de forma preguiçosa (*lazy*) uma vez por tentativa da task em tempo de execução, nunca durante o parsing da DAG. Veja as [Notas de Migração](../core-concepts.md#notas-de-migracao) para as mudanças de tipo de retorno e tempo de avaliação.

Todos os 13 decorators SQL (`query`, `append`, `replace`, `truncate`, `merge`, `delete_insert`, `ddl`, `dataframe`, `records`, `scalar`, `check`, `extract_and_load` e `extract_and_merge`) também aceitam parâmetros keyword-only de planejamento cross-engine: `sources`, `execution_engine`, `authored_dialect` e `execution_dialect`. Chame `.operator.explain(sql=...)` para inspecionar o plano de execução offline sem acesso de rede nem consulta a conexões do Airflow (`allow_callable` tem padrão `False`, então callables SQL do usuário nunca são executados no planejamento offline sem opt-in explícito). A análise e o planejamento automático de SQL aceitam apenas instruções únicas `SELECT` ou operações de conjunto; a execução explícita via `@sql.ddl` permanece nativa. Veja a [Referência da API do Planejador](planner.md) para mais detalhes.

## sql.dataframe

::: airsql.decorators.SQLDecorators.dataframe
    options:
      show_root_heading: false
      show_source: false
      members: false

- **Suporte opcional a Polars (`df_type='polars'`):** `@sql.dataframe` usa `df_type: Literal['pandas', 'polars'] = 'pandas'` por padrão. Escolher `'polars'` exige de forma *lazy* o extra `airsql[polars]` (`polars>=1.26.0`) e é suportado em `postgres`, `bigquery`, `trino` e `duckdb`. Dentro de uma task do Airflow com `do_xcom_push=True`, uma guarda em runtime levanta um `TypeError` acionável se a pilha ativa de XCom/serde não conseguir serializar e desserializar Polars — defina `do_xcom_push=False`, exporte referências Parquet com `@sql.export`, use `df_type='pandas'` ou configure um backend XCom compatível com Polars. Veja [Retornar DataFrame](../usage/query/dataframe.md) para detalhes dos backends e exemplos de handoff via Parquet.

## sql.query

::: airsql.decorators.SQLDecorators.query
    options:
      show_root_heading: false
      show_source: false
      members: false

- **Modo de escrita opcional (`mode: modes.WriteMode | None = None`):** `@sql.query` aceita o parâmetro *keyword-only* `mode`, assumindo `modes.Append()` por padrão (ou `modes.Replace(truncate=True)` quando `pre_truncate=True`). Combinar `mode` com `pre_truncate=True` levanta `ValueError`, e valores que não sejam `WriteMode` levantam `TypeError`. Use `@sql.query(..., mode=modes.SCD2(...))` para SCD2 declarativo sem adicionar um novo decorator (o inventário de `@sql.*` permanece em **17**, sem `@sql.scd2`). Veja [Consulta para Tabela](../usage/query/query.md) e [SCD2](../usage/query/merge.md#slowly-changing-dimension-tipo-2-scd2).

## sql.append

::: airsql.decorators.SQLDecorators.append
    options:
      show_root_heading: false
      show_source: false
      members: false

## sql.replace

::: airsql.decorators.SQLDecorators.replace
    options:
      show_root_heading: false
      show_source: false
      members: false

## sql.truncate

::: airsql.decorators.SQLDecorators.truncate
    options:
      show_root_heading: false
      show_source: false
      members: false

## sql.merge

::: airsql.decorators.SQLDecorators.merge
    options:
      show_root_heading: false
      show_source: false
      members: false

## sql.load_dataframe

::: airsql.decorators.SQLDecorators.load_dataframe
    options:
      show_root_heading: false
      show_source: false
      members: false

## sql.merge_dataframe

::: airsql.decorators.SQLDecorators.merge_dataframe
    options:
      show_root_heading: false
      show_source: false
      members: false

## sql.records

::: airsql.decorators.SQLDecorators.records
    options:
      show_root_heading: false
      show_source: false
      members: false

## sql.scalar

::: airsql.decorators.SQLDecorators.scalar
    options:
      show_root_heading: false
      show_source: false
      members: false

## sql.delete_insert

::: airsql.decorators.SQLDecorators.delete_insert
    options:
      show_root_heading: false
      show_source: false
      members: false

## sql.ddl

::: airsql.decorators.SQLDecorators.ddl
    options:
      show_root_heading: false
      show_source: false
      members: false

## sql.extract_and_load

::: airsql.decorators.SQLDecorators.extract_and_load
    options:
      show_root_heading: false
      show_source: false
      members: false

## sql.extract_and_merge

::: airsql.decorators.SQLDecorators.extract_and_merge
    options:
      show_root_heading: false
      show_source: false
      members: false

## sql.export

::: airsql.decorators.SQLDecorators.export
    options:
      show_root_heading: false
      show_source: false
      members: false

## sql.load

::: airsql.decorators.SQLDecorators.load
    options:
      show_root_heading: false
      show_source: false
      members: false

## sql.check

::: airsql.decorators.SQLDecorators.check
    options:
      show_root_heading: false
      show_source: false
      members: false

### Parâmetros de File Check e Regras de Qualidade Reutilizáveis

- **Verificações em arquivos de object storage (`airsql[datafusion]`):** `@sql.check` aceita os parâmetros *keyword-only* `file_sources`, `file_check_policy` (`FileCheckPolicy`), `allowed_directories` e `storage_conn_id` para avaliar asserções SQL somente leitura sobre arquivos locais ou `ObjectStoragePath` via DataFusion (`datafusion` é opcional e importado de forma *lazy*). `file_sources` é mutuamente exclusivo com `conn_id` / `source_conn` de banco de dados e com `deferrable=True`, e preenche `.operator.last_file_check_stats` (`FileCheckExecutionStats`) em tempo de execução.
- **Namespace de regras reutilizáveis (`@sql.check.not_null`, `@sql.check.unique`, `@sql.check.freshness`):** Exposto como métodos em `sql.check`, preservando `inspect.signature(sql.check)` e mantendo o inventário de decorators `@sql.*` de nível superior em **17**. Funções decoradas com regras (sem invocação) funcionam diretamente em `@sql.replace(..., checks=[...])` e suportam mapeamento dinâmico via `.expand(...)` (aceitando também os mesmos parâmetros *keyword-only* de arquivo e `timeout_seconds`). Veja [Verificações de Qualidade de Dados](../usage/query/check.md) para semântica e exemplos.
