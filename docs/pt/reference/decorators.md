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

## sql.query

::: airsql.decorators.SQLDecorators.query
    options:
      show_root_heading: false
      show_source: false
      members: false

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
