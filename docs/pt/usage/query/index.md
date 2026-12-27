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
| [`@sql.query`](query.md) | Executar SQL e gravar resultados em uma tabela (aceita `mode=` *keyword-only* opcional) | Referência de tabela |
| [`@sql.append`](append.md) | Executar SQL e adicionar a uma tabela existente | Referência de tabela |
| [`@sql.replace`](replace.md) | Executar SQL e substituir todo o conteúdo da tabela (aceita `method='replace' \| 'truncate' \| 'reader_safe'`) | Referência de tabela |
| [`@sql.truncate`](truncate.md) | Truncar a tabela e inserir novos dados | Referência de tabela |
| [`@sql.merge`](merge.md) | Executar SQL e fazer merge/upsert na tabela | Referência de tabela |
| [`modes.SCD2`](merge.md#slowly-changing-dimension-tipo-2-scd2) | Dimensão de Alteração Lenta Tipo 2 declarativa via `@sql.query(..., mode=modes.SCD2(...))`, `SQLQueryOperator(..., mode=modes.SCD2(...))` ou `SQLToTableOperator(..., mode=modes.SCD2(...))` | Referência de tabela |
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

## Capacidades de Backend e Políticas de Execução

`airsql.planner` oferece modelagem explícita de capacidades (segura no import da DAG) e seleção determinística de rotas antes da execução de qualquer task.

### Separação entre Engine e Conector

As capacidades são divididas em três tipos imutáveis:

- `EngineCapabilities`: perfil estático da família do engine (`postgres`, `bigquery`, `alloydb`, `unknown`), abrangendo modos de escrita, rotas de transferência e recursos.
- `ConnectorCapabilities`: metadados e overrides declarados por conexão (`write_mode_overrides`, `route_overrides`, `feature_overrides`, `staging_routes`, `federation_mappings`, `read_only`, `region`, `instance_key`, `provider_available`).
- `EffectiveCapabilities`: combina o perfil do engine com o do conector e resolve cada modo, rota ou recurso com proveniência (`CapabilityResolution`).

`RelationKind` classifica a relação alvo: `EXTERNAL_TABLE` e `FOREIGN_TABLE` são sempre somente leitura, enquanto `BIGLAKE_TABLE` é gravável a menos que `read_only=True` esteja definido no conector.

### Semântica Tri-state

Todos os valores de capacidade usam `CapabilityState`: `supported`, `unsupported` e `unknown`.

- `unknown` é distinto de `unsupported` (indica capacidade não determinada, não uma proibição explícita).
- Um `unsupported` definido pelo engine não pode ser sobrescrito por overrides de conector.

### Zero Consultas Remotas no Import da DAG

`describe_connection()` e `describe_table_capabilities()` usam `resolve_remote=False` por padrão, evitando chamadas de rede e consultas ao Airflow durante o parse da DAG. `describe_table_capabilities()` lê apenas `table.db_type`, `table.location`, `table.temporary` e `table.conn_id`, sem chamar `Table.resolve_dialect()`.

A resolução remota é opcional via `resolve_remote=True` ou `resolve_remote_facts()` com `AirflowConnectionFactResolver`:

- Extrai apenas fatos não secretos (`conn_type`, `region` normalizada e `instance_key` opaco com hash derivado de engine, host, porta, schema e projeto).
- Com `strict=False` (padrão), falhas retornam `remote_facts_resolved=False` e `remote_fact_source='airflow_connection_error'`. Com `strict=True`, falhas levantam `RuntimeError` com mensagem sanitizada.

### Precedência Determinística de Rotas e Movimento

`evaluate_execution_plan()` avalia as rotas na ordem `DEFAULT_ROUTE_ORDER`:

1. `same_engine_sql`
2. `federated_query`
3. `direct_arrow_stream`
4. `staged_object_storage`
5. `bounded_local_fallback`

- Quando os endpoints já estão colocalizados com o destino de execução, `federated_query` e rotas de movimento físico são rejeitadas com `NO_MOVEMENT_REQUIRED`.
- Engines diferentes falham colocalização com `ENGINE_MISMATCH`; mesmo engine em conexões isoladas (sem `instance_key` compartilhado) falha com `ISOLATED_CONNECTIONS`.
- `MovementMode` controla o movimento permitido:
  - `deny`: bloqueia movimento físico e `federated_query`.
  - `federated_only`: permite apenas federação aprovada (`federated_query`) e bloqueia movimento físico.
  - `allow` (padrão): permite rotas de movimento físico.

### Controles de Política e Sanitização

- **Política de região**: `allow_cross_region=False` rejeita regiões conhecidas divergentes (`REGION_MISMATCH`); `require_known_region=False` permite regiões desconhecidas até ser ativado (`UNKNOWN_REGION`); `require_same_region_staging=True` exige staging na mesma região quando movimento entre regiões não é permitido.
- **Verificação de provider**: `require_verified_provider=False` rejeita providers `unsupported` (`PROVIDER_UNAVAILABLE`) e só rejeita `unknown` quando ativado (`UNKNOWN_PROVIDER`). Em `federated_query`, a checagem local do provider Python é ignorada para origens remotas.
- **Rotas de staging**: quando você fornece `staging_routes` na requisição, cada par `(scheme, bucket)` precisa ser permitido por todos os endpoints que declaram `staging_routes` no conector (rotas da requisição não burlam restrições do conector). Sem rotas na requisição, apenas a interseção das rotas de conector é usada.
- **Mapeamentos de federação**: `FederationMapping` exige `approved=True` e compatibilidade com o par de engines origem/destino (`bigquery_external_query`, `biglake_connection`, `postgres_fdw`, `bigquery_fdw`). `read_only=True` (padrão) marca conexões de federação externas somente leitura (por exemplo BigQuery `EXTERNAL_QUERY` ou foreign tables do Postgres).
- **Fallback local limitado**: `BoundedLocalPolicy` começa com `enabled=False` e exige `max_rows` ou `max_bytes` (caso contrário `LOCAL_EXECUTION_UNBOUNDED`). Use `require_known_estimate=True` para exigir estimativas correspondentes na requisição.
- **Explicações sem segredos**: `decision.explain()` e `ExecutionPolicyError` sanitizam a saída com `redact_secrets()` (blocos PEM, headers de autorização, bearer tokens, pares chave/valor sensíveis e credenciais). A redação de credenciais em URIs para intencionalmente antes de `?` e `#`, preservando query strings e fragmentos.

### Exemplo

```python
from airsql.planner import (
    ConnectorCapabilities,
    EngineKind,
    ExecutionRequest,
    FederationMapping,
    FederationMechanism,
    MovementMode,
    PlannerPolicy,
    describe_connection,
    evaluate_execution_plan,
)

pg = describe_connection(
    ConnectorCapabilities(
        conn_id='postgres_prod',
        engine=EngineKind.POSTGRES,
        region='us-central1',
    ),
    check_provider=False,
)
bq = describe_connection(
    ConnectorCapabilities(
        conn_id='bigquery_wh',
        engine=EngineKind.BIGQUERY,
        region='us-central1',
    ),
    check_provider=False,
)

decision = evaluate_execution_plan(
    ExecutionRequest(
        sources=(pg,),
        destination=bq,
        write_mode='append',
        federation_mappings=(
            FederationMapping(
                source_conn_id='postgres_prod',
                target_conn_id='bigquery_wh',
                federation_conn_id='bq_pg_ext',
                mechanism=FederationMechanism.BIGQUERY_EXTERNAL_QUERY,
                region='us-central1',
            ),
        ),
    ),
    policy=PlannerPolicy(movement=MovementMode.FEDERATED_ONLY),
)
print(decision.explain())
```

### Roteamento Automático de Estratégia Cross-Connection

O `SQLToTableOperator` e os decorators `@sql.*` de escrita em tabela (`query`, `append`, `replace`, `truncate`, `merge`, `delete_insert`, `extract_and_load`, `extract_and_merge`) planejam escritas entre conexões pelo planner de capacidades antes da execução:

- `op.plan_execution()` chama `plan_transfer_execution()` e retorna um `TransferRoutingDecision` sem efeitos colaterais.
- Durante a execução da task, a decisão selecionada é armazenada em `op.last_routing_decision` e registrada em log como uma linha de estratégia com segredos mascarados.
- `select_transfer_strategy()` retorna uma decisão elegível ou levanta `TransferRoutingError` (um `ExecutionPolicyError`).

Quando `planner_policy` não é fornecida, os operadores usam `default_operator_routing_policy()`: `MovementMode.ALLOW`, streaming direto e staging habilitados, e fallback local limitado habilitado com `bounded_local=BoundedLocalPolicy(enabled=True, max_rows=DEFAULT_BOUNDED_LOCAL_MAX_ROWS, require_known_estimate=False)`, onde `DEFAULT_BOUNDED_LOCAL_MAX_ROWS = 10_000_000`. As estratégias são avaliadas deterministicamente na ordem de precedência de `ExecutionStrategyKind`:

#### Precedência Determinística (`ExecutionStrategyKind`)

| Ordem | Estratégia (`ExecutionStrategyKind`) | Rota (`TransferRouteKind`) | Selecionada quando |
| ---: | --- | --- | --- |
| 1 | `same_connection_sql` | `same_engine_sql` | Origem e destino usam o mesmo `conn_id` e o engine suporta o modo de escrita. |
| 2 | `bq_to_pg_direct_arrow` | `direct_arrow_stream` | Origem BigQuery para destino PostgreSQL/AlloyDB, `DirectArrowReadiness` elegível e restrições de modo de escrita e recursos atendidas. |
| 3 | `bq_to_pg_gcs_staging` | `staged_object_storage` | Origem BigQuery para destino PostgreSQL/AlloyDB com modo de escrita suportado, rota de staging `gs` com suporte a `parquet` (e `conn_id` coincidente quando declarado), e Arrow direto inelegível ou fora do limite de tamanho recomendado. |
| 4 | `pg_to_bq_gcs_staging` | `staged_object_storage` | Origem PostgreSQL/AlloyDB para destino BigQuery com modo de escrita suportado e rota de staging `gs` com suporte a `csv` (e `conn_id` coincidente quando declarado). |
| 5 | `object_storage_staged` | `staged_object_storage` | Conexões distintas com modo de escrita suportado, `pyarrow` disponível e rota de staging configurada com suporte a `parquet` (qualquer esquema). |
| 6 | `bounded_generic` | `bounded_local_fallback` | Conexões distintas, `pyarrow` disponível, modo de escrita não DDL, não `deferrable` e dentro dos limites da política local limitada. |

A prontidão do Arrow direto é descrita por `RouteCostProfile` e `DirectArrowReadiness` via `describe_direct_arrow_readiness()`, incluindo os módulos necessários (`google.cloud.bigquery_storage`, `pyarrow`, `psycopg` e o opcional `adbc_driver_postgresql`), permissões e o limite de tamanho recomendado de 2 GiB.

#### Política Padrão e Configuração

- **`staging_path` com Jinja**: incluído em `template_fields` de `SQLToTableOperator`, é renderizado antes do planejamento e deriva automaticamente um `StagingRoute` `parquet` (falhando se ainda contiver template não renderizado).
- **Filtragem de `staging_routes`**: valida o formato exigido (`parquet` para BQ→PG e `object_storage_staged`; `csv` para PG→BQ) e, quando `route.conn_id` está definido, exige que coincida com o `conn_id` do BigQuery.
- **Overrides `source_capabilities` / `target_capabilities`**: falham fechado em divergência de `conn_id` ou de engine/dialeto; permitem explicitamente `alloydb` quando o dialeto da conexão é `postgres`.

#### Garantias de Execução

- Nunca rebaixa silenciosamente modos de escrita (por exemplo, `reader_safe` no BigQuery falha fechado em vez de executar um `replace` destrutivo).
- Nunca inventa storage não configurado quando não há `staging_routes` ou `staging_path` elegível.
- Com `dry_run=True`, `will_move_data` permanece `False` e zero dados são movidos; a elegibilidade ainda é validada contra a requisição sem `dry_run` para falhar fechado em staging ausente ou modo não suportado.
- Logs de estratégia (`decision.format_log_message()`), `decision.explain()` e `TransferRoutingError` mascaram segredos com `redact_secrets()`.

Consulte a [Referência da API de Operadores](../../reference/operators.md#capacidades-e-politicas-do-planner) para as assinaturas de classes e funções.

## Joins Cross-Database com `sources={...}`

Você pode vincular tabelas de múltiplos bancos de dados diretamente em `SQLReplaceOperator` (e demais subclasses de `SQLToTableOperator`) ou no decorator `@sql.replace` passando `sources={...}`. O AirSQL planeja de forma offline e escolhe entre staging mínimo (`#62`) ou federação BigQuery `EXTERNAL_QUERY` (`#63`), sempre em modo *fail-closed* (nunca faz fallback silencioso entre os dois modos).

### Staging Mínimo (`#62`)

Use `PlannerPolicy(movement=MovementMode.ALLOW, allow_federation=False, allow_staging=True)` com uma `StagingRoute` configurada. Apenas fontes remotas usadas na consulta sofrem staging (tabelas já colocalizadas permanecem `IN_PLACE`), com poda de projeção, pushdown de predicados literais e limites `max_staged_rows` / `max_staged_bytes` / `max_estimated_cost_usd`:

```python
from airsql import Table
from airsql.operators import SQLReplaceOperator
from airsql.planner import (
    ConnectorCapabilities,
    EngineKind,
    MovementMode,
    PlannerPolicy,
    StagingRoute,
)

pg_customers = Table(
    conn_id='pg_crm', table_name='public.customers', db_type='postgres'
)
bq_orders = Table(
    conn_id='bq_analytics',
    table_name='analytics.orders',
    project='example-analytics',
    location='us-central1',
    db_type='bigquery',
)
output_table = Table(
    conn_id='bq_analytics',
    table_name='analytics.customer_revenue',
    project='example-analytics',
    location='us-central1',
    db_type='bigquery',
)

staged_join = SQLReplaceOperator(
    task_id='staged_customer_revenue',
    sql="""
    SELECT c.customer_id, SUM(o.amount_usd) AS total_revenue_usd
    FROM customers AS c
    INNER JOIN orders AS o ON c.customer_id = o.customer_id
    WHERE c.country = 'BR' AND o.status = 'paid'
    GROUP BY c.customer_id
    """,
    output_table=output_table,
    sources={'customers': pg_customers, 'orders': bq_orders},
    execution_engine=ConnectorCapabilities(
        conn_id='bq_analytics',
        engine=EngineKind.BIGQUERY,
        region='us-central1',
    ),
    authored_dialect='postgres',
    execution_dialect='bigquery',
    planner_policy=PlannerPolicy(
        movement=MovementMode.ALLOW,
        allow_federation=False,
        allow_staging=True,
        max_staged_rows=500_000,
        max_staged_bytes=256 * 1024 * 1024,
    ),
    staging_routes=(
        StagingRoute(
            bucket='example-airsql-staging',
            scheme='gs',
            region='us-central1',
            formats=('parquet',),
            conn_id='bq_analytics',
        ),
    ),
)
```

### Federação BigQuery `EXTERNAL_QUERY` (`#63`)

Para evitar staging em Cloud SQL PostgreSQL ou AlloyDB, informe um `FederationMapping` aprovado apontando para uma conexão externa do BigQuery (`projects/<project>/locations/<location>/connections/<id>` ou `<project>.<location>.<id>` — um `conn_id` do Airflow **não** é válido como conexão de federação) e o `source_type` correspondente (`CLOUD_SQL_POSTGRES` ↔ `EngineKind.POSTGRES`, `ALLOYDB_POSTGRES` ↔ `EngineKind.ALLOYDB`):

```python
from airsql import Table
from airsql.decorators import sql
from airsql.planner import (
    ConnectorCapabilities,
    EngineKind,
    FederationMapping,
    FederationMechanism,
    FederationSourceType,
    MovementMode,
    PlannerPolicy,
)

pg_caps = ConnectorCapabilities(
    conn_id='pg_crm', engine=EngineKind.POSTGRES, region='us-central1'
)
bq_caps = ConnectorCapabilities(
    conn_id='bq_analytics', engine=EngineKind.BIGQUERY, region='us-central1'
)


@sql.replace(
    Table(
        conn_id='bq_analytics',
        table_name='analytics.customer_revenue_federated',
        project='example-analytics',
        location='us-central1',
        db_type='bigquery',
    ),
    sources={
        'customers': Table(
            conn_id='pg_crm', table_name='public.customers', db_type='postgres'
        ),
        'orders': Table(
            conn_id='bq_analytics',
            table_name='analytics.orders',
            project='example-analytics',
            location='us-central1',
            db_type='bigquery',
        ),
    },
    execution_engine=bq_caps,
    authored_dialect='bigquery',
    execution_dialect='bigquery',
    planner_policy=PlannerPolicy(
        movement=MovementMode.FEDERATED_ONLY,
        allow_federation=True,
        allow_staging=False,
    ),
    endpoint_capabilities={'pg_crm': pg_caps, 'bq_analytics': bq_caps},
    federation_mappings=(
        FederationMapping(
            source_conn_id='pg_crm',
            target_conn_id='bq_analytics',
            federation_conn_id='projects/example-analytics/locations/us-central1/connections/cloudsql-crm',
            mechanism=FederationMechanism.BIGQUERY_EXTERNAL_QUERY,
            region='us-central1',
            approved=True,
            source_type=FederationSourceType.CLOUD_SQL_POSTGRES,
        ),
    ),
)
def federated_customer_revenue():
    return """
    SELECT c.customer_id, SUM(o.amount_usd) AS total_revenue_usd
    FROM customers AS c
    INNER JOIN orders AS o ON c.customer_id = o.customer_id
    WHERE c.country = 'BR' AND o.status = 'paid'
    GROUP BY c.customer_id
    """
```

Veja o DAG completo (incluindo AlloyDB com `EngineKind.ALLOYDB` + `FederationSourceType.ALLOYDB_POSTGRES`) em `examples/cross_db_join_revenue_dag.py` e todos os detalhes de contrato, tipos e recuperação na [Referência da API do Planejador](../../reference/planner.md).

### Tabelas Externas BigQuery e Fontes BigLake (`#92`)

Para consultar arquivos Parquet/CSV/JSONL/Avro/ORC no GCS sem executar um
*load job* físico, vincule uma `ExternalTableSpec` temporária Hive-particionada
em `plan_cross_engine_sql` ou `execute_cross_engine_materialization`. O
planejador seleciona execução no próprio BigQuery (`avoids_load_job=True`),
valida `require_partition_filter` pela poda de projeção/predicado e garante
a limpeza idempotente da tabela externa temporária:

```python
from airsql import Table, modes
from airsql.planner import (
    ConnectorCapabilities,
    CrossEnginePlanRequest,
    EngineKind,
    ExternalTableFormat,
    ExternalTableKind,
    ExternalTableSpec,
    HivePartitionMode,
    HivePartitioningConfig,
    MovementMode,
    PlannerPolicy,
    execute_cross_engine_materialization,
    plan_cross_engine_sql,
)

bq_caps = ConnectorCapabilities(
    conn_id='bq_analytics', engine=EngineKind.BIGQUERY, region='us-central1'
)
raw_events = Table(
    conn_id='bq_analytics',
    table_name='analytics.raw_events',
    project='example-analytics',
    location='us-central1',
    db_type='bigquery',
)
daily_events = Table(
    conn_id='bq_analytics',
    table_name='analytics.daily_events',
    project='example-analytics',
    location='us-central1',
    db_type='bigquery',
)
events_ext = ExternalTableSpec(
    name='analytics.raw_events',
    kind=ExternalTableKind.TEMP_EXTERNAL,
    uris=('gs://example-lake/events/*.parquet',),
    source_format=ExternalTableFormat.PARQUET,
    location='us-central1',
    gcs_bucket_region='us-central1',
    hive_partitioning=HivePartitioningConfig(
        source_uri_prefix='gs://example-lake/events/',
        mode=HivePartitionMode.CUSTOM,
        partition_keys=('dt',),
        partition_key_types={'dt': 'DATE'},
        require_partition_filter=True,
    ),
    schema={'event_id': 'INT64', 'user_id': 'INT64', 'dt': 'DATE'},
)

sql_text = "SELECT event_id, user_id FROM raw_events WHERE dt >= DATE '2026-01-01'"
plan = plan_cross_engine_sql(
    CrossEnginePlanRequest(
        sql=sql_text,
        sources={'raw_events': raw_events},
        destination=daily_events,
        execution_engine=bq_caps,
        endpoint_capabilities={'bq_analytics': bq_caps},
        external_tables={'raw_events': events_ext},
        schemas={'raw_events': {'event_id': 'INT64', 'user_id': 'INT64', 'dt': 'DATE'}},
    )
)
assert plan.is_allowed
assert plan.source_bindings[0].external_table_plan.avoids_load_job

# Na execução, a tabela temporária é registrada antes do CREATE e removida ao final:
result = execute_cross_engine_materialization(
    sql=sql_text,
    sources={'raw_events': raw_events},
    destination=daily_events,
    execution_engine=bq_caps,
    mode=modes.Replace(),
    planner_policy=PlannerPolicy(movement=MovementMode.ALLOW),
    endpoint_capabilities={'bq_analytics': bq_caps},
    external_tables={'raw_events': events_ext},
)
```

Para tabelas Iceberg no BigLake, `BIGLAKE_ICEBERG_EXTERNAL` é estritamente
somente leitura (`READ_ONLY_WRITE_TARGET` em qualquer escrita), enquanto
`BIGLAKE_MANAGED_ICEBERG` permite escrita (exceto `READER_SAFE_REPLACE` e
`PARTITION_SWAP`) e gera DDL `CREATE TABLE ... WITH CONNECTION ...`:

```python
from airsql import modes
from airsql.planner import (
    ExternalTableFormat,
    ExternalTableKind,
    ExternalTableRejectionCode,
    ExternalTableSpec,
    build_create_external_table_sql,
    validate_bigquery_external_target,
)

iceberg_ro = ExternalTableSpec(
    name='analytics.iceberg_ext',
    kind=ExternalTableKind.BIGLAKE_ICEBERG_EXTERNAL,
    uris=('gs://example-lake/iceberg/metadata/v1.metadata.json',),
    source_format=ExternalTableFormat.ICEBERG,
    connection_id='projects/example-analytics/locations/us-central1/connections/biglake-gcs',
    location='us-central1',
)
ro_check = validate_bigquery_external_target(iceberg_ro, modes.Append())
assert not ro_check.is_allowed
assert ro_check.rejections[0].code is ExternalTableRejectionCode.READ_ONLY_WRITE_TARGET

iceberg_managed = ExternalTableSpec(
    name='analytics.iceberg_managed',
    kind=ExternalTableKind.BIGLAKE_MANAGED_ICEBERG,
    uris=('gs://example-lake/managed-iceberg/',),
    source_format=ExternalTableFormat.ICEBERG,
    connection_id='projects/example-analytics/locations/us-central1/connections/biglake-gcs',
    location='us-central1',
    schema={'event_id': 'INT64', 'dt': 'DATE'},
    cluster_by=('dt',),
)
assert validate_bigquery_external_target(iceberg_managed, modes.Replace()).is_allowed
ddl = build_create_external_table_sql(iceberg_managed)
```

### Tabelas Estrangeiras do AlloyDB e BigQuery Sync (`#93`)

No AlloyDB, você pode ler tabelas gerenciadas do BigQuery (ou BigLake/Iceberg)
via `bigquery_fdw` fornecendo `FederationMapping(mechanism=FederationMechanism.BIGQUERY_FDW)`
e os metadados da tabela estrangeira em `alloydb_foreign_tables`. O AirSQL
nunca provisiona extensões nem IAM e nunca aceita `file_fdw`, tabelas externas
nativas sobre GCS ou `google_columnar_engine` como mecanismos de federação:

```python
from airsql import Table
from airsql.planner import (
    ConnectorCapabilities,
    CrossEnginePlanRequest,
    EngineKind,
    FederationMapping,
    FederationMechanism,
    FederationSourceType,
    ForeignTableMetadata,
    MovementMode,
    PlannerPolicy,
    RelationKind,
    plan_cross_engine_sql,
)

bq_orders = Table(
    conn_id='bq_src',
    table_name='example-analytics.sales.orders',
    db_type='bigquery',
)
alloydb_summary = Table(
    conn_id='alloydb_app',
    table_name='analytics.order_summary',
    db_type='postgres',
)

fdw_plan = plan_cross_engine_sql(
    CrossEnginePlanRequest(
        sql="SELECT order_id, amount FROM orders WHERE status = 'paid'",
        sources={'orders': bq_orders},
        destination=alloydb_summary,
        execution_engine=ConnectorCapabilities(
            conn_id='alloydb_app', engine=EngineKind.ALLOYDB, region='us-central1'
        ),
        endpoint_capabilities={
            'bq_src': ConnectorCapabilities(
                conn_id='bq_src', engine=EngineKind.BIGQUERY, region='us-central1'
            ),
        },
        planner_policy=PlannerPolicy(movement=MovementMode.FEDERATED_ONLY),
        federation_mappings=(
            FederationMapping(
                source_conn_id='bq_src',
                target_conn_id='alloydb_app',
                federation_conn_id='bq_fdw_srv',
                mechanism=FederationMechanism.BIGQUERY_FDW,
                region='us-central1',
                approved=True,
                source_type=FederationSourceType.BIGQUERY_TABLE,
            ),
        ),
        alloydb_foreign_tables={
            'orders': ForeignTableMetadata(
                foreign_table_name='fdw.bq_orders',
                server_name='bq_fdw_srv',
                extension='bigquery_fdw',
                remote_table='example-analytics.sales.orders',
                remote_relation_kind=RelationKind.MANAGED_TABLE,
                options={
                    'project_id': 'example-analytics',
                    'dataset_id': 'sales',
                    'table': 'orders',
                },
                location='us-central1',
            ),
        },
        schemas={
            'orders': {
                'order_id': 'INT64',
                'status': 'STRING',
                'amount': 'NUMERIC(12, 2)',
            }
        },
    )
)
assert fdw_plan.is_allowed
# fdw_plan.executable_sql reescreve "orders" para fdw.bq_orders
```

A estratégia `alloydb_sync` exige opt-in explícito (`PlannerPolicy(allow_alloydb_sync=True)`)
e é rejeitada em modo *fail-closed* por `evaluate_alloydb_sync_strategy` sempre
que substituição segura para leitores (`#77`, `Replace(reader_safe=True)`) for
exigida, pois remove e recria a tabela de destino antecipadamente:

```python
from airsql import modes
from airsql.planner import (
    AlloyDBSyncRejectionCode,
    ConnectorCapabilities,
    EngineKind,
    PlannerPolicy,
    describe_connection,
    evaluate_alloydb_sync_strategy,
)

bq_caps = describe_connection(
    ConnectorCapabilities(
        conn_id='bq_src', engine=EngineKind.BIGQUERY, region='us-central1'
    ),
    check_provider=False,
)
alloydb_caps = describe_connection(
    ConnectorCapabilities(
        conn_id='alloydb_app', engine=EngineKind.ALLOYDB, region='us-central1'
    ),
    check_provider=False,
)

evaluation = evaluate_alloydb_sync_strategy(
    source_caps=bq_caps,
    target_caps=alloydb_caps,
    write_mode=modes.Replace(reader_safe=True),
    policy=PlannerPolicy(allow_alloydb_sync=True),
)
assert not evaluation.eligible
assert (
    evaluation.rejections[0].code
    is AlloyDBSyncRejectionCode.READER_SAFE_REPLACE_UNSUPPORTED
)
# evaluation.recommended_alternative:
# "bq_to_pg_direct_arrow or bq_to_pg_gcs_staging with Replace(reader_safe=True)"
```

### Federação por Catálogos Trino e DuckDB Local Limitado (`#64`)

Com o extra opcional `airsql[trino]`, você pode federar joins entre fontes
distintas diretamente no Trino declarando `TrinoCatalogMapping` em
`trino_catalogs` — sem movimentação física de dados e sem precisar passar
`execution_dialect` (o planejador mapeia `EngineKind.TRINO` e
`EngineKind.DUCKDB` para `'postgres'` internamente na análise):

```python
from airsql import Table
from airsql.planner import (
    ConnectorCapabilities,
    CrossEnginePlanRequest,
    EngineKind,
    MovementMode,
    PlannerPolicy,
    TrinoCatalogMapping,
    plan_cross_engine_sql,
)

pg_customers = Table(
    conn_id='pg_crm', table_name='public.customers', db_type='postgres'
)
trino_orders = Table(
    conn_id='trino_fed', table_name='iceberg.sales.orders', db_type='trino'
)
trino_caps = ConnectorCapabilities(
    conn_id='trino_fed', engine=EngineKind.TRINO, region='us-central1'
)

plan = plan_cross_engine_sql(
    CrossEnginePlanRequest(
        sql="""
        SELECT c.customer_id, COUNT(*) AS order_count
        FROM customers AS c
        INNER JOIN orders AS o ON c.customer_id = o.customer_id
        WHERE c.country = 'BR'
        GROUP BY c.customer_id
        """,
        sources={'customers': pg_customers, 'orders': trino_orders},
        execution_engine=trino_caps,
        endpoint_capabilities={
            'pg_crm': ConnectorCapabilities(
                conn_id='pg_crm', engine=EngineKind.POSTGRES, region='us-central1'
            ),
            'trino_fed': trino_caps,
        },
        trino_catalogs={
            'customers': TrinoCatalogMapping(
                source_conn_id='pg_crm',
                trino_conn_id='trino_fed',
                catalog='pg_crm',
                schema='public',
                table='customers',
                approved=True,
                read_only=True,
            ),
        },
        planner_policy=PlannerPolicy(
            movement=MovementMode.FEDERATED_ONLY,
            allow_federation=True,
            allow_staging=False,
        ),
    )
).require_allowed()
print(plan.explain())
```

Para leituras analíticas locais limitadas com `airsql[duckdb]`, declare
explicitamente fontes locais aprovadas com `LocalFileSource` e limites de
execução via `DuckDBExecutionPolicy` e `BoundedLocalPolicy`:

```python
from pathlib import Path

from airsql.planner import (
    BoundedLocalPolicy,
    DuckDBExecutionPolicy,
    LocalFileSource,
    MovementMode,
    PlannerPolicy,
    execute_local_duckdb_query,
)

result = execute_local_duckdb_query(
    sql='SELECT customer_id, SUM(amount_usd) AS revenue FROM local_orders GROUP BY 1',
    file_sources={
        'local_orders': LocalFileSource(
            name='local_orders',
            paths=('/data/approved/parquet/orders.parquet',),
            file_format='parquet',
        ),
    },
    duckdb_policy=DuckDBExecutionPolicy(
        allowed_directories=(Path('/data/approved/parquet'),),
        memory_limit_mb=256,
        max_spill_mb=512,
        threads=2,
        available_os_memory_mb=1024,
        max_rows=100_000,
        max_bytes=32 * 1024 * 1024,
    ),
    planner_policy=PlannerPolicy(
        movement=MovementMode.ALLOW,
        bounded_local=BoundedLocalPolicy(
            enabled=True,
            max_rows=100_000,
            max_bytes=32 * 1024 * 1024,
            require_known_estimate=True,
        ),
    ),
    estimated_rows=50_000,
    estimated_bytes=8 * 1024 * 1024,
)
print(result.row_count, result.residual_spill_files)
```

!!! warning "Guardas obrigatórios do DuckDB local limitado (#87)"
    - **Folga de memória do SO:** reserve **+160–270 MiB** acima de
      `memory_limit_mb` (`validate_duckdb_os_headroom` falha fechado abaixo de
      `memory_limit_mb + 160 MiB`).
    - **Lockdown em 3 etapas:** `DuckDBBackend` desativa extensões e aplica
      `SET allowed_directories = ?` → `SET enable_external_access = false` →
      `SET lock_configuration = true`.
    - **Limpeza de spill:** `SpillDirectoryGuard` cria um diretório temporário
      por tentativa e remove arquivos residuais no processo pai em `finally`.
    - **Sem downloads implícitos:** caminhos remotos (`gs://`, `s3://`,
      warehouses) falham fechados com `IMPLICIT_LOCAL_DOWNLOAD_FORBIDDEN`.

#### Resumo da Matriz de Suporte de Modos de Escrita por Destino

| Engine | Modos suportados (`WriteModeKind` + `modes.SCD2`) | Restrições / Rejeições *fail-closed* |
| --- | --- | --- |
| `postgres` | Todos os 9 modos `WriteModeKind` + `scd2` | `write_dataframe` rejeita `modes.SCD2` com `TypeError` |
| `alloydb` | Todos os 9 modos `WriteModeKind` + `scd2` no engine | `alloydb_sync` rejeita `reader_safe_replace` (`#77`); `write_dataframe` rejeita `modes.SCD2` com `TypeError` |
| `bigquery` | `append`, `replace`, `replace_truncate`, `fail_if_exists`, `merge`, `delete_insert`, `execute_ddl`, `scd2` | Rejeita `reader_safe_replace` e `partition_swap`; `write_dataframe` rejeita `modes.SCD2` com `TypeError` |
| `trino` | `append`, `replace`, `replace_truncate`, `fail_if_exists`, `delete_insert`, `execute_ddl` | Rejeita `reader_safe_replace`, `merge`, `partition_swap` e `scd2` (`ValueError`) |
| `duckdb` | Nenhum *(somente leitura)* | Rejeita todos os 9 modos `WriteModeKind` (planejador/backend) e `scd2` em `DuckDBBackend` (`ValueError`) |

Veja mais detalhes em [Engines Locais de Execução: DuckDB vs DataFusion](../../architecture/local-engines.md) e todos os símbolos e contratos completos na [Referência da API do Planejador](../../reference/planner.md).

