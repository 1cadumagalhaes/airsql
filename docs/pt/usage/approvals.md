---
icon: lucide/shield-check
description: "Aprovações Human-in-the-Loop (HITL) opcionais no Airflow 3 para materializações staged de alto risco no AirSQL, com gatilhos ApprovalPolicy, tokens HMAC-SHA256, prévias sanitizadas, RBAC e limpeza de teardown (#73)."
---

# Aprovações HITL

Proteja materializações `Replace` de alto risco com uma etapa **opcional** de aprovação Human-in-the-Loop (HITL) no Airflow 3 antes de promover dados staged para tabelas de produção.

## Sem Aprovações por Padrão

As aprovações são **estritamente opt-in**. Uma instância padrão de `ApprovalPolicy()` possui `is_active == False` e não dispara pausa nem revisão humana:

```python
from airsql.approvals import ApprovalPolicy

default_policy = ApprovalPolicy()
assert default_policy.is_active is False
```

Pipelines existentes com `@sql.replace`, `SQLReplaceOperator` e `execute_staged_replace` continuam executando sem intervenção, a menos que você configure ao menos um gatilho de risco em `ApprovalPolicy`, passe `extra_evaluators` ou forneça um `approval_token` em `StagedValidationConfig`.

Mesmo dentro de um pipeline HITL construído com `build_hitl_materialization_tasks`, se `evaluate_approval_policy` retornar `requires_approval=False`, o `SQLHITLApprovalOperator` retorna `ApprovalDecision.NOT_REQUIRED` imediatamente, sem pausar em Required Actions.

## Pré-requisitos e Compatibilidade HITL com Airflow 3.3.1+

Os fluxos de aprovação HITL exigem:

- **Apache Airflow `>= 3.3.1`** (veja a [Matriz de Compatibilidade](../compatibility.md))
- **`apache-airflow-providers-standard`** (instale via `pip install "apache-airflow[standard]>=3.3.1"`)

O AirSQL importa `airflow.providers.standard.operators.hitl` **de forma preguiçosa** por meio de `load_airflow_hitl_operators()` apenas quando `SQLHITLApprovalOperator` é instanciado:

- Importar `airsql` ou `airsql.approvals` em instalações core mínimas (`extra-core-py312`) nunca carrega `apache-airflow-providers-standard`, `psycopg`, `google-cloud-bigquery`, `pandas` ou `sqlglot`.
- Se `apache-airflow-providers-standard` estiver ausente no momento da instanciação do operador, o AirSQL levanta `HITLUnavailableError` (subclasse de `MissingExtraError`) com instruções exatas de instalação.
- `_build_super_hitl_kwargs` inspeciona as assinaturas `__init__` de `ApprovalOperator` e `HITLOperator` para repassar `response_timeout` (recorrendo a `execution_timeout` em assinaturas anteriores), `fail_on_reject`, `ignore_downstream_trigger_rules`, `assigned_users`, `notifiers` e `defaults`.
- No **Airflow 3.3+**, `HITLOperator.execute` suspende a task no estado `awaiting_input` via `TaskAwaitingInput` sem depender de um triggerer; no **Airflow `< 3.3`**, ele adia a execução via `HITLTrigger`. Em ambos os modos, `execute_complete` retoma assim que um aprovador responde ou o timeout expira.

## Configurando Gatilhos de Risco Opt-In (`ApprovalPolicy`)

Todos os limiares numéricos usam **desigualdades estritas** (`>` para limites superiores, `<` para limites inferiores), evitando falsos positivos exatamente sobre o limite.

| Parâmetro | Tipo e Padrão | Tipo e Código do Gatilho | Regra de Disparo / Comportamento |
| --- | --- | --- | --- |
| `require_on_destructive_schema` | `bool = False` | `DESTRUCTIVE_SCHEMA` (`destructive_schema_change`) | Dispara quando `drops_target=True`, `destructive_changes` não está vazio ou `SchemaDiff` contém `DESTRUCTIVE_SCHEMA_CHANGE_KINDS` (`MISSING_REQUIRED_COLUMN`, `MISSING_NULLABLE_COLUMN`, `TYPE_INCOMPATIBLE`, `NULLABILITY_NARROWED`, `PRECISION_NARROWED`). |
| `max_row_drop_ratio` | `float \| None = None` (`0.0 <= v <= 1.0`) | `ROW_COUNT_DROP` (`row_drop_ratio_exceeded`) | Dispara quando `target_rows > 0` e `(target_rows - candidate_rows) / target_rows > max_row_drop_ratio`. |
| `max_row_drop_count` | `int \| None = None` (`>= 0`) | `ROW_COUNT_DROP` (`row_drop_count_exceeded`) | Dispara quando `(target_rows - candidate_rows) > max_row_drop_count`. |
| `min_candidate_rows` | `int \| None = None` (`>= 0`) | `ROW_COUNT_DROP` (`below_min_candidate_rows`) | Dispara quando `candidate_rows < min_candidate_rows`. |
| `require_on_empty_candidate` | `bool = False` | `EMPTY_CANDIDATE` (`empty_candidate`) | Dispara quando `candidate_rows == 0`. |
| `max_bytes_billed` | `int \| None = None` (`>= 0`) | `COST_THRESHOLD` (`bytes_billed_exceeded`) | Dispara quando `bytes_billed > max_bytes_billed`. |
| `max_estimated_cost_usd` | `float \| None = None` (`>= 0.0`) | `COST_THRESHOLD` (`estimated_cost_exceeded`) | Dispara quando `effective_cost_usd > max_estimated_cost_usd`. |
| `cost_per_tb_usd` | `float = 6.25` (`> 0.0`) | *(Cálculo de custo)* | Calcula `effective_cost_usd = (bytes_billed / 1024**4) * cost_per_tb_usd` quando `estimated_cost_usd` é omitido. |
| `always_require` | `bool = False` | `ALWAYS_REQUIRE` (`always_require`) | Dispara incondicionalmente em toda execução. |
| `approval_ttl_seconds` | `int = 3600` (`> 0`) | *(Validade do token)* | Define `ApprovalToken.expires_at_iso = issued_at + approval_ttl_seconds`. |
| `response_timeout_seconds` | `int \| None = 3600` (`> 0`) | *(Timeout de espera HITL)* | Repassado como `response_timeout` (ou `execution_timeout`) para o `ApprovalOperator` do Airflow. |
| `fail_on_reject` | `bool = False` | *(Tratamento de rejeição)* | Quando `True`, levanta `HITLRejectException` na task de aprovação; quando `False`, retorna `ApprovalOutcome(decision='rejected')` para que `promote` falhe de forma fechada com `ApprovalRejectedError` e a limpeza de teardown execute normalmente. |
| `timeout_action` | `'fail' \| 'reject' = 'fail'` | *(Tratamento de timeout)* | `'fail'` falha de forma fechada no timeout; `'reject'` define `defaults=['Reject']`. **Aprovação automática no timeout é proibida** (`defaults=['Approve']` levanta `ApprovalConfigurationError`). |
| `require_hmac` | `bool = False` | *(Autenticação de token)* | Exige uma chave secreta HMAC-SHA256 não vazia ao emitir e verificar o `ApprovalToken`. |
| `require_run_binding` | `bool = True` | *(Isolamento de execução)* | Vincula o `ApprovalToken` a `RunFreshnessIdentity` (`dag_id`, `run_id`, `task_id`, `map_index`, `logical_date`, intervalo, `source_freshness`). |
| `require_expiry` | `bool = True` | *(Proteção contra replay)* | Exige `expires_at_iso` e rejeita tokens expirados durante a revalidação antes da promoção. |

### Regras de Risco Customizadas (`extra_evaluators`)

Passe `extra_evaluators` para `evaluate_approval_policy`, `prepare_staged_materialization`, `SQLStagedPrepareOperator`, `SQLStagedPromoteOperator` ou `build_hitl_materialization_tasks` para avaliar regras específicas do seu domínio sobre `MaterializationRiskSignals`:

```python
from airsql.approvals import (
    ApprovalTrigger,
    ApprovalTriggerKind,
    MaterializationRiskSignals,
)


def require_review_on_weekend(
    signals: MaterializationRiskSignals,
) -> ApprovalTrigger | None:
    if signals.metadata.get('is_weekend'):
        return ApprovalTrigger(
            kind=ApprovalTriggerKind.CUSTOM_RULE,
            code='weekend_deploy_window',
            message='Substituições em tabelas de produção nos fins de semana exigem aprovação.',
        )
    return None
```

## Início Rápido com `build_hitl_materialization_tasks`

`build_hitl_materialization_tasks` cria e conecta um subgrafo de quatro tasks dentro de uma `DAG` ou `TaskGroup`:

1. `orders_prepare` (`SQLStagedPrepareOperator`)
2. `orders_approve` (`SQLHITLApprovalOperator`)
3. `orders_promote` (`SQLStagedPromoteOperator`)
4. `orders_cleanup` (`SQLStagedCleanupOperator`, conectado via `as_teardown(setups=prepare)`)

Veja [`examples/hitl_approval_dag.py`](https://github.com/1cadumagalhaes/airsql/blob/main/examples/hitl_approval_dag.py) para o exemplo completo e independente:

```python
from datetime import UTC, datetime

from airflow.sdk import DAG, TaskGroup

from airsql import Table
from airsql.approvals import ApprovalPolicy, build_hitl_materialization_tasks
from airsql.modes import Replace

ORDERS_TARGET = Table(
    conn_id='analytics_pg',
    table_name='analytics.orders',
    db_type='postgres',
)

APPROVAL_POLICY = ApprovalPolicy(
    require_on_destructive_schema=True,
    max_row_drop_ratio=0.2,
    max_bytes_billed=10 * 1024**3,
    approval_ttl_seconds=3600,
    response_timeout_seconds=3600,
    timeout_action='fail',
    require_hmac=True,
    require_run_binding=True,
)

with (
    DAG(
        dag_id='hitl_approval_materialization_example',
        schedule='@daily',
        start_date=datetime(2026, 1, 1, tzinfo=UTC),
        catchup=False,
        tags=['airsql', 'hitl', 'approvals', 'example'],
    ) as dag,
    TaskGroup('orders_hitl') as orders_group,
):
    orders_hitl = build_hitl_materialization_tasks(
        task_id_prefix='orders',
        sql="""
        SELECT
            order_id,
            customer_id,
            status,
            total_amount_cents,
            updated_at
        FROM raw.orders
        WHERE updated_at >= '{{ data_interval_start.isoformat() }}'
        """.strip(),
        target=ORDERS_TARGET,
        mode=Replace(),
        policy=APPROVAL_POLICY,
        staging_schema='airsql_staging',
        secret_key_env='AIRSQL_APPROVAL_HMAC_KEY',
        assigned_users=[{'id': 'data-lead', 'name': 'Data Engineering Lead'}],
        dag=dag,
        task_group=orders_group,
    )
```

## Integrando com `StagedValidationConfig` e `execute_staged_replace`

Se você orquestra `execute_staged_replace` diretamente (por exemplo, dentro de um operador customizado ou task Python após uma etapa de aprovação), extraia o token verificado com `approval_token_from_hitl_outcome` e construa um `StagedValidationConfig` via `build_staged_validation_config_for_approval`:

```python
from airsql import modes
from airsql.approvals import (
    approval_token_from_hitl_outcome,
    build_staged_validation_config_for_approval,
    resolve_approval_secret_key,
)
from airsql.staging import execute_staged_replace

token = approval_token_from_hitl_outcome(hitl_outcome)
secret_key = resolve_approval_secret_key(
    secret_key_env='AIRSQL_APPROVAL_HMAC_KEY',
    require_hmac=True,
)
validation_cfg = build_staged_validation_config_for_approval(
    envelope,
    approval_token=token,
    secret_key=secret_key,
    require_run_binding=True,
    staging_schema='airsql_staging',
)

result = execute_staged_replace(
    src_backend=dst_backend,
    dst_backend=dst_backend,
    sql=rendered_sql,
    target=target_table,
    mode=modes.Replace(),
    config=validation_cfg,
    context=context,
)
```

`approval_token_from_hitl_outcome` falha de forma fechada sempre que o token está ausente ou não foi aprovado:

- `ApprovalDecision.REJECTED` levanta `ApprovalRejectedError`
- `ApprovalDecision.TIMED_OUT` levanta `ApprovalTimeoutError`
- `ApprovalDecision.NOT_REQUIRED` (ou `token` ausente) levanta `ApprovalRequiredError`

## Gerenciamento da Chave Secreta HMAC-SHA256

Quando `require_hmac=True`, `resolve_approval_secret_key` autentica `ApprovalToken.token_id` com HMAC-SHA256 entre `SQLHITLApprovalOperator` (emissão) e `SQLStagedPromoteOperator` (verificação):

- **Variável de ambiente (`secret_key_env`):** Armazene a chave no Kubernetes Secrets, AWS Secrets Manager ou GCP Secret Manager e injete-a como `AIRSQL_APPROVAL_HMAC_KEY` nos pods dos workers do Airflow.
- **Provider preguiçoso (`secret_key_provider`):** Passe um callable sem argumentos que retorne `bytes | str | None` para buscar a chave dinamicamente em um vault ou cliente de segredos durante a execução da task (nunca no parsing da DAG).
- **Nunca fixe chaves no código das DAGs ou no XCom:** Os bytes do segredo nunca são serializados em `StagedApprovalEnvelope`, `RedactedApprovalPlan`, `ApprovalOutcome` nem nos XComs do Airflow. Apenas o digest HMAC derivado `token_id` trafega no XCom.

> **Por que `require_hmac=True` é importante:** Sem `secret_key`, `ApprovalToken.token_id` é apenas um checksum de integridade sem chave. Habilitar `require_hmac=True` garante que um ator com acesso de leitura/gravação ao banco de metadados/XCom do Airflow não possa forjar um token aprovado sem possuir o segredo de assinatura no worker.

## Prévia Sanitizada do Plano na UI de Required Actions

Antes de pausar, o `SQLHITLApprovalOperator` monta o prompt de revisão a partir de `envelope.redacted_plan.render_subject()` e `envelope.redacted_plan.render_markdown()` (`render_approval_markdown`). Os revisores na UI **Required Actions** do Airflow visualizam:

- **Tabela de destino e candidata:** `target_table`, `candidate_table`, `dialect` e `strategy`
- **Digest do plano:** `v<fingerprint_version>:<prefixo de 16 caracteres do plan_digest>`
- **Deltas de linhas e custo:** `target_rows`, `candidate_rows`, `row_drop_ratio`, `bytes_billed` e `estimated_cost_usd`
- **Expiração:** `expires_at_iso` (ISO-8601 UTC)
- **Regras disparadas e alterações de schema:** cada `ApprovalTrigger` (`kind`, `code`, `message`) e quaisquer diffs de `DESTRUCTIVE_SCHEMA_CHANGE_KINDS`
- **Prévia SQL sanitizada:** SQL truncado (`1500` caracteres por padrão) e sanitizado

Todas as prévias de SQL, parâmetros de consulta (`SensitiveParameterPolicy.REDACT`), mensagens de erro e metadados são automaticamente limpos via `_scrub_text` (`redact_secret_text` + `redact_secrets`) e `_SENSITIVE_KEY_MARKERS` (`password`, `passwd`, `pwd`, `passphrase`, `secret`, `token`, `privatekey`, `keyfile`, `credential`, `authorization`, `apikey`, `accesskey`, `authheader`, `cookie`, `dsn`, `connuri`, `serviceaccount`). URIs de banco de dados, tokens bearer, senhas e chaves PEM nunca aparecem no XCom nem na UI de Required Actions.

## Limpeza Segura de Staging em Caso de Rejeição, Timeout ou Falha

### Por Que Tabelas Persistentes `_airsql_stg_*` São Usadas

O AirSQL fecha todas as conexões e transações de banco imediatamente após `prepare_staged_materialization` concluir, para que nenhuma sessão ou lock fique aberto aguardando horas por uma decisão humana. Como tabelas `TEMP TABLE` de sessão no PostgreSQL desaparecem quando a sessão fecha, a etapa de preparação HITL chama `build_candidate_table(..., persistent=True)` para criar uma tabela de staging não associada à sessão com prefixo `_airsql_stg_`:

- **PostgreSQL:** criada em `staging_schema` (recomendado) ou no schema de destino como `<schema>._airsql_stg_<slug>_<token>` com `temporary=False`.
- **BigQuery:** criada em `staging_dataset` (recomendado) ou no dataset de destino como `<project>.<dataset>._airsql_stg_<slug>_<token>`.

### Operador de Teardown e Guarda `is_staging_candidate_table`

`build_hitl_materialization_tasks` conecta `SQLStagedCleanupOperator` com `TriggerRule.ALL_DONE` e `as_teardown(setups=prepare)`:

- Sempre que `approve` ou `promote` rejeita, expira por timeout ou falha, `cleanup` executa automaticamente e remove a tabela candidata staged.
- Antes de chamar `dst_backend.drop_table(candidate)`, `cleanup_staged_candidate` verifica `is_staging_candidate_table(candidate, target)`. Se o nome não qualificado não começar com `_airsql_stg_` ou resolver para `target`, o AirSQL **recusa o drop** (`ValueError`).
- Tabelas ausentes (`NotFound`, `UndefinedTable`, SQLSTATE `42P01`) são tratadas como já limpas (`True`).

### SQL Manual ou Agendado para Limpeza de Órfãs

Se um worker do Airflow sofrer crash no meio da execução (por exemplo, `SIGKILL` / OOM) antes de o teardown rodar, limpe tabelas de staging expiradas no seu schema/dataset de staging dedicado usando consultas filtradas por idade:

=== "PostgreSQL"

    ```sql
    -- Inspecionar tabelas de staging remanescentes em airsql_staging
    SELECT schemaname, tablename
    FROM pg_tables
    WHERE schemaname = 'airsql_staging'
      AND tablename LIKE '\_airsql\_stg\_%' ESCAPE '\';

    -- Remover tabela de staging verificada após o TTL máximo de aprovação
    DROP TABLE IF EXISTS airsql_staging._airsql_stg_orders_<token>;
    ```

=== "BigQuery"

    ```sql
    -- Inspecionar tabelas de staging do AirSQL com mais de 24 horas em airsql_staging
    SELECT table_catalog, table_schema, table_name, creation_time
    FROM `my_project.airsql_staging.INFORMATION_SCHEMA.TABLES`
    WHERE STARTS_WITH(table_name, '_airsql_stg_')
      AND creation_time < TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 24 HOUR);

    -- Remover tabela órfã verificada
    DROP TABLE IF EXISTS `my_project.airsql_staging._airsql_stg_orders_<token>`;
    ```

## Permissões e RBAC Necessários no Airflow 3 para Aprovadores HITL

Siga o princípio do menor privilégio e a segregação de funções ao configurar papéis de RBAC / auth manager do Airflow 3 para revisores humanos.

### Permissões Mínimas para Aprovadores

| Recurso do Airflow | Ação(ões) Necessária(s) | Finalidade | Explicitamente Negado / Desnecessário |
| --- | --- | --- | --- |
| `HITLDetail` / Required Actions | `can_read`, `can_edit` | Visualizar detalhes pendentes de aprovação e enviar `Approve` ou `Reject`. | Admin / mutação em massa de estado |
| `DAGs` | `can_read` | Visualizar contexto da DAG e grafo de tasks na UI. | `can_edit`, `can_create`, `can_delete` |
| `Task Instances` | `can_read` | Visualizar status da task e link de logs. | `can_edit`, `can_create`, `can_delete` |
| `DAG Runs` | `can_read` *(opcional)* | Inspecionar `logical_date` / intervalo da execução. | `can_create`, `can_edit` (sem trigger/clear manual) |
| `Connections` e `Variables` | **Nenhuma** | Aprovadores nunca precisam de credenciais do warehouse ou variáveis de runtime. | `can_read`, `can_edit`, `can_create`, `can_delete` |
| `XComs` | **Nenhuma** *(a UI renderiza o corpo HITL diretamente)* | Impede leitura ou adulteração dos payloads brutos de XCom. | `can_edit`, `can_create`, `can_delete` |

### Restringindo Aprovadores com `assigned_users`

Passe `assigned_users` para `build_hitl_materialization_tasks` ou `SQLHITLApprovalOperator` para que o Airflow restrinja as respostas em Required Actions aos revisores designados:

```python
assigned_users = [
    {'id': 'data-lead', 'name': 'Data Engineering Lead'},
]
```

### Segregação de Funções

| Papel | Responsabilidades | Segredos / Privilégios Mantidos |
| --- | --- | --- |
| **Autor da DAG** | Define SQL, limiares de `ApprovalPolicy`, `staging_schema` e `assigned_users` no Git. | Apenas acesso de escrita no repositório; sem credenciais de produção nem valores do segredo HMAC no código. |
| **Aprovador HITL** | Revisa o plano Markdown sanitizado na UI de Required Actions e escolhe `Approve` ou `Reject`. | Apenas permissão de resposta em `HITLDetail`; não pode alterar SQL da DAG, `Connections`, `Variables` ou XComs. |
| **Service Account do Worker do Airflow** | Executa `prepare`, emite/verifica `ApprovalToken` e executa `promote` / `cleanup`. | Credenciais de escrita no warehouse + segredo `AIRSQL_APPROVAL_HMAC_KEY` no ambiente (nunca exposto no XCom, logs ou UI). |

## Veja Também

- [Arquitetura de Aprovações HITL](../architecture/hitl-approvals.md) — Ciclo de vida em 4 estágios sem transação aberta, vinculação criptográfica de plano/run/HMAC, supressão de Assets/OpenLineage e modelo de ameaças
- [`examples/hitl_approval_dag.py`](https://github.com/1cadumagalhaes/airsql/blob/main/examples/hitl_approval_dag.py) — Exemplo completo e independente de DAG no Airflow 3
- [Matriz de Compatibilidade](../compatibility.md) — Versões verificadas de Airflow 3.3.1+ e providers
