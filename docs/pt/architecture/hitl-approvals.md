---
icon: lucide/shield-alert
description: "Ciclo de vida HITL em 4 estágios sem transação aberta, isolamento de staging persistente, vinculação criptográfica de plano/run/HMAC e garantias fail-closed de Assets e OpenLineage (#73)."
---

# Arquitetura de Aprovações HITL

O subsistema opcional de aprovação Human-in-the-Loop (HITL) do AirSQL (`src/airsql/approvals.py`) separa a **materialização da candidata** da **promoção para produção** por meio de um fluxo em quatro estágios seguro para pausas e sem transações abertas.

## Ciclo de Vida em 4 Estágios Sem Transação Aberta

```mermaid
flowchart LR
    prepare["1. Prepare (SQLStagedPrepareOperator)"] --> approve["2. HITL Approve (AWAITING_INPUT)"]
    approve --> promote["3. Revalidate & Promote (SQLStagedPromoteOperator)"]
    approve --> cleanup["4. Teardown Cleanup (SQLStagedCleanupOperator)"]
    promote --> cleanup
```

Como aprovações humanas podem levar minutos ou horas, o AirSQL **nunca mantém uma conexão de banco, sessão ou lock de transação aberto durante a pausa HITL**:

1. **Estágio 1 — Prepare (`prepare_staged_materialization` / `SQLStagedPrepareOperator`):**
   - Captura `target_snapshot_before` e sonda a contagem de linhas e o schema da tabela de destino.
   - Materializa a consulta SQL em uma tabela candidata **persistente** `_airsql_stg_*` e executa `pre_publish_checks` (removendo a candidata se um check falhar e `cleanup_on_failure=True`).
   - Avalia `ApprovalPolicy` + `extra_evaluators` sobre `MaterializationRiskSignals`, calcula o `ExecutionPlanFingerprint` de 7 componentes, constrói `RedactedApprovalPlan` e fecha todas as conexões com o banco antes de retornar um `StagedApprovalEnvelope` seguro para JSON e livre de segredos via XCom.
2. **Estágio 2 — HITL Approve (`SQLHITLApprovalOperator`):**
   - Se `envelope.requires_approval` for `False`, retorna `ApprovalOutcome(decision='not_required')` imediatamente sem pausar.
   - Caso contrário, preenche `subject` e `body` a partir de `envelope.redacted_plan` e delega ao `ApprovalOperator` nativo do Airflow 3, suspendendo em `awaiting_input` (`TaskAwaitingInput` no Airflow 3.3+) com **zero conexões de banco abertas**.
   - Em `Approve`, `execute_complete` resolve a chave HMAC (nunca armazenada no XCom), vincula `RunFreshnessIdentity` ao `task_id` da task `promote` downstream e emite um `ApprovalToken`. Em `Reject` ou timeout, nenhum token é emitido.
3. **Estágio 3 — Revalidate & Promote (`revalidate_before_promotion` + `promote_staged_materialization` / `SQLStagedPromoteOperator`):**
   - Abre uma nova operação curta de banco apenas após a aprovação chegar.
   - Ressonda o snapshot ao vivo do destino, contagens de linhas e schemas, recalcula o `ExecutionPlanFingerprint` ao vivo e rejeita qualquer desvio (`StaleApprovalError` / `STALE_PLAN`).
   - Reavalia a `ApprovalPolicy` confiável do lado do operador (impedindo adulteração de XCom) e verifica o `ApprovalToken` (assinatura HMAC-SHA256, expiração, `RunFreshnessIdentity`, versão e digest do plano) antes de executar `_promote_candidate`.
4. **Estágio 4 — Teardown Cleanup (`cleanup_staged_candidate` / `SQLStagedCleanupOperator`):**
   - Conectado com `TriggerRule.ALL_DONE` e `as_teardown(setups=prepare)` para que qualquer rejeição, timeout, recusa por plano obsoleto ou erro de promoção remova a candidata persistente de staging de forma idempotente.

## Staging Persistente vs Tabelas Temporárias de Sessão

| Aspecto | `execute_staged_replace` padrão | `prepare_staged_materialization` HITL |
| --- | --- | --- |
| Construtor da candidata | `build_candidate_table(..., persistent=False)` | `build_candidate_table(..., persistent=True)` |
| Tipo de tabela no PostgreSQL | `TEMP TABLE` de sessão (`temporary=True`) salvo se `swap` ou `staging_schema` estiver definido | Tabela persistente fora de sessão (`temporary=False`) em `staging_schema` ou no schema de destino |
| Tipo de tabela no BigQuery | `_airsql_stg_<slug>_<token>` em `staging_dataset` ou no dataset de destino | `_airsql_stg_<slug>_<token>` em `staging_dataset` ou no dataset de destino |
| Tempo de vida da conexão | Sessão única cobrindo materialização + checks + promoção | Fechada completamente após o Estágio 1; reaberta apenas no Estágio 3 |
| Guarda de limpeza | `is_staging_candidate_table` + `cleanup_on_failure` | `is_staging_candidate_table` + teardown `SQLStagedCleanupOperator` |

Por que tabelas temporárias de sessão não atravessam uma fronteira HITL:

- Objetos `TEMP TABLE` do PostgreSQL são vinculados ao processo/sessão de backend que os criou e são descartados automaticamente quando o worker fecha a conexão ao fim de `SQLStagedPrepareOperator.execute`.
- Definir `persistent=True` coloca `<schema>._airsql_stg_<slug>_<token>` em `staging_schema` (PostgreSQL) ou `<project>.<dataset>._airsql_stg_<slug>_<token>` em `staging_dataset` (BigQuery), isolando os dados candidatos não promovidos das tabelas de produção enquanto permite que o Estágio 3 (`promote`) e o Estágio 4 (`cleanup`) executem em processos de worker do Airflow completamente separados.
- `cleanup_staged_candidate` recusa (`ValueError`) o drop de qualquer tabela a menos que `is_staging_candidate_table(candidate, target)` confirme que o nome não qualificado começa com `_airsql_stg_` e não resolve para `target`.

## Vinculação Criptográfica de Plano e Revalidação Pré-Promoção

### Os 7 Componentes de `ExecutionPlanFingerprint`

`compute_staged_materialization_fingerprint` constrói um `ExecutionPlanSpec` (`airsql.execution_plan_fingerprint.v1`, SHA-256) cobrindo todos os sete componentes canônicos em `src/airsql/planner/fingerprint.py`:

| Componente (`PlanComponent`) | Estado Incluído | Adulteração / Desvio Protegido |
| --- | --- | --- |
| `sql` | Instrução SQL normalizada por dialeto + `parameters` sanitizados/canonicalizados segundo `SensitiveParameterPolicy` | Alterações no texto da consulta ou parâmetros entre preparo e promoção |
| `bindings` | `target`, `target_conn_id`, `candidate`, `candidate_conn_id`, `source_conn` | Redirecionamento da promoção para outra tabela ou conexão |
| `schema` | `target_schema`, `candidate_schema` e `schema_contract` serializados | DDL concorrente ou desvio de contrato de schema durante a revisão |
| `policy` | `ApprovalPolicy.to_dict()` | Afrouxamento de limiares ou desabilitação de `require_hmac` / `require_run_binding` |
| `engine` | `dialect`, `strategy` e `routing_decision` | Mudança de estratégia de publicação (`in_place`, `swap`, `create`, `bigquery_atomic`) ou engine de execução |
| `write_mode` | `modes.Replace` (`truncate`, `reader_safe`, `writer_lock`, `allow_empty_snapshot`) | Alteração da semântica de `Replace` em trânsito |
| `artifacts` | `candidate_table`, `target_snapshot_before`, `target_rows`, `staged_rows`, `matched_cols`, `bytes_processed` | Gravações concorrentes mutando a tabela de destino (`oid`/snapshot/contagem de linhas) ou a candidata de staging durante a espera por aprovação |

### Vinculação com `RunFreshnessIdentity`

Ao emitir um token de aprovação em `SQLHITLApprovalOperator._handle_approve_event`, o AirSQL define `expected_task_id = self._airsql_promote_task_id or self.task_id` (`build_hitl_materialization_tasks` conecta `approve._airsql_promote_task_id = promote.task_id`) e vincula:

- `dag_id`
- `run_id`
- `task_id` (`promote.task_id`)
- `map_index`
- `logical_date`
- `data_interval_start` e `data_interval_end`
- `source_freshness`

`try_number` é **intencionalmente excluído** de `RunFreshnessIdentity` para que retentativas transitórias de worker no `SQLStagedPromoteOperator` permaneçam idempotentes dentro da mesma instância de task e janela de TTL, enquanto o replay de um token entre DAG runs, índices mapeados ou snapshots de origem mais recentes falha de forma fechada.

### Assinatura HMAC-SHA256 e Imposição da Política Confiável

1. **Criação do token (`create_approval_token` / `issue_hitl_approval_token`):** Calcula `token_id` sobre o payload separado por domínio (`airsql:approval_token:v1`) usando HMAC-SHA256 quando `secret_key` é fornecido, e impõe `expires_at = issued_at + approval_ttl_seconds`.
2. **Política confiável do operador:** `SQLStagedPromoteOperator` passa sua própria `self.policy` configurada na DAG (recorrendo a `envelope.policy` apenas quando `self.policy is None`). Mesmo que um atacante modifique `assessment.requires_approval` ou `policy` dentro do XCom, `revalidate_before_promotion` recalcula `live_assessment` usando a `policy` confiável do operador e impõe `require_hmac`, `require_run_binding=True` e `require_expiry=True`.
3. **Verificação em tempo constante (`verify_approval_token` / `verify_staged_approval`):** Compara `token_id` via `hmac.compare_digest` e retorna um `ApprovalVerification` validado por `.require_valid()`.

### Matriz de Status e Recusa Fail-Closed

| Status / Exceção | Condição de Disparo | Efeito |
| --- | --- | --- |
| `ApprovalStatus.VALID` | Assinatura, timestamps, identidade da execução, versão e todos os 7 componentes do plano coincidem | A promoção prossegue |
| `ApprovalStatus.STALE_PLAN` (`StaleApprovalError`) | `ExecutionPlanFingerprint` ao vivo difere de `envelope.plan_fingerprint` ou `token.plan_digest` (ex.: gravação concorrente na tabela de destino, desvio de SQL/schema/linhas) | Promoção abortada antes da gravação; teardown remove a tabela de staging |
| `ApprovalStatus.VERSION_MISMATCH` (`StaleApprovalError`) | `token.fingerprint_version != current_plan.fingerprint_version` | Promoção abortada |
| `ApprovalStatus.EXPIRED` (`StaleApprovalError`) | `now_dt >= expires_dt` | Promoção abortada |
| `ApprovalStatus.RUN_MISMATCH` (`StaleApprovalError`) | `dag_id`, `run_id`, `task_id` divergentes ou `run_identity` ausente com `require_run_binding=True` | Promoção abortada |
| `ApprovalStatus.MAP_INDEX_MISMATCH` (`StaleApprovalError`) | `token.run_identity.map_index != current_run.map_index` | Promoção abortada |
| `ApprovalStatus.FRESHNESS_MISMATCH` (`StaleApprovalError`) | `logical_date`, `data_interval_start/end` ou `source_freshness` alterados | Promoção abortada |
| `ApprovalStatus.INVALID_TOKEN` (`StaleApprovalError`) | Token malformado, `token_id` HMAC inválido, `issued_at` no futuro, `expires_at` inválido ou ausente com `require_expiry=True` | Promoção abortada |
| `ApprovalRejectedError` | Aprovador humano escolheu `Reject` (ou `timeout_action='reject'` expirou) | Promoção abortada; teardown limpa a candidata |
| `ApprovalTimeoutError` | Aprovação expirou por timeout (`ApprovalDecision.TIMED_OUT` ou `HITLTimeoutError`) | Promoção abortada; teardown limpa a candidata |
| `ApprovalRequiredError` | Aprovação exigida pela política, mas o resultado/token está ausente ou em `NOT_REQUIRED` | Promoção abortada |

## Garantias de Supressão de Assets e OpenLineage

DAGs downstream acionadas por Assets e consumidores OpenLineage **nunca** devem enxergar uma atualização na tabela de destino quando a execução apenas materializou uma tabela de staging, está aguardando aprovação humana ou foi rejeitada/expirou:

- **`SQLStagedPrepareOperator`, `SQLHITLApprovalOperator`, `SQLStagedCleanupOperator`:** Removem explicitamente qualquer argumento `outlets` e passam `outlets=[]` para `BaseOperator`.
- **`SQLStagedPromoteOperator`:**
  - Registra `auto_outlets = [target.as_asset()]` via `init_auto_outlets` (a menos que `outlets` explícitos tenham sido fornecidos).
  - No início de `execute()`, define `self._promoted_successfully = False` e chama `suppress_auto_outlets(self, target_assets)` para que o Airflow **não** emita eventos de Asset caso a revalidação ou a promoção falhe.
  - Só chama `publish_write_metrics(..., target_assets=target_assets)` após `result.promoted` ser `True`.
- **Bloqueio de facetas OpenLineage:**
  - `get_openlineage_facets_on_start()` retorna `None` incondicionalmente.
  - `get_openlineage_facets_on_complete()` retorna `None` a menos que `self._promoted_successfully is True`, caso em que emite `build_openlineage_facets(inputs=(), outputs=(self.target.as_asset(),))`.

## Compatibilidade HITL com Airflow 3.3.1+ e Carregamento Preguiçoso

`src/airsql/approvals.py` evita importar `airflow.providers.standard.operators.hitl` no carregamento do módulo para que `extra-core-py312` e o parsing de DAGs sem `apache-airflow-providers-standard` permaneçam livres de dependências opcionais:

- **`_LazyHITLMeta` e `_get_hitl_subclass`:** `SQLHITLApprovalOperator` usa a metaclasse `_LazyHITLMeta`. Ao ser chamado (`__call__`), ele invoca `load_airflow_hitl_operators()`, constrói e coloca em cache dinamicamente uma subclasse real `(ops.approval_operator, _SQLHITLApprovalMixin)` chamada `SQLHITLApprovalOperator` e preserva verificações `isinstance`/`issubclass` contra `_SQLHITLApprovalMixin`.
- **`HITLUnavailableError(MissingExtraError)`:** Levantado se `airflow.providers.standard.operators.hitl` ou `HITLRejectException`/`HITLTimeoutError` não puderem ser importados.
- **Introspecção de assinatura (`inspect.signature`):** `_supported_init_params` inspeciona `ApprovalOperator.__init__` e `HITLOperator.__init__` entre versões do provider:
  - Mapeia `policy.response_timeout_seconds` / `response_timeout` para `response_timeout` quando suportado, ou `execution_timeout` caso contrário.
  - Repassa `fail_on_reject`, `ignore_downstream_trigger_rules`, `assigned_users`, `notifiers` e `defaults=['Reject']` (quando `timeout_action == 'reject'`) apenas quando aceitos pela assinatura do provider instalado.
- **`TaskAwaitingInput` vs `HITLTrigger`:** No Airflow 3.3+, o `HITLOperator.execute` nativo sinaliza `TaskAwaitingInput` para entrar em `awaiting_input` sem exigir um processo triggerer; em combinações `< 3.3`, ele adia a execução via `HITLTrigger`. O `_SQLHITLApprovalMixin.execute_complete` do AirSQL trata ambos de forma idêntica.

## Limpeza Segura de Staging e Modelo de Ameaças RBAC

| Ameaça / Modo de Falha | Mitigação no AirSQL |
| --- | --- |
| **Aprovador edita SQL da DAG ou contorna limiares** | Segregação de funções: aprovadores possuem apenas leitura/resposta em `HITLDetail` + leitura de `DAG`/`TaskInstance`; o código da DAG fica em Git versionado. |
| **Vazamento de segredo no XCom para aprovadores ou logs** | `RedactedApprovalPlan`, `StagedApprovalEnvelope`, `ApprovalOutcome` e mensagens de erro sanitizam URIs, credenciais, tokens e blocos PEM via `_scrub_text` e `_SENSITIVE_KEY_MARKERS`; `secret_key` nunca entra no XCom. |
| **Adulteração do XCom para pular aprovação ou forjar token** | `SQLStagedPromoteOperator` impõe sua própria `self.policy` confiável e valida `ApprovalToken.token_id` com HMAC-SHA256 no worker (`require_hmac=True`). |
| **Aprovação automática em timeout** | Proibida por `_validate_hitl_init_kwargs` (`ApprovalConfigurationError` se `defaults` contiver `'Approve'`); `ApprovalPolicy.timeout_action` permite apenas `'fail'` ou `'reject'`. |
| **Mutação concorrente da tabela de destino durante espera humana** | `revalidate_before_promotion` ressonda o snapshot ao vivo do destino, contagem de linhas e schema, rejeitando desvios com `StaleApprovalError` (`STALE_PLAN`). |
| **`DROP TABLE` acidental em tabela de produção na limpeza** | `cleanup_staged_candidate` impõe `is_staging_candidate_table(candidate, target)` (prefixo `_airsql_stg_` + checagem de não-destino) antes do drop. |
| **Crash do worker (`SIGKILL`/OOM) deixando tabelas órfãs de staging** | Isole tabelas de staging em `staging_schema` / `staging_dataset` e agende limpeza periódica filtrada por idade para tabelas `_airsql_stg_%` mais antigas que `approval_ttl_seconds`. |

## Páginas Relacionadas

- [Guia de Uso de Aprovações HITL](../usage/approvals.md) — Configuração, tabela de `ApprovalPolicy`, gerenciamento de chaves HMAC, permissões RBAC e início rápido
- [`examples/hitl_approval_dag.py`](https://github.com/1cadumagalhaes/airsql/blob/main/examples/hitl_approval_dag.py) — Exemplo independente de DAG no Airflow 3
- [Matriz de Compatibilidade](../compatibility.md) — Versões suportadas de Airflow e providers
