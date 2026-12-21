---
icon: lucide/shield-alert
description: "Zero-open-transaction 4-stage HITL approval lifecycle, persistent staging isolation, cryptographic plan/run/HMAC token binding, and fail-closed Asset/OpenLineage guarantees (#73)."
---

# HITL Approval Architecture

AirSQL's optional Human-in-the-Loop (HITL) approval subsystem (`src/airsql/approvals.py`) separates **candidate materialization** from **production promotion** across a pause-safe, zero-open-transaction four-stage workflow.

## Zero-Open-Transaction 4-Stage Lifecycle

```mermaid
flowchart LR
    prepare["1. Prepare (SQLStagedPrepareOperator)"] --> approve["2. HITL Approve (AWAITING_INPUT)"]
    approve --> promote["3. Revalidate & Promote (SQLStagedPromoteOperator)"]
    approve --> cleanup["4. Teardown Cleanup (SQLStagedCleanupOperator)"]
    promote --> cleanup
```

Because human approvals can wait minutes or hours, AirSQL **never holds an open database connection, session, or transaction lock across the HITL pause**:

1. **Stage 1 — Prepare (`prepare_staged_materialization` / `SQLStagedPrepareOperator`):**
   - Captures `target_snapshot_before` and probes target row count and schema.
   - Materializes the SQL query into a **persistent** `_airsql_stg_*` candidate table and runs `pre_publish_checks` (cleaning up the candidate if a check fails and `cleanup_on_failure=True`).
   - Evaluates `ApprovalPolicy` + `extra_evaluators` against `MaterializationRiskSignals`, computes the 7-component `ExecutionPlanFingerprint`, builds `RedactedApprovalPlan`, and closes all database connections before returning a JSON-safe, secret-free `StagedApprovalEnvelope` via XCom.
2. **Stage 2 — HITL Approve (`SQLHITLApprovalOperator`):**
   - If `envelope.requires_approval` is `False`, returns `ApprovalOutcome(decision='not_required')` immediately without pausing.
   - Otherwise populates `subject` and `body` from `envelope.redacted_plan` and delegates to Airflow 3's native `ApprovalOperator`, suspending in `awaiting_input` (`TaskAwaitingInput` on Airflow 3.3+) with **zero open DB connections**.
   - On `Approve`, `execute_complete` resolves the HMAC key (never stored in XCom), binds `RunFreshnessIdentity` to the downstream `promote` task ID, and mints an `ApprovalToken`. On `Reject` or timeout, no token is ever minted.
3. **Stage 3 — Revalidate & Promote (`revalidate_before_promotion` + `promote_staged_materialization` / `SQLStagedPromoteOperator`):**
   - Opens a fresh, short database operation only after approval arrives.
   - Re-probes live target snapshot, row counts, and schemas, recomputes the live `ExecutionPlanFingerprint`, and rejects any drift (`StaleApprovalError` / `STALE_PLAN`).
   - Re-evaluates the trusted operator-side `ApprovalPolicy` (preventing XCom tampering) and verifies the `ApprovalToken` (HMAC-SHA256 signature, expiry, `RunFreshnessIdentity`, version, and plan digest) before executing `_promote_candidate`.
4. **Stage 4 — Teardown Cleanup (`cleanup_staged_candidate` / `SQLStagedCleanupOperator`):**
   - Wired with `TriggerRule.ALL_DONE` and `as_teardown(setups=prepare)` so any rejection, timeout, stale-plan refusal, or promotion error drops the persistent staging candidate idempotently.

## Persistent Staging vs Session-Temp Tables

| Aspect | Regular `execute_staged_replace` | HITL `prepare_staged_materialization` |
| --- | --- | --- |
| Candidate builder | `build_candidate_table(..., persistent=False)` | `build_candidate_table(..., persistent=True)` |
| PostgreSQL table kind | Session `TEMP TABLE` (`temporary=True`) unless `swap` or `staging_schema` is set | Persistent non-session table (`temporary=False`) in `staging_schema` or target schema |
| BigQuery table kind | `_airsql_stg_<slug>_<token>` in `staging_dataset` or target dataset | `_airsql_stg_<slug>_<token>` in `staging_dataset` or target dataset |
| Connection lifetime | Single session across materialize + checks + promote | Closed completely after Stage 1; reopened only in Stage 3 |
| Cleanup safety guard | `is_staging_candidate_table` + `cleanup_on_failure` | `is_staging_candidate_table` + `SQLStagedCleanupOperator` teardown |

Why session-temp tables cannot cross a HITL boundary:

- PostgreSQL `TEMP TABLE` objects are bound to the backend process/session that created them and are automatically dropped when the worker closes the connection at the end of `SQLStagedPrepareOperator.execute`.
- Setting `persistent=True` places `<schema>._airsql_stg_<slug>_<token>` in `staging_schema` (PostgreSQL) or `<project>.<dataset>._airsql_stg_<slug>_<token>` in `staging_dataset` (BigQuery), isolating unpromoted candidate data from production tables while allowing Stage 3 (`promote`) and Stage 4 (`cleanup`) to run on completely separate Airflow worker processes.
- `cleanup_staged_candidate` refuses (`ValueError`) to drop any table unless `is_staging_candidate_table(candidate, target)` confirms the unqualified relation name begins with `_airsql_stg_` and does not resolve to `target`.

## Cryptographic Plan Binding & Pre-Promotion Revalidation

### 7 `ExecutionPlanFingerprint` Components

`compute_staged_materialization_fingerprint` builds an `ExecutionPlanSpec` (`airsql.execution_plan_fingerprint.v1`, SHA-256) across all seven canonical components in `src/airsql/planner/fingerprint.py`:

| Component (`PlanComponent`) | Included State | Tamper / Drift Protected |
| --- | --- | --- |
| `sql` | Dialect-normalized SQL statement + `SensitiveParameterPolicy`-redacted/canonicalized `parameters` | Query text or parameter changes between prepare and promote |
| `bindings` | `target`, `target_conn_id`, `candidate`, `candidate_conn_id`, `source_conn` | Redirecting promotion to another table or connection |
| `schema` | Serialized `target_schema`, `candidate_schema`, and `schema_contract` | Concurrent DDL or schema contract drift during review |
| `policy` | `ApprovalPolicy.to_dict()` | Weakening thresholds or disabling `require_hmac` / `require_run_binding` |
| `engine` | `dialect`, `strategy`, and `routing_decision` | Changing publication strategy (`in_place`, `swap`, `create`, `bigquery_atomic`) or execution engine |
| `write_mode` | `modes.Replace` (`truncate`, `reader_safe`, `writer_lock`, `allow_empty_snapshot`) | Switching `Replace` semantics mid-flight |
| `artifacts` | `candidate_table`, `target_snapshot_before`, `target_rows`, `staged_rows`, `matched_cols`, `bytes_processed` | Concurrent writes mutating the target table (`oid`/snapshot/row count) or staging candidate while waiting for approval |

### `RunFreshnessIdentity` Binding

When issuing an approval token in `SQLHITLApprovalOperator._handle_approve_event`, AirSQL sets `expected_task_id = self._airsql_promote_task_id or self.task_id` (`build_hitl_materialization_tasks` wires `approve._airsql_promote_task_id = promote.task_id`) and binds:

- `dag_id`
- `run_id`
- `task_id` (`promote.task_id`)
- `map_index`
- `logical_date`
- `data_interval_start` & `data_interval_end`
- `source_freshness`

`try_number` is **intentionally excluded** from `RunFreshnessIdentity` so transient worker retries of `SQLStagedPromoteOperator` remain idempotent within the same task instance and TTL window, while replaying a token across DAG runs, mapped indices, or fresher source snapshots fails closed.

### HMAC-SHA256 Signing & Trusted Policy Enforcement

1. **Token creation (`create_approval_token` / `issue_hitl_approval_token`):** Computes `token_id` over the domain-separated payload (`airsql:approval_token:v1`) using HMAC-SHA256 when `secret_key` is provided, and enforces `expires_at = issued_at + approval_ttl_seconds`.
2. **Trusted operator policy:** `SQLStagedPromoteOperator` passes its own DAG-configured `self.policy` (falling back to `envelope.policy` only when `self.policy is None`). Even if an attacker modifies `assessment.requires_approval` or `policy` inside XCom, `revalidate_before_promotion` recomputes `live_assessment` using the operator's trusted `policy` and enforces `require_hmac`, `require_run_binding=True`, and `require_expiry=True`.
3. **Constant-time verification (`verify_approval_token` / `verify_staged_approval`):** Compares `token_id` via `hmac.compare_digest` and returns an `ApprovalVerification` checked via `.require_valid()`.

### Fail-Closed Verification Status & Refusal Matrix

| Status / Exception | Trigger Condition | Effect |
| --- | --- | --- |
| `ApprovalStatus.VALID` | Signature, timestamps, run identity, version, and all 7 plan components match | Promotion proceeds |
| `ApprovalStatus.STALE_PLAN` (`StaleApprovalError`) | Live `ExecutionPlanFingerprint` differs from `envelope.plan_fingerprint` or `token.plan_digest` (e.g., concurrent target table write, SQL/schema/row drift) | Promotion aborted before write; teardown drops staging table |
| `ApprovalStatus.VERSION_MISMATCH` (`StaleApprovalError`) | `token.fingerprint_version != current_plan.fingerprint_version` | Promotion aborted |
| `ApprovalStatus.EXPIRED` (`StaleApprovalError`) | `now_dt >= expires_dt` | Promotion aborted |
| `ApprovalStatus.RUN_MISMATCH` (`StaleApprovalError`) | `dag_id`, `run_id`, `task_id`, or missing `run_identity` with `require_run_binding=True` | Promotion aborted |
| `ApprovalStatus.MAP_INDEX_MISMATCH` (`StaleApprovalError`) | `token.run_identity.map_index != current_run.map_index` | Promotion aborted |
| `ApprovalStatus.FRESHNESS_MISMATCH` (`StaleApprovalError`) | `logical_date`, `data_interval_start/end`, or `source_freshness` changed | Promotion aborted |
| `ApprovalStatus.INVALID_TOKEN` (`StaleApprovalError`) | Malformed token, bad HMAC `token_id`, future `issued_at`, invalid/missing `expires_at` with `require_expiry=True` | Promotion aborted |
| `ApprovalRejectedError` | Human approver chose `Reject` (or `timeout_action='reject'` elapsed) | Promotion aborted; teardown cleans up candidate |
| `ApprovalTimeoutError` | Approval timed out (`ApprovalDecision.TIMED_OUT` or `HITLTimeoutError`) | Promotion aborted; teardown cleans up candidate |
| `ApprovalRequiredError` | Approval required by policy, but outcome/token is missing or `NOT_REQUIRED` | Promotion aborted |

## Asset & OpenLineage Suppression Guarantees

Downstream asset-triggered DAGs and OpenLineage consumers must **never** see a destination table update when a run only materialized a staging table, is waiting on human approval, or was rejected/timed out:

- **`SQLStagedPrepareOperator`, `SQLHITLApprovalOperator`, `SQLStagedCleanupOperator`:** Explicitly strip any `outlets` argument and pass `outlets=[]` to `BaseOperator`.
- **`SQLStagedPromoteOperator`:**
  - Registers `auto_outlets = [target.as_asset()]` via `init_auto_outlets` (unless explicit user `outlets` were supplied).
  - At the start of `execute()`, sets `self._promoted_successfully = False` and calls `suppress_auto_outlets(self, target_assets)` so Airflow does **not** emit asset events if revalidation or promotion fails.
  - Only calls `publish_write_metrics(..., target_assets=target_assets)` after `result.promoted` is `True`.
- **OpenLineage facet gating:**
  - `get_openlineage_facets_on_start()` unconditionally returns `None`.
  - `get_openlineage_facets_on_complete()` returns `None` unless `self._promoted_successfully is True`, in which case it emits `build_openlineage_facets(inputs=(), outputs=(self.target.as_asset(),))`.

## Airflow 3.3.1+ HITL Compatibility & Lazy Loading

`src/airsql/approvals.py` avoids importing `airflow.providers.standard.operators.hitl` at module import time so `extra-core-py312` and DAG parsing without `apache-airflow-providers-standard` remain dependency-clean:

- **`_LazyHITLMeta` & `_get_hitl_subclass`:** `SQLHITLApprovalOperator` uses metaclass `_LazyHITLMeta`. When called (`__call__`), it invokes `load_airflow_hitl_operators()`, dynamically constructs and caches a real subclass `(ops.approval_operator, _SQLHITLApprovalMixin)` named `SQLHITLApprovalOperator`, and preserves `isinstance`/`issubclass` checks against `_SQLHITLApprovalMixin`.
- **`HITLUnavailableError(MissingExtraError)`:** Raised if `airflow.providers.standard.operators.hitl` or `HITLRejectException`/`HITLTimeoutError` cannot be imported.
- **Signature introspection (`inspect.signature`):** `_supported_init_params` inspects both `ApprovalOperator.__init__` and `HITLOperator.__init__` across provider versions:
  - Maps `policy.response_timeout_seconds` / `response_timeout` to `response_timeout` when supported, or `execution_timeout` otherwise.
  - Forwards `fail_on_reject`, `ignore_downstream_trigger_rules`, `assigned_users`, `notifiers`, and `defaults=['Reject']` (when `timeout_action == 'reject'`) only when accepted by the installed provider signature.
- **`TaskAwaitingInput` vs `HITLTrigger`:** On Airflow 3.3+, native `HITLOperator.execute` raises/signals `TaskAwaitingInput` to enter `awaiting_input` without requiring a triggerer process; on `< 3.3` provider/core combinations it defers via `HITLTrigger`. AirSQL's `_SQLHITLApprovalMixin.execute_complete` handles both identically.

## Safe Staging Cleanup & RBAC Threat Model

| Threat / Failure Mode | Mitigation in AirSQL |
| --- | --- |
| **Approver edits DAG SQL or bypasses thresholds** | Separation of duties: approvers hold only `HITLDetail` read/respond + `DAG`/`TaskInstance` read; DAG code lives in version-controlled Git. |
| **XCom secret leakage to approvers or logs** | `RedactedApprovalPlan`, `StagedApprovalEnvelope`, `ApprovalOutcome`, and error messages scrub URIs, credentials, tokens, and PEM blocks via `_scrub_text` and `_SENSITIVE_KEY_MARKERS`; `secret_key` never enters XCom. |
| **XCom tampering to skip approval or forge token** | `SQLStagedPromoteOperator` enforces its own trusted `self.policy` and validates `ApprovalToken.token_id` with worker-side HMAC-SHA256 (`require_hmac=True`). |
| **Auto-approve on timeout** | Forbidden by `_validate_hitl_init_kwargs` (`ApprovalConfigurationError` if `defaults` contains `'Approve'`); `ApprovalPolicy.timeout_action` allows only `'fail'` or `'reject'`. |
| **Concurrent target mutation during human wait** | `revalidate_before_promotion` re-probes live target snapshot, row count, and schema, rejecting drift with `StaleApprovalError` (`STALE_PLAN`). |
| **Accidental `DROP TABLE` of production table during cleanup** | `cleanup_staged_candidate` enforces `is_staging_candidate_table(candidate, target)` (`_airsql_stg_` prefix + non-target check) before dropping. |
| **Worker crash (`SIGKILL`/OOM) leaving orphan staging tables** | Isolate staging tables in `staging_schema` / `staging_dataset` and schedule periodic age-gated cleanup of `_airsql_stg_%` tables older than `approval_ttl_seconds`. |

## Related Pages

- [HITL Approvals Usage Guide](../usage/approvals.md) — Configuration, `ApprovalPolicy` table, HMAC key management, RBAC permissions, and quickstart
- [`examples/hitl_approval_dag.py`](https://github.com/1cadumagalhaes/airsql/blob/main/examples/hitl_approval_dag.py) — Standalone Airflow 3 DAG example
- [Compatibility Matrix](../compatibility.md) — Supported Airflow and provider versions
