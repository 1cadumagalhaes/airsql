---
icon: lucide/shield-check
description: "Opt-in Airflow 3 Human-in-the-Loop approvals for high-risk AirSQL staged materializations with ApprovalPolicy triggers, HMAC-SHA256 tokens, redacted previews, RBAC, and teardown cleanup (#73)."
---

# HITL Approvals

Gate high-risk `Replace` materializations behind an **optional** Airflow 3 Human-in-the-Loop (HITL) approval step before promoting staged data into production tables.

## No Approvals by Default

Approvals are **strictly opt-in**. A default `ApprovalPolicy()` has `is_active == False` and triggers no pause or human review:

```python
from airsql.approvals import ApprovalPolicy

default_policy = ApprovalPolicy()
assert default_policy.is_active is False
```

Existing `@sql.replace`, `SQLReplaceOperator`, and `execute_staged_replace` pipelines continue running unattended unless you configure at least one risk trigger on `ApprovalPolicy`, pass `extra_evaluators`, or supply an `approval_token` in `StagedValidationConfig`.

Even inside a HITL pipeline built with `build_hitl_materialization_tasks`, if `evaluate_approval_policy` returns `requires_approval=False`, `SQLHITLApprovalOperator` returns `ApprovalDecision.NOT_REQUIRED` immediately without pausing in Required Actions.

## Prerequisites & Airflow 3.3.1+ HITL Compatibility

HITL approval workflows require:

- **Apache Airflow `>= 3.3.1`** (see the [Compatibility Matrix](../compatibility.md))
- **`apache-airflow-providers-standard`** (install via `pip install "apache-airflow[standard]>=3.3.1"`)

AirSQL imports `airflow.providers.standard.operators.hitl` **lazily** through `load_airflow_hitl_operators()` only when `SQLHITLApprovalOperator` is instantiated:

- Importing `airsql` or `airsql.approvals` on minimal core installations (`extra-core-py312`) never pulls in `apache-airflow-providers-standard`, `psycopg`, `google-cloud-bigquery`, `pandas`, or `sqlglot`.
- If `apache-airflow-providers-standard` is missing at operator instantiation time, AirSQL raises `HITLUnavailableError` (a subclass of `MissingExtraError`) with exact installation guidance.
- `_build_super_hitl_kwargs` inspects `__init__` signatures on `ApprovalOperator` and `HITLOperator` to forward `response_timeout` (falling back to `execution_timeout` on older signatures), `fail_on_reject`, `ignore_downstream_trigger_rules`, `assigned_users`, `notifiers`, and `defaults`.
- On **Airflow 3.3+**, `HITLOperator.execute` suspends the task in the `awaiting_input` state via `TaskAwaitingInput` with no triggerer required; on **Airflow `< 3.3`**, it defers through `HITLTrigger`. In both modes, `execute_complete` resumes once an approver responds or the timeout elapses.

## Configuring Opt-In Risk Triggers (`ApprovalPolicy`)

All numeric thresholds use **strict inequalities** (`>` for upper bounds, `<` for lower bounds) so exact boundary matches do not trigger false positives.

| Parameter | Type & Default | Trigger Kind & Code | Firing Rule / Behavior |
| --- | --- | --- | --- |
| `require_on_destructive_schema` | `bool = False` | `DESTRUCTIVE_SCHEMA` (`destructive_schema_change`) | Fires when `drops_target=True`, `destructive_changes` is non-empty, or `SchemaDiff` contains `DESTRUCTIVE_SCHEMA_CHANGE_KINDS` (`MISSING_REQUIRED_COLUMN`, `MISSING_NULLABLE_COLUMN`, `TYPE_INCOMPATIBLE`, `NULLABILITY_NARROWED`, `PRECISION_NARROWED`). |
| `max_row_drop_ratio` | `float \| None = None` (`0.0 <= v <= 1.0`) | `ROW_COUNT_DROP` (`row_drop_ratio_exceeded`) | Fires when `target_rows > 0` and `(target_rows - candidate_rows) / target_rows > max_row_drop_ratio`. |
| `max_row_drop_count` | `int \| None = None` (`>= 0`) | `ROW_COUNT_DROP` (`row_drop_count_exceeded`) | Fires when `(target_rows - candidate_rows) > max_row_drop_count`. |
| `min_candidate_rows` | `int \| None = None` (`>= 0`) | `ROW_COUNT_DROP` (`below_min_candidate_rows`) | Fires when `candidate_rows < min_candidate_rows`. |
| `require_on_empty_candidate` | `bool = False` | `EMPTY_CANDIDATE` (`empty_candidate`) | Fires when `candidate_rows == 0`. |
| `max_bytes_billed` | `int \| None = None` (`>= 0`) | `COST_THRESHOLD` (`bytes_billed_exceeded`) | Fires when `bytes_billed > max_bytes_billed`. |
| `max_estimated_cost_usd` | `float \| None = None` (`>= 0.0`) | `COST_THRESHOLD` (`estimated_cost_exceeded`) | Fires when `effective_cost_usd > max_estimated_cost_usd`. |
| `cost_per_tb_usd` | `float = 6.25` (`> 0.0`) | *(Cost calculation)* | Computes `effective_cost_usd = (bytes_billed / 1024**4) * cost_per_tb_usd` when `estimated_cost_usd` is omitted. |
| `always_require` | `bool = False` | `ALWAYS_REQUIRE` (`always_require`) | Fires unconditionally on every run. |
| `approval_ttl_seconds` | `int = 3600` (`> 0`) | *(Token lifetime)* | Sets `ApprovalToken.expires_at_iso = issued_at + approval_ttl_seconds`. |
| `response_timeout_seconds` | `int \| None = 3600` (`> 0`) | *(HITL wait timeout)* | Passed as `response_timeout` (or `execution_timeout`) to Airflow's `ApprovalOperator`. |
| `fail_on_reject` | `bool = False` | *(Rejection handling)* | When `True`, raises `HITLRejectException` in the approve task; when `False`, emits `ApprovalOutcome(decision='rejected')` so `promote` fails closed with `ApprovalRejectedError` and teardown cleanup still runs. |
| `timeout_action` | `'fail' \| 'reject' = 'fail'` | *(Timeout handling)* | `'fail'` fails closed on timeout; `'reject'` sets `defaults=['Reject']`. **Auto-approve on timeout is forbidden** (`defaults=['Approve']` raises `ApprovalConfigurationError`). |
| `require_hmac` | `bool = False` | *(Token authentication)* | Requires a non-empty HMAC-SHA256 secret key when issuing and verifying `ApprovalToken`. |
| `require_run_binding` | `bool = True` | *(Run isolation)* | Binds `ApprovalToken` to `RunFreshnessIdentity` (`dag_id`, `run_id`, `task_id`, `map_index`, `logical_date`, interval, `source_freshness`). |
| `require_expiry` | `bool = True` | *(Replay protection)* | Requires `expires_at_iso` and rejects expired tokens during promotion revalidation. |

### Custom Risk Rules (`extra_evaluators`)

Pass `extra_evaluators` to `evaluate_approval_policy`, `prepare_staged_materialization`, `SQLStagedPrepareOperator`, `SQLStagedPromoteOperator`, or `build_hitl_materialization_tasks` to evaluate domain-specific rules against `MaterializationRiskSignals`:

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
            message='Production table replacements on weekends require sign-off.',
        )
    return None
```

## Quickstart with `build_hitl_materialization_tasks`

`build_hitl_materialization_tasks` builds and wires a four-task subgraph inside a `DAG` or `TaskGroup`:

1. `orders_prepare` (`SQLStagedPrepareOperator`)
2. `orders_approve` (`SQLHITLApprovalOperator`)
3. `orders_promote` (`SQLStagedPromoteOperator`)
4. `orders_cleanup` (`SQLStagedCleanupOperator`, wired via `as_teardown(setups=prepare)`)

See [`examples/hitl_approval_dag.py`](https://github.com/1cadumagalhaes/airsql/blob/main/examples/hitl_approval_dag.py) for the complete standalone example:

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

## Integrating with `StagedValidationConfig` & `execute_staged_replace`

If you orchestrate `execute_staged_replace` directly (for example, inside a custom operator or Python task downstream of an approval step), extract the verified token with `approval_token_from_hitl_outcome` and build a `StagedValidationConfig` via `build_staged_validation_config_for_approval`:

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

`approval_token_from_hitl_outcome` fails closed whenever a token is missing or unapproved:

- `ApprovalDecision.REJECTED` raises `ApprovalRejectedError`
- `ApprovalDecision.TIMED_OUT` raises `ApprovalTimeoutError`
- `ApprovalDecision.NOT_REQUIRED` (or a missing `token`) raises `ApprovalRequiredError`

## HMAC-SHA256 Secret Key Management

When `require_hmac=True`, `resolve_approval_secret_key` authenticates `ApprovalToken.token_id` with HMAC-SHA256 across `SQLHITLApprovalOperator` (issuance) and `SQLStagedPromoteOperator` (verification):

- **Environment variable (`secret_key_env`):** Store the key in Kubernetes Secrets, AWS Secrets Manager, or GCP Secret Manager and inject it as `AIRSQL_APPROVAL_HMAC_KEY` into Airflow worker pods.
- **Lazy provider callable (`secret_key_provider`):** Pass a zero-argument callable returning `bytes | str | None` to fetch the key dynamically from a vault or secret client at task execution time (never at DAG parse time).
- **Never hardcode keys in DAGs or XCom:** Secret bytes are never serialized into `StagedApprovalEnvelope`, `RedactedApprovalPlan`, `ApprovalOutcome`, or Airflow XComs. Only the derived `token_id` HMAC digest travels in XCom.

> **Why `require_hmac=True` matters:** Without `secret_key`, `ApprovalToken.token_id` is an unkeyed integrity checksum. Enabling `require_hmac=True` guarantees that an actor with read/write access to Airflow metadata/XCom cannot forge an approved token without possessing the worker-side signing secret.

## Redacted Plan Preview in Airflow Required Actions UI

Before pausing, `SQLHITLApprovalOperator` builds the review prompt from `envelope.redacted_plan.render_subject()` and `envelope.redacted_plan.render_markdown()` (`render_approval_markdown`). Reviewers in Airflow's **Required Actions** UI see:

- **Target & candidate relation:** `target_table`, `candidate_table`, `dialect`, and `strategy`
- **Plan digest:** `v<fingerprint_version>:<16-char plan_digest prefix>`
- **Row & cost deltas:** `target_rows`, `candidate_rows`, `row_drop_ratio`, `bytes_billed`, and `estimated_cost_usd`
- **Expiry:** `expires_at_iso` (UTC ISO-8601)
- **Triggered rules & schema changes:** every `ApprovalTrigger` (`kind`, `code`, `message`) and any `DESTRUCTIVE_SCHEMA_CHANGE_KINDS` diffs
- **Redacted SQL preview:** truncated (`1500` chars by default) and scrubbed SQL

All SQL previews, query parameters (`SensitiveParameterPolicy.REDACT`), error messages, and metadata are automatically scrubbed through `_scrub_text` (`redact_secret_text` + `redact_secrets`) and `_SENSITIVE_KEY_MARKERS` (`password`, `passwd`, `pwd`, `passphrase`, `secret`, `token`, `privatekey`, `keyfile`, `credential`, `authorization`, `apikey`, `accesskey`, `authheader`, `cookie`, `dsn`, `connuri`, `serviceaccount`). Database URIs, bearer tokens, passwords, and PEM keys never appear in XCom or the Required Actions UI.

## Safe Staging Cleanup on Rejection, Timeout, or Failure

### Why Persistent `_airsql_stg_*` Tables Are Used

AirSQL closes every database connection and transaction immediately after `prepare_staged_materialization` finishes, so no session or lock stays open while waiting hours for a human decision. Because PostgreSQL `TEMP TABLE` relations vanish when a session closes, HITL preparation calls `build_candidate_table(..., persistent=True)` to create a non-session staging table prefixed with `_airsql_stg_`:

- **PostgreSQL:** created in `staging_schema` (recommended) or the target schema as `<schema>._airsql_stg_<slug>_<token>` with `temporary=False`.
- **BigQuery:** created in `staging_dataset` (recommended) or the target dataset as `<project>.<dataset>._airsql_stg_<slug>_<token>`.

### Teardown Operator & `is_staging_candidate_table` Guard

`build_hitl_materialization_tasks` wires `SQLStagedCleanupOperator` with `TriggerRule.ALL_DONE` and `as_teardown(setups=prepare)`:

- Whenever `approve` or `promote` rejects, times out, or fails, `cleanup` runs automatically and drops the staged candidate table.
- Before calling `dst_backend.drop_table(candidate)`, `cleanup_staged_candidate` checks `is_staging_candidate_table(candidate, target)`. If the unqualified table name does not start with `_airsql_stg_` or resolves to `target`, AirSQL **refuses to drop it** (`ValueError`).
- Missing tables (`NotFound`, `UndefinedTable`, SQLSTATE `42P01`) are treated as already cleaned up (`True`).

### Manual / Scheduled Orphan Cleanup SQL

If an Airflow worker crashes mid-run (for example, `SIGKILL` / OOM) before teardown runs, clean up expired staging tables in your dedicated staging schema/dataset using age-gated queries:

=== "PostgreSQL"

    ```sql
    -- Inspect leftover AirSQL staging tables in airsql_staging
    SELECT schemaname, tablename
    FROM pg_tables
    WHERE schemaname = 'airsql_staging'
      AND tablename LIKE '\_airsql\_stg\_%' ESCAPE '\';

    -- Drop verified staging tables once past your max approval TTL
    DROP TABLE IF EXISTS airsql_staging._airsql_stg_orders_<token>;
    ```

=== "BigQuery"

    ```sql
    -- Inspect AirSQL staging tables older than 24 hours in airsql_staging
    SELECT table_catalog, table_schema, table_name, creation_time
    FROM `my_project.airsql_staging.INFORMATION_SCHEMA.TABLES`
    WHERE STARTS_WITH(table_name, '_airsql_stg_')
      AND creation_time < TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 24 HOUR);

    -- Drop verified orphan staging table
    DROP TABLE IF EXISTS `my_project.airsql_staging._airsql_stg_orders_<token>`;
    ```

## Required Airflow 3 RBAC & Permissions for HITL Approvers

Follow least privilege and separation of duties when configuring Airflow 3 RBAC / auth manager roles for human reviewers.

### Minimum Approver Permissions

| Airflow Resource | Required Action(s) | Purpose | Explicitly Denied / Not Needed |
| --- | --- | --- | --- |
| `HITLDetail` / Required Actions | `can_read`, `can_edit` | View pending approval details and submit `Approve` or `Reject`. | Admin / bulk state mutation |
| `DAGs` | `can_read` | View DAG context and task graph in the UI. | `can_edit`, `can_create`, `can_delete` |
| `Task Instances` | `can_read` | View task status and logs link. | `can_edit`, `can_create`, `can_delete` |
| `DAG Runs` | `can_read` *(optional)* | Inspect run logical date / interval. | `can_create`, `can_edit` (no manual trigger/clear) |
| `Connections` & `Variables` | **None** | Approvers never need warehouse credentials or runtime variables. | `can_read`, `can_edit`, `can_create`, `can_delete` |
| `XComs` | **None** *(UI renders HITL body directly)* | Prevents reading or tampering with raw XCom payloads. | `can_edit`, `can_create`, `can_delete` |

### Scoping Approvers with `assigned_users`

Pass `assigned_users` to `build_hitl_materialization_tasks` or `SQLHITLApprovalOperator` so Airflow restricts Required Actions responses to designated reviewers:

```python
assigned_users = [
    {'id': 'data-lead', 'name': 'Data Engineering Lead'},
]
```

### Separation of Duties

| Role | Responsibilities | Secrets / Privileges Held |
| --- | --- | --- |
| **DAG Author** | Defines SQL, `ApprovalPolicy` thresholds, `staging_schema`, and `assigned_users` in Git. | Repository write access only; no production DB credentials or HMAC secret values in code. |
| **HITL Approver** | Reviews redacted plan Markdown in Required Actions UI and chooses `Approve` or `Reject`. | `HITLDetail` respond permission only; cannot modify DAG SQL, `Connections`, `Variables`, or XComs. |
| **Airflow Worker Service Account** | Executes `prepare`, mints/verifies `ApprovalToken`, and runs `promote` / `cleanup`. | Warehouse write credentials + `AIRSQL_APPROVAL_HMAC_KEY` env secret (never emitted to XCom, logs, or UI). |

## See Also

- [HITL Approval Architecture](../architecture/hitl-approvals.md) — 4-stage zero-open-transaction lifecycle, cryptographic plan/run/HMAC verification, Asset/OpenLineage suppression, and threat model
- [`examples/hitl_approval_dag.py`](https://github.com/1cadumagalhaes/airsql/blob/main/examples/hitl_approval_dag.py) — Complete standalone Airflow 3 DAG example
- [Compatibility Matrix](../compatibility.md) — Verified Airflow 3.3.1+ and provider bounds
