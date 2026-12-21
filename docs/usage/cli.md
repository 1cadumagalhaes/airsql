---
icon: lucide/terminal
description: "Offline CI CLI for validating SQL, explaining cross-engine plans, and inspecting column lineage without running a DAG."
---

# Offline CLI

The `airsql` CLI validates static SQL, builds offline cross-engine execution plans, and extracts deterministic column-level lineage without importing or running Airflow DAGs.

## Installation

AirSQL registers the `airsql` console script automatically. Version lookup works with the base install and does not require optional dependencies:

```bash
airsql --version
# airsql 0.22.0
```

The `validate`, `explain`, and `lineage` commands require the optional `analysis` extra (`sqlglot>=30.40.0`), which is imported lazily only when a subcommand runs:

```bash
uv add "airsql[analysis]"
# or
pip install "airsql[analysis]"
```

If you run a subcommand without `[analysis]` installed, the CLI exits with code `5` (`MISSING_EXTRA`) and an install hint.

Static schema snapshots and definitions support JSON and TOML via the Python standard library (`json` and `tomllib`). Loading `.yaml` or `.yml` files requires PyYAML, which is imported lazily only for YAML inputs (missing PyYAML also exits with code `5`).

## Offline Contract and Safety Guarantees

Every CLI run obeys strict offline guarantees by default:

- **No DAG execution or Python imports:** The CLI never imports, executes, compiles, or evaluates user Python files. Paths ending in `.py`, `.pyc`, or `.pyo` are rejected before reading (`python_execution_forbidden`, exit code `2`).
- **No Airflow DB or connection lookups:** Default runs do not read Airflow metadata databases, connections, variables, or credentials.
- **No remote compilation or execution:** SQL is parsed and planned locally using the same `airsql.analysis` and `airsql.planner` pipeline used inside AirSQL—there is no separate CLI SQL parser.
- **Explicit `unknown` runtime facts:** Anything that cannot be observed offline is labeled `unknown` instead of being inferred or treated as false:
  - `table_existence`
  - `remote_row_counts`
  - `remote_table_bytes`
  - `permissions`
  - `connection_credentials`
  - `live_schema_drift`
  - `remote_compilation`
  - `remote_cost`
  - `sql_template_values` (`not_applicable` when no `{{` or `{%` markers are present; `unknown` when template syntax is detected)
  - `sql_text` (added as `unknown` when no static SQL text is available, such as an unresolved `callable` provider)
- **Strict opt-in online cost estimation:** Default offline runs never call `estimate_plan_cost`. Online cost estimation on `explain` is enabled with `--estimate-cost`. Passing `--cost-estimator` without `--estimate-cost` always fails with exit code `2` (`invalid_cost_options`). When a `remote_cost_estimator` hook is injected programmatically via `airsql.cli.main(..., remote_cost_estimator=...)`, `--estimate-cost` alone suffices and runs that hook directly. When no hook is injected (CLI-selected estimators), `--cost-estimator` (`bigquery-dry-run` or `postgres-explain`) is required (`invalid_cost_estimator`, exit code `2`): `bigquery-dry-run` checks for `google.cloud.bigquery` (`[bigquery]`), `postgres-explain` checks for `psycopg` (`[postgres]`), both require an `execution_conn_id` on the plan (`missing_execution_conn_id`, exit code `2`), and at the CLI boundary today the call returns an explicit usage error (`online_estimator_unavailable`, exit code `2`) rather than fabricating cost numbers.
- **Secret redaction everywhere:** Both JSON and text outputs run every string, mapping key, diagnostic, and error payload through `airsql.planner.capabilities.redact_secrets`. Syntax errors from JSON, TOML, and YAML parsers are sanitized to omit raw input snippets, and unexpected failures return structured error payloads without raw tracebacks.

## Commands

| Command | Purpose | Accepted option groups |
|---------|---------|------------------------|
| `airsql --version` / `-V` | Print the installed AirSQL version without importing `[analysis]` | Top-level `--format` |
| `airsql validate` | Validate SQL syntax, schema coverage, dialect guards, and optional cross-engine policy | Shared + Planning |
| `airsql explain` | Build an offline cross-engine execution plan with lineage summary and optimization metrics | Shared + Planning + Explain-only |
| `airsql lineage` | Extract deterministic source, CTE, output-column, and edge lineage, tracing staged and bound columns back to original logical sources | Shared + Lineage-only (`--staging-map`) |

The `--format text|json` option may be placed either before or after the subcommand. Text output is written to stdout on success and stderr on errors; JSON output always writes a single redacted envelope to stdout.

### Positional Input and Shared Flags

| Argument / Flag | Default | Description |
|-----------------|---------|-------------|
| `input` | `None` | Positional `.sql` file, `-` for SQL stdin, or definition `.json`/`.toml`/`.yaml`/`.yml` file. A positional `.sql` file or `-` conflicts with `--sql` or `--sql-file` (`conflicting_sql_inputs`). A positional `.json`/`.toml`/`.yaml`/`.yml` definition file conflicts with `--definition` (`conflicting_definition_inputs`) and can be combined with `--sql` or `--sql-file` to override the SQL inside the definition. |
| `--sql <text>` | `None` | Inline SQL string. Overrides SQL from a definition file. |
| `--sql-file <path>` | `None` | Path to a static SQL file, or `-` for stdin. Mutually exclusive with `--sql`. |
| `--definition <path>` | `None` | Exported `SQLTransformationDefinition` or static cross-engine spec (`.json`, `.toml`, `.yaml`, `.yml`). |
| `--schema <path>` | `[]` | Static schema snapshot (`.json`, `.toml`, `.yaml`, `.yml`). Repeatable; later snapshots override earlier table keys. |
| `--dialect <name>` | `None` | SQL dialect (`postgres` / `postgresql`, or `bigquery`). Defaults to `postgres` when neither CLI nor input files specify one. |
| `--default-catalog <name>` | `None` | Default catalog/project for unqualified table references. |
| `--default-schema <name>` | `None` | Default schema/dataset for unqualified table references. |
| `--format {text,json}` | `text` | Output format. |
| `--strict` | `false` | Enable both `--strict-columns` and `--strict-stars`. |
| `--strict-columns` | `false` | Treat unresolved or ambiguous columns as blocking errors. |
| `--strict-stars` | `false` | Treat unresolved `SELECT *` expansions as blocking errors. |

### Planning Flags (`validate` and `explain`)

| Flag | Default | Description |
|------|---------|-------------|
| `--execution-engine <name>` | `None` | Target execution engine (for example, `postgres` or `bigquery`). Also recognizes `alloydb` when inferring dialect as `postgres`. |
| `--authored-dialect <name>` | `None` | Authored SQL dialect override. |
| `--execution-dialect <name>` | `None` | Execution SQL dialect override. |
| `--write-mode <mode>` | `None` | Destination write mode override. |
| `--movement {deny,federated_only,allow}` | `None` | Cross-engine data movement policy override. |
| `--allow-cross-region` / `--no-allow-cross-region` | `None` | Allow or forbid cross-region execution. |
| `--pushdown` / `--no-pushdown` | `None` | Enable or disable predicate pushdown. |
| `--pruning` / `--no-pruning` | `None` | Enable or disable projection pruning. |
| `--dry-run` / `--no-dry-run` | `None` | Toggle dry-run planning mode. |
| `--strict-dialect` / `--no-strict-dialect` | `None` | Toggle strict dialect translation guard. |

### Explain-Only Flags

| Flag | Default | Description |
|------|---------|-------------|
| `--estimate-cost` | `false` | Opt in to online cost estimation when a runtime estimator hook is configured. |
| `--cost-estimator <name>` | `None` | Online estimator name (`bigquery-dry-run` or `postgres-explain`). Required when no programmatic `remote_cost_estimator` hook is passed; always requires `--estimate-cost`. |

### Lineage-Only Flags

| Flag | Default | Description |
|------|---------|-------------|
| `--staging-map <path>` | `[]` | Static staging-to-logical table mapping in `.json`, `.toml`, `.yaml`, or `.yml` (repeatable; later files override or extend earlier entries). Rejects `.py`, `.pyc`, and `.pyo` paths (`python_execution_forbidden`, exit code `2`). |

## Static Input Formats

All input files must be valid UTF-8 and use `.sql`, `.json`, `.toml`, `.yaml`, or `.yml`. Python files (`.py`, `.pyc`, `.pyo`) are always rejected.

### Static SQL Files and Stdin

Pass a `.sql` file positionally, via `--sql-file`, or pipe SQL through stdin with `-`:

```bash
airsql validate tests/fixtures/cli/orders_pg.sql \
  --schema tests/fixtures/cli/schema_pg.json \
  --strict

cat tests/fixtures/cli/orders_pg.sql | airsql lineage - \
  --dialect postgres \
  --schema tests/fixtures/cli/schema_pg.json \
  --format json
```

### Schema Snapshots

Schema snapshots declare known columns and optional table statistics for static validation, projection pruning, and lineage resolution.

**Envelope format (`snapshot_version: 1`):**

=== "JSON"

    ```json
    {
      "snapshot_version": 1,
      "dialect": "postgres",
      "tables": {
        "public.orders": {
          "id": "INTEGER",
          "user_id": "INTEGER",
          "status": "TEXT",
          "amount": "NUMERIC",
          "created_at": "TIMESTAMP",
          "notes": "TEXT"
        },
        "public.users": {
          "id": "INTEGER",
          "country": "TEXT",
          "email": "TEXT"
        }
      },
      "stats": {
        "public.orders": {
          "row_count": 1000,
          "total_bytes": 64000,
          "column_bytes": {
            "id": 8000,
            "user_id": 8000,
            "status": 12000,
            "amount": 16000,
            "created_at": 8000,
            "notes": 12000
          }
        }
      }
    }
    ```

=== "TOML"

    ```toml
    snapshot_version = 1
    dialect = "postgres"

    [tables."public.orders"]
    id = "INTEGER"
    user_id = "INTEGER"
    status = "TEXT"
    amount = "NUMERIC"

    [stats."public.orders"]
    row_count = 1000
    total_bytes = 64000
    ```

=== "YAML"

    ```yaml
    snapshot_version: 1
    dialect: postgres
    tables:
      public.orders:
        id: INTEGER
        user_id: INTEGER
        status: TEXT
        amount: NUMERIC
    stats:
      public.orders:
        row_count: 1000
        total_bytes: 64000
    ```

The envelope format also accepts `default_catalog`, `default_schema`, and `tables` as a list of objects (`{"table": "...", "columns": ..., "stats": ...}`, where `name` is an alias for `table`).

**Direct mapping format:** Omit `tables` to map table names directly (1, 2, or 3 nesting levels, up to `catalog.schema.table`). Each table entry may be a column-to-type mapping, a list of column names or `{"name": "...", "type": "..."}` objects, or a wrapper mapping with `columns` and optional `stats`:

```json
{
  "public": {
    "orders": {
      "id": "INTEGER",
      "amount": "NUMERIC"
    }
  }
}
```

### Exported `SQLTransformationDefinition`

Any JSON/TOML/YAML document containing both `operation` and `provider` is loaded as an exported `SQLTransformationDefinition.to_dict()` payload:

```json
{
  "operation": "query",
  "provider": {
    "kind": "static",
    "sql": "SELECT o.id, o.amount FROM public.orders AS o WHERE o.status = 'paid'"
  },
  "source_conn": "pg",
  "inputs": [
    {
      "name": "public.orders",
      "table": {
        "conn_id": "pg",
        "table_name": "public.orders",
        "project": null,
        "location": null,
        "db_type": "postgres",
        "temporary": false,
        "temp_schema": null,
        "temporary_mode": "schema"
      }
    }
  ],
  "output": {
    "conn_id": "pg",
    "table_name": "public.orders_summary",
    "project": null,
    "location": null,
    "db_type": "postgres",
    "temporary": false,
    "temp_schema": null,
    "temporary_mode": "schema"
  },
  "write_mode": { "type": "Append" },
  "policy": { "dry_run": false, "require_freshness": false },
  "timestamp_column": null,
  "as_dict": true,
  "parameter_names": [],
  "execution_engine": "postgres",
  "authored_dialect": "postgres",
  "execution_dialect": "postgres"
}
```

Provider behavior offline:

- **`provider.kind = "static"`:** Reads inline `provider.sql`.
- **`provider.kind = "file"`:** Reads `provider.file_path` relative to `provider.base_path` (if set) or the definition file's directory. Rejects Python paths.
- **`provider.kind = "callable"`:** Never imports or executes the callable. Emits an `unresolved_dynamic_sql` diagnostic (exit code `3`, `sql_text: "unknown"` in `runtime_facts`) unless you override the query with `--sql` or `--sql-file`.

### Static Cross-Engine Specs

Documents without the exported `operation` + `provider` pair are loaded as static cross-engine specs. Supported keys include `sql` (or `sql_file`), `sources`, `destination` (or `output`), `execution_engine`, `authored_dialect`, `execution_dialect`, `write_mode`, `endpoint_capabilities`, `staging_routes`, `staging_mappings` (or `staged_sources`), `federation_mappings`, `planner_policy`, `dialect_policy`, `pushdown_options`, `schemas` (or `source_schemas`), `source_stats` (or `stats`), `default_catalog`, `default_schema`, `dry_run`, and `strict_dialect`.

```json
{
  "sql": "SELECT o.id, o.amount, u.country FROM pg_orders AS o INNER JOIN bq_users AS u ON o.user_id = u.id WHERE o.amount > 0",
  "sources": {
    "pg_orders": {
      "conn_id": "pg",
      "table_name": "public.orders",
      "db_type": "postgres"
    },
    "bq_users": {
      "conn_id": "bq",
      "table_name": "ds.users",
      "project": "proj",
      "location": "us-central1",
      "db_type": "bigquery"
    }
  },
  "execution_engine": "bigquery",
  "authored_dialect": "postgres",
  "execution_dialect": "bigquery",
  "destination": {
    "conn_id": "bq",
    "table_name": "ds.out",
    "project": "proj",
    "location": "us-central1",
    "db_type": "bigquery"
  },
  "write_mode": "append",
  "endpoint_capabilities": {
    "pg": { "conn_id": "pg", "engine": "postgres", "region": "us-central1" },
    "bq": { "conn_id": "bq", "engine": "bigquery", "region": "us-central1" }
  },
  "staging_routes": [
    {
      "bucket": "shared-bucket",
      "scheme": "gs",
      "region": "us-central1",
      "formats": ["parquet", "csv", "jsonl"]
    }
  ],
  "planner_policy": {
    "movement": "allow",
    "allow_cross_region": false,
    "allow_staging": true
  },
  "schemas": {
    "pg_orders": { "id": "INTEGER", "user_id": "INTEGER", "amount": "NUMERIC", "notes": "TEXT" },
    "bq_users": { "id": "INT64", "country": "STRING", "email": "STRING" }
  },
  "source_stats": {
    "pg_orders": {
      "row_count": 1000,
      "total_bytes": 64000,
      "column_bytes": { "id": 8000, "user_id": 8000, "amount": 16000, "notes": 32000 }
    },
    "bq_users": {
      "row_count": 500,
      "total_bytes": 32000,
      "column_bytes": { "id": 4000, "country": 8000, "email": 20000 }
    }
  }
}
```

> **Note:** Setting `remote_facts_resolved: true` inside `endpoint_capabilities` or an `execution_engine` capabilities mapping is rejected offline with code `remote_facts_forbidden` (exit code `2`). Loaded capabilities are always normalized with `remote_facts_resolved: false` and `remote_fact_source: "static"`.

### Staging Maps (`--staging-map`)

Pass one or more `--staging-map <path>` files to `airsql lineage` (or embed `staging_mappings` / `staged_sources` directly inside a static cross-engine spec or exported definition) to resolve transient staging tables (`_airsql_xjoin_*`, `_airsql_xstg_*`) back to their original logical sources. Files must be UTF-8 JSON, TOML, or YAML; Python files are rejected (`python_execution_forbidden`, exit code `2`).

Two formats are accepted:

1. **Envelope list format (`staging_mappings` or `staged_sources`):**
   - `{"staging_mappings": [...]}` accepts entries with strict keys: required `staging_table` and `source_table` (each a table name string or `Table` mapping), plus optional `binding_name`, `source_dialect`, `extract_sql`, `projected_columns`, `column_mapping`, and `mode` (`"staged"`, `"federated"`, or `"native"`; defaults to `"staged"`).
   - `{"staged_sources": [...]}` accepts the same keys and also accepts exported `CrossEngineExecutionResult.to_dict()['staged_sources']` entries directly, ignoring execution-only runtime stats (`execution_dialect`, `pushed_predicates`, `pushed_at_extract`, `selected_route`, `selected_strategy`, `staging_route`, `rows_staged`, `bytes_staged`).
   - Providing both `staging_mappings` and `staged_sources` in the same document fails with `conflicting_staging_mappings` (exit code `2`).
2. **Direct mapping format:** Maps each staging table key directly to a logical source table string or an options mapping (same keys as above except `staging_table`):
   - String shorthand: `{"ds._airsql_xjoin_orders_abc": "public.orders"}`
   - Mapping form: `{"ds._airsql_xjoin_orders_abc": {"source_table": {"conn_id": "pg", "table_name": "public.orders", "db_type": "postgres"}, "extract_sql": "SELECT id, amount FROM public.orders", "mode": "staged"}}`

```json
{
  "staging_mappings": [
    {
      "staging_table": "ds._airsql_xjoin_orders_abc",
      "source_table": {
        "conn_id": "pg",
        "table_name": "public.orders",
        "db_type": "postgres"
      },
      "binding_name": "pg_orders",
      "source_dialect": "postgres",
      "projected_columns": ["id", "user_id", "amount"],
      "mode": "staged"
    }
  ]
}
```

```bash
airsql lineage staged_query.sql \
  --dialect bigquery \
  --schema schemas/staging.json \
  --staging-map staging_map.json \
  --format json
```

## Exit Codes

| Code | Name | Condition |
|------|------|-----------|
| `0` | `OK` | Validation succeeded, explain plan is allowed, or lineage extraction completed without blocking errors. |
| `1` | `INTERNAL_ERROR` | Unexpected internal error (sanitized; no raw traceback). |
| `2` | `USAGE_ERROR` | Invalid arguments, conflicting inputs, unsupported file format, Python file rejection, parse/schema-format error, `remote_facts_resolved: true`, `--cost-estimator` without `--estimate-cost`, or unavailable online estimator. |
| `3` | `VALIDATION_ERROR` | SQL syntax/analysis error, missing SQL or unresolved `callable` provider, missing/ambiguous relation against schema snapshot, blocking strict column/star diagnostic, or standalone `explain` query with no physical tables. |
| `4` | `PLAN_DENIED` | Cross-engine plan denied by policy or capability rules, or unproven cross-dialect translation refused by the dialect guard. |
| `5` | `MISSING_EXTRA` | Optional dependency missing (for example `sqlglot` from `airsql[analysis]`, `pyyaml` for YAML files, or provider SDKs for opt-in estimators). |

## JSON Output Envelopes

All JSON responses are deterministic (`sort_keys=True`), include `schema_version: 1`, and are recursively redacted.

### `validate`

```json
{
  "authored_dialect": "postgres",
  "command": "validate",
  "ctes": [],
  "diagnostics": [],
  "dialect": "postgres",
  "dialect_guard": { "status": "preserved_native", "preserved_verbatim": true },
  "error": null,
  "execution_dialect": "postgres",
  "exit_code": 0,
  "offline": true,
  "ok": true,
  "output_columns": [
    {
      "expression_sql": "\"o\".\"id\" AS \"id\"",
      "is_computed": false,
      "is_star": false,
      "lineage_complete": true,
      "lineage_status": "complete",
      "name": "id",
      "ordinal": 0,
      "source_columns": [
        {
          "binding_name": "public.orders",
          "column": "id",
          "source": {
            "catalog": null,
            "name": "orders",
            "quoted_catalog": false,
            "quoted_name": true,
            "quoted_schema": true,
            "schema": "public"
          },
          "source_alias": "o"
        }
      ]
    }
  ],
  "parameters": [],
  "plan_allowed": true,
  "plan_fingerprint": {
    "algorithm": "sha256",
    "component_digests": { "...": "..." }
  },
  "runtime_facts": {
    "connection_credentials": "unknown",
    "live_schema_drift": "unknown",
    "permissions": "unknown",
    "remote_compilation": "unknown",
    "remote_cost": "unknown",
    "remote_row_counts": "unknown",
    "remote_table_bytes": "unknown",
    "sql_template_values": "not_applicable",
    "table_existence": "unknown"
  },
  "schema_version": 1,
  "sources": [],
  "status": "valid",
  "valid": true
}
```

`plan_allowed`, `plan_fingerprint`, and `dialect_guard` are included only when cross-engine planning or cross-dialect checking runs.

### `explain`

```json
{
  "command": "explain",
  "cost_estimation": {
    "estimate": null,
    "mode": "offline",
    "remote_cost": "unknown",
    "remote_cost_estimated": false
  },
  "diagnostics": [],
  "error": null,
  "exit_code": 0,
  "lineage": {
    "cte_count": 0,
    "ctes": [],
    "edge_count": 3,
    "edges": [],
    "output_column_count": 3,
    "output_columns": [],
    "source_count": 2,
    "sources": []
  },
  "offline": true,
  "ok": true,
  "plan": {
    "authored_dialect": "postgres",
    "dependencies": [],
    "destination": {},
    "dialect_guard": {},
    "executable_sql": "...",
    "execution_conn_id": "bq",
    "execution_dialect": "bigquery",
    "execution_engine": "bigquery",
    "fingerprint": {},
    "is_allowed": true,
    "moved_sources": [],
    "optimization": {},
    "original_sql": "...",
    "reasons": [],
    "remote_cost_estimated": false,
    "remote_facts_used": false,
    "requires_movement": true,
    "source_bindings": [],
    "sql_status": "static",
    "static_cost": {},
    "warnings": []
  },
  "runtime_facts": {
    "connection_credentials": "unknown",
    "live_schema_drift": "unknown",
    "permissions": "unknown",
    "remote_compilation": "unknown",
    "remote_cost": "unknown",
    "remote_row_counts": "unknown",
    "remote_table_bytes": "unknown",
    "sql_template_values": "not_applicable",
    "table_existence": "unknown"
  },
  "schema_version": 1,
  "status": "allowed"
}
```

### `lineage`

```json
{
  "command": "lineage",
  "ctes": [],
  "destination": {
    "asset_uri": "airsql://database/bq/proj.ds.out",
    "conn_id": "bq",
    "engine": "bigquery",
    "identifier": {
      "catalog": "proj",
      "name": "out",
      "quoted_catalog": false,
      "quoted_name": false,
      "quoted_schema": false,
      "schema": "ds"
    },
    "staged": false,
    "via_staging_tables": []
  },
  "diagnostics": [],
  "dialect": "bigquery",
  "edges": [
    {
      "binding_name": "pg_orders",
      "output_column": "amount",
      "source": {
        "catalog": null,
        "name": "orders",
        "quoted_catalog": false,
        "quoted_name": false,
        "quoted_schema": false,
        "schema": "public"
      },
      "source_alias": "o",
      "source_column": "amount",
      "source_conn_id": "pg",
      "source_uri": "airsql://database/pg/public.orders",
      "staged": true,
      "transformation": "direct",
      "via_ctes": [],
      "via_staging_tables": ["ds._airsql_xjoin_orders_abc"]
    }
  ],
  "error": null,
  "exit_code": 0,
  "lineage_level": "column",
  "lineage_status": "complete",
  "logical_sources": [
    {
      "asset_uri": "airsql://database/pg/public.orders",
      "binding_name": "pg_orders",
      "conn_id": "pg",
      "engine": "postgres",
      "identifier": {
        "catalog": null,
        "name": "orders",
        "quoted_catalog": false,
        "quoted_name": false,
        "quoted_schema": false,
        "schema": "public"
      },
      "staged": true,
      "via_staging_tables": ["ds._airsql_xjoin_orders_abc"]
    }
  ],
  "offline": true,
  "ok": true,
  "output_columns": [
    {
      "is_computed": false,
      "is_star": false,
      "lineage_complete": true,
      "lineage_status": "complete",
      "name": "amount",
      "ordinal": 0,
      "source_columns": [
        {
          "binding_name": "pg_orders",
          "column": "amount",
          "source": {
            "catalog": null,
            "name": "orders",
            "quoted_catalog": false,
            "quoted_name": false,
            "quoted_schema": false,
            "schema": "public"
          },
          "source_alias": "o"
        }
      ],
      "via_staging_tables": ["ds._airsql_xjoin_orders_abc"]
    }
  ],
  "plan_mode": "staged",
  "runtime_facts": {
    "connection_credentials": "unknown",
    "live_schema_drift": "unknown",
    "permissions": "unknown",
    "remote_compilation": "unknown",
    "remote_cost": "unknown",
    "remote_row_counts": "unknown",
    "remote_table_bytes": "unknown",
    "sql_template_values": "not_applicable",
    "table_existence": "unknown"
  },
  "schema_version": 1,
  "sources": [],
  "staging_steps": [
    {
      "binding_name": "pg_orders",
      "logical_source": "public.orders",
      "logical_source_uri": "airsql://database/pg/public.orders",
      "mode": "staged",
      "resolved": true,
      "staging_table": "ds._airsql_xjoin_orders_abc"
    }
  ],
  "status": "complete",
  "unique_sources": []
}
```

Staging-aware `lineage` fields and guarantees (in both `--format json` and `--format text`):

- **`lineage_level` & `plan_mode`:** `lineage_level` reports `"column"`, `"partial_column"`, or `"dataset_only"`; `plan_mode` reports `"native"`, `"staged"`, `"mixed"`, or `"unknown"`.
- **`logical_sources` & canonical URIs:** Deduplicated non-transient upstream datasets (`identifier`, `conn_id`, `asset_uri`, `binding_name`, `engine`, `staged`, `via_staging_tables`). Bound aliases (such as `pg_orders` in a cross-engine spec) and mapped transient staging tables (`_airsql_xjoin_*`, `_airsql_xstg_*`) resolve back to original logical tables and canonical `airsql://database/<conn_id>/<fq_table>` URIs.
- **`staging_steps` & enriched `edges`:** `staging_steps` records resolved and unresolved staging hops (`staging_table`, `logical_source`, `logical_source_uri`, `binding_name`, `resolved`, `mode`). Each edge includes `source_uri`, `source_conn_id`, `staged`, and `via_staging_tables`.
- **Unmapped transient staging tables:** An unmapped `_airsql_xjoin_*` or `_airsql_xstg_*` table never produces fabricated edges; it emits a `partial_lineage` warning, degrades `lineage_status` and `lineage_level`, records a step with `resolved: false` (`mode: "unmapped_transient"`), and retains non-transient dataset-level `logical_sources`.
- **Non-disclosure & redaction:** Neither `staging_steps`, `logical_sources`, `output_columns`, nor `edges` ever disclose `extract_sql`, raw SQL expressions, or secrets; all JSON and text outputs remain recursively redacted.

### Error Envelope (Usage, Missing Extra, or Internal Errors)

```json
{
  "command": "explain",
  "error": {
    "code": "invalid_cost_options",
    "details": null,
    "hint": null,
    "message": "--cost-estimator requires --estimate-cost."
  },
  "exit_code": 2,
  "ok": false,
  "schema_version": 1
}
```

## CI Workflow Example

Run all three offline checks in GitHub Actions without database credentials or Airflow runtime access:

```yaml
name: SQL checks

on:
  pull_request:

jobs:
  offline-sql:
    runs-on: ubuntu-latest
    steps:
      - uses: actions/checkout@v4
      - uses: astral-sh/setup-uv@v6
      - run: uv sync --extra analysis
      - name: Validate SQL against static schema
        run: >
          uv run airsql validate sql/orders_summary.sql
          --schema schemas/postgres.json
          --dialect postgres
          --strict
          --format json
      - name: Explain cross-engine plan
        run: >
          uv run airsql explain specs/orders_to_bq.json
          --strict
          --format json
      - name: Extract column lineage artifact
        run: >
          uv run airsql lineage sql/orders_summary.sql
          --schema schemas/postgres.json
          --dialect postgres
          --strict
          --format json > lineage.json
```

## See Also

- [SQL Analysis API Reference](../reference/analysis.md) — `airsql.analysis` binding, rewriting, and column lineage API
- [Planner API Reference](../reference/planner.md) — `airsql.planner` dialect guards, pushdown/pruning, cross-engine explain plans, and plan fingerprinting
