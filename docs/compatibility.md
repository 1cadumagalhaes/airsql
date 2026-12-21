---
icon: lucide/layers
description: "Supported Python, Apache Airflow, Task SDK, provider, pandas, and modular extra combinations for AirSQL, with the empirically verified incompatibilities."
---

# Compatibility Matrix

AirSQL targets the Apache Airflow 3 Task SDK (`airflow.sdk`). Every version in this page was verified empirically — installing the published wheel into a clean virtual environment with zero dev dependencies, parsing DAGs, instantiating every operator, sensor, and transfer class, and round-tripping DataFrames through `airflow.sdk.serde`.

Two sets matter:

- **Minimum compatible set** — the lowest versions AirSQL works with, verified and enforced in CI alongside the package floors declared in `pyproject.toml`. `apache-airflow` itself is a host runtime requirement, not a `pyproject.toml` runtime dependency.
- **Current supported set** — the versions a fresh install resolves to today, and the combination AirSQL is actively tested against.

## Verified Versions

| Component | Declared constraint | Minimum compatible (verified) | Current supported (verified) |
| --- | --- | --- | --- |
| Python | `>= 3.12` | `3.12` / `3.13` | `3.12.16` / `3.13.18` |
| `apache-airflow` | `>= 3.3.1` *(host runtime; not pinned in `pyproject.toml` runtime deps)* | `3.3.1` | `3.4.1` |
| `apache-airflow-task-sdk` | *(via Airflow)* | `1.3.1` | `1.4.1` |
| `apache-airflow-providers-common-sql` | `>= 1.31.0` | `1.31.0` | `3.2.0` |
| `apache-airflow-providers-postgres` | `>= 6.5.4` | `6.5.4` | `7.1.2` |
| `apache-airflow-providers-google` | `>= 19.5.0` | `19.5.0` | `23.1.0` |
| `apache-airflow-providers-openlineage` | `>= 2.10.0` | `2.10.0` | `2.21.2` |
| `apache-airflow-providers-trino` | `>= 6.4.0` | `6.4.0` | `7.0.1` |
| `duckdb` | `>= 1.4.4` | `1.4.4` | `2.0.1` |
| `datafusion` | `>= 50.0.0` | `50.0.0` | `56.0.0` |
| `pandas` | `>= 3.0.1` | `3.0.1` | `3.1.2` |
| `polars` | `>= 1.26.0` | `1.26.0` | `2.2.0` |
| `pyarrow` | `>= 23.0.1` | `23.0.1` | `26.0.1` |
| `pydantic` | `>= 2.12.5` | `2.12.5` | `2.14.4` |
| `minijinja` | `>= 3.1.0` | `3.1.0` | `3.1.0` |
| `sqlalchemy` | `>= 2.0.0` *(Airflow `3.3.1+` requires `>= 2.0.50`)* | `>= 2.0.50` *(unpinned transitive: `2.1.10`)* | `2.1.10` |
| `psycopg[binary,pool]` | `>= 3.3.0` | `3.3.0` | `3.3.10` |
| `db-dtypes` | `>= 1.4.4` | `1.4.4` | `1.9.0` |
| `sqlglot` | `>= 30.40.0` | `30.40.0` | `30.41.0` |

`sqlalchemy` is declared as `>= 2.0.0` for the `postgres` extra, but Apache Airflow `3.3.1+` itself pins `sqlalchemy[asyncio]>= 2.0.50`, so `2.0.50` is the effective floor in any environment that resolves Airflow successfully.

## Modular Extras Profiles

AirSQL splits provider, DataFrame, and lineage integrations into extras. Each profile below was installed in isolation and checked for both presence of what it declares and absence of what it must not pull in.

| Profile | Adds | Notable absences |
| --- | --- | --- |
| `core` (minimal core, the bare `airsql` default in `1.0.0`) | `apache-airflow-providers-common-sql>=1.31.0`, `pydantic>=2.12.5`, `minijinja>=3.1.0` | Optional provider, DataFrame, and OpenLineage checks are skipped with explicit skip reasons; missing extras raise `MissingExtraError` with install commands. |
| `postgres` | `apache-airflow-providers-postgres>=6.5.4`, `psycopg[binary,pool]>=3.3.0`, `sqlalchemy>=2.0.0` | Google/BigQuery, pandas/PyArrow, and OpenLineage stay absent. |
| `bigquery` (alias: `google`) | `apache-airflow-providers-google>=19.5.0`, `db-dtypes>=1.4.4` | `db-dtypes` transitively installs `pandas` and `pyarrow`; `apache-airflow-providers-postgres`, `psycopg`, and `apache-airflow-providers-openlineage` stay absent. |
| `dataframe` (alias: `pandas`) | `pandas>=3.0.1`, `pyarrow>=23.0.1` | PostgreSQL, Google/BigQuery, and OpenLineage stay absent. |
| `openlineage` | `apache-airflow-providers-openlineage>=2.10.0` | PostgreSQL, Google/BigQuery, and pandas/PyArrow stay absent. |
| `analysis` | `sqlglot>=30.40.0` | PostgreSQL, Google/BigQuery, pandas/PyArrow, and OpenLineage stay absent; `import airsql` and `import airsql.analysis` do not load `sqlglot` eagerly. |
| `trino` | `apache-airflow-providers-trino>=6.4.0` | Transitively installs `pandas` without `pyarrow`; `postgres`, `bigquery`, `pyarrow`, `openlineage`, `sqlglot`, `duckdb`, and `datafusion` stay absent; hook/client imports remain lazy. |
| `duckdb` | `duckdb>=1.4.4` | Zero transitive deps; `postgres`, `bigquery`, `pandas`/`pyarrow`, `openlineage`, `sqlglot`, `trino`, and `datafusion` stay absent; imports remain lazy. |
| `datafusion` | `datafusion>=50.0.0` | Transitively installs `pyarrow` without `pandas`; `postgres`, `bigquery`, `pandas`, `openlineage`, `sqlglot`, `trino`, and `duckdb` stay absent; imports remain lazy. |
| `polars` | `polars>=1.26.0` | Zero transitive deps (`postgres`, `bigquery`, `pandas`, `pyarrow`, `openlineage`, `sqlglot`, `trino`, `duckdb`, and `datafusion` stay absent; imports remain lazy). |
| `default` (`0.20.x` bare `airsql` compatibility period) | Core + `postgres` + `bigquery` + `dataframe` | Omits `openlineage`, `analysis`, `trino`, `duckdb`, `datafusion`, and `polars`, so `build_openlineage_facets` returns `None` and calling `airsql.analysis`, optional Trino/DuckDB backends, DataFusion file checks, or `df_type='polars'` raises `MissingExtraError`. |
| `all` | Deduplicated union of `postgres`, `bigquery`, `dataframe`, `openlineage`, `analysis`, `trino`, `duckdb`, `datafusion`, and `polars` | — |

See [Getting Started](getting-started.md) for install commands and the `0.20.x` → `1.0.0` migration path.

## Documented Incompatible Combinations

Each combination below was reproduced, not inferred. The remediation is the first supported configuration that works.

### 1. Python `< 3.12`

**Unsupported.** AirSQL declares `requires-python = ">=3.12"` and uses PEP 695 `type` aliases, which earlier interpreters cannot parse.

*Remediation:* upgrade to Python `3.12` or `3.13`.

### 2. Apache Airflow `2.x` (`< 3.0.0`)

**Unsupported.** AirSQL targets the Airflow 3 Task SDK (`airflow.sdk`); Airflow 2 ships a different decorator and serialization model.

*Remediation:* upgrade to Apache Airflow `>= 3.3.1`.

### 3. Apache Airflow `3.0.x` (`3.0.0` – `3.0.6`, `task-sdk 1.0.x`)

**Incompatible.** Three independent failures:

- `apache-airflow-core 3.0.x` requires `sqlalchemy[asyncio]>= 1.4.49,<2.0`, conflicting with AirSQL's `sqlalchemy>=2.0.0`.
- `airflow.sdk.bases.decorator` does not expose `determine_kwargs`, so `import airsql` fails.
- `airflow.sdk.serde` is absent.

*Remediation:* upgrade to `apache-airflow >= 3.3.1`.

### 4. Apache Airflow `3.1.x` (`3.1.0` – `3.1.8`, `task-sdk 1.1.x`)

**Incompatible.** `airflow.sdk.bases.decorator` still lacks `determine_kwargs`, which breaks `import airsql` and DAG parsing. `3.1.0` additionally fails when unpinned because `structlog>=26` removed `structlog.dev.Styles`.

*Remediation:* upgrade to `apache-airflow >= 3.3.1`.

### 5. Apache Airflow `3.2.x` – `3.3.0` (`task-sdk 1.2.x` – `1.3.0`) with `pandas >= 3.0.1`

**Incompatible for DataFrame XCom serialization** (`@sql.dataframe`, `DataFrameLoadOperator`, `DataFrameMergeOperator`). `airflow.sdk.serde.serialize(df)` raises `TypeError: cannot serialize object of type <class 'pandas.DataFrame'>` because pandas 3.x moved `DataFrame.__module__` to `pandas`, which `apache-airflow-task-sdk` did not support until `1.3.1` (`apache-airflow >= 3.3.1`).

*Remediation:* upgrade every Airflow component — especially workers, which are the processes that deserialize — to `>= 3.3.1`.

### 6. `apache-airflow-providers-openlineage < 2.10.0` on Apache Airflow `>= 3.3.1`

**Incompatible.** The provider installs cleanly and then crashes on import because it references Airflow internals that no longer exist: `airflow.models.Operator` (`2.0.0`), `airflow.utils.module_loading` (`2.1.0` – `2.7.0`), and `airflow.models.mappedoperator` (`2.8.0` – `2.9.0`).

*Remediation:* install `apache-airflow-providers-openlineage >= 2.10.0`. AirSQL's `openlineage` and `all` extras declare this floor.

### 7. `pandas < 3.0.1` or a missing `pyarrow`

**Unsupported.** Both are below AirSQL's dependency floor and break Arrow-backed dtype normalization plus the native Airflow DataFrame XCom serde guarantees.

*Remediation:* install the `dataframe` extra (`pandas>=3.0.1`, `pyarrow>=23.0.1`).

For the DataFrame XCom details — supported backends, payload fidelity, and object-storage offloading — see [XCom Serialization & Compatibility](usage/query/dataframe.md#xcom-serialization-compatibility).

## How CI Validates Compatibility

The [`Compatibility Matrix`](https://github.com/1cadumagalhaes/airsql/blob/main/.github/workflows/compatibility.yml) workflow runs on every `push` to `main`, every `pull_request` to `main`, weekly (`0 6 * * 1` UTC, Mondays), and on `workflow_dispatch`. It uses `fail-fast: false` so one broken cell does not hide the others.

It builds the AirSQL wheel and installs it into a clean isolated virtual environment (`/tmp/compat-venv`) with **zero dev dependencies** across 15 matrix cells:

- `minimum-py312`, `minimum-py313` — exact lower-bound pins from the table above.
- `current-all-py312`, `current-all-py313` — latest resolved versions with the `[all]` extra.
- `extra-core-py312`, `extra-postgres-py312`, `extra-bigquery-py312`, `extra-dataframe-py312`, `extra-openlineage-py312`, `extra-analysis-py312`, `extra-trino-py312`, `extra-duckdb-py312`, `extra-datafusion-py312`, `extra-polars-py312`, `extra-default-py312` — one cell per modular extras profile.

The runner is `scripts/check_compatibility.py` — standalone, zero dev dependencies — and checks:

1. Installed versions and the known-incompatibility guard.
2. Example DAG parsing (`docs/examples/index.md` plus a built-in DAG covering `Table`, `File`, `SQLTransformationDefinition`, and `inspect_static()`).
3. All 17 `@sql.*` decorators.
4. All 12 concrete SQL and DataFrame operators.
5. All 7 transfer operators plus `lookback_where`.
6. Sensors: `PostgresSqlSensor`, `BigQuerySqlSensor`, and `BigQueryTableExistenceSensor`, in sync and deferrable modes.
7. Upstream keyword forwarding via `inspect.signature` plus real instantiation against installed Airflow, Task SDK, and provider classes — including `BigQueryInsertJobTrigger`, `BigQueryTableExistenceTrigger`, `BigQueryInsertJobOperator`, `BigQueryToGCSOperator`, `GCSToBigQueryOperator`, `BigQueryHook`, `GCSHook`, `PostgresHook`, and `TimeDeltaTrigger`.
8. `airflow.sdk.serde` DataFrame round-trip, plus a fresh-subprocess zero-mutation guard.
9. OpenLineage `OperatorLineage` and `SchemaDatasetFacet` emission.
10. Optional-extra boundaries and `MissingExtraError` guidance.

Results are emitted as structured JSON and Markdown, uploaded as CI artifacts, and appended to `$GITHUB_STEP_SUMMARY`. Every skipped check carries an explicit skip reason — there are no silent skips.

## Reproducing the Matrix Locally

The runner needs nothing beyond the wheel and its own dependencies:

```bash
uv build --wheel --out-dir dist
uv venv --python 3.12 /tmp/compat-venv
WHEEL=$(ls dist/*.whl)
uv pip install --python /tmp/compat-venv/bin/python "${WHEEL}[all]" "apache-airflow>=3.3.1"
/tmp/compat-venv/bin/python scripts/check_compatibility.py --profile current --label local-current
```

Swap the profile (`minimum`, `current`, `all`, `core`, `postgres`, `bigquery`, `dataframe`, `openlineage`, `analysis`, `trino`, `duckdb`, `datafusion`, `polars`, `default`) to exercise a different cell.

## Next Steps

- [Getting Started](getting-started.md) — install AirSQL with the extras your DAGs need
- [Local Execution Engines: DuckDB vs DataFusion](architecture/local-engines.md) — benchmark evidence and hardened local-execution contract for DuckDB `2.0.1`
- [XCom Serialization & Compatibility](usage/query/dataframe.md#xcom-serialization-compatibility) — DataFrame payload behavior across Airflow and pandas versions
- [Release Notes](changelog.md) — version history and breaking changes
