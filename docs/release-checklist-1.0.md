---
icon: lucide/clipboard-check
description: "Actionable AirSQL 1.0.0rc1 to 1.0.0 GA release checklist covering API freeze, qualification gate (#74), compatibility CI, minimal-core packaging cutover, upgrade/rollback evidence, and sign-off."
---

# 1.0 Release Checklist (`1.0.0rc1` → `1.0.0`)

This checklist tracks every mandatory gate between AirSQL `0.26.0`, the `1.0.0rc1` release candidate, and `1.0.0` GA. Do not promote `1.0.0` until every box is checked and backed by recorded evidence.

## 1. API Freeze Gate (`#75`)

- [ ] `uv run python scripts/audit_public_api.py --format summary` exits `0` with expected counts (`19` top-level exports + `airsql.main`, `17` decorators, `3` check rules, `25` modules, `12` extras, `86` exceptions, `8` retry entries, `0` active `DeprecationWarning` files, `[]` eager optional imports).
- [ ] `uv run pytest tests/test_public_api_contract.py -q` exits `0` with zero failures.
- [ ] Publish [Public API Freeze (1.0.0)](reference/public-api-freeze.md) and its Portuguese counterpart matching the machine audit output with zero undocumented breaks.
- [ ] Verify [Migrating from AirSQL 0.x to 1.0](migrations/airsql-0x-to-1x.md), [Interoperability Guide](guides/interoperability.md), and [XCom Serialization & Storage Guide](guides/xcom-storage.md) are built and linked from `zensical.toml`.

## 2. End-to-End Qualification & Benchmarks Gate (`#74`)

Tracked externally in GitHub issue **`#74`**: <https://github.com/1cadumagalhaes/airsql/issues/74> and documented in [Release Qualification (1.0)](architecture/release-qualification.md).

- [x] Offline contract suite and live PostgreSQL 16 qualification & benchmark report from `#74` are merged and green on `main` (PR `#137` / commit `7458fd3`: `25` offline contract tests + `15` live PG16 integration tests, plus isolated PostgreSQL `16.16` benchmark `benchmarks/results/release_qualification.json`, SHA-256 `9bf15d02772990fe0845a8c6918325753b4933c132eb5f3497c897d65ec3e14c`).
- [ ] Live-cloud `UNVERIFIED_LIVE_CLOUD` verification gate executed against real credentials/resources (or explicitly waived by the release manager at GA sign-off) across `BigQuery`, `GCS`, `BigQuery EXTERNAL_QUERY`, `AlloyDB FDW`, `BigQuery External/BigLake tables`, `BigQuery Storage Read API`, and `Trino`.
- [ ] Zero unresolved `P0` / `P1` regressions across offline contracts, PostgreSQL 16, and the remaining live-cloud matrix (`BigQuery`, `GCS`, cross-engine transfers, staged publish/replace, SCD2, HITL approvals, dbt/SQLMesh interop, and bounded async metadata I/O) confirmed for GA.
- [ ] Qualification artifact URL or commit SHA recorded in the `#74` issue thread and linked from the `1.0.0` release notes (`7458fd3` / `benchmarks/results/release_qualification.json` recorded locally; final GA release-notes link pending `1.0.0` tag).

## 3. Compatibility Matrix & Example DAG CI Gate

- [ ] `.github/workflows/compatibility.yml` passes all **15 matrix cells** (`minimum-py312`, `minimum-py313`, `current-all-py312`, `current-all-py313`, and all 11 modular extra cells: `core`, `postgres`, `bigquery`, `dataframe`, `openlineage`, `analysis`, `trino`, `duckdb`, `datafusion`, `polars`, `default`).
- [ ] `uv run pytest tests/test_example_dags.py -q` passes for all **7 example files / 13 DAG IDs** with zero eager optional imports.
- [ ] Clean wheel smoke test succeeds with zero dev dependencies:

```bash
uv build --wheel --out-dir dist
uv venv --python 3.12 dist-smoke-venv
WHEEL=$(ls dist/*.whl)
uv pip install --python dist-smoke-venv/bin/python "${WHEEL}[all]" "apache-airflow>=3.3.1"
dist-smoke-venv/bin/python scripts/check_compatibility.py --profile current --label rc1-wheel-smoke
rm -rf dist-smoke-venv
```

- [ ] `uv run ruff format --check .` exits `0`.
- [ ] `uv run zensical build --clean` exits `0` with zero broken links or build issues.

## 4. Packaging Cutover to Minimal-Core Default (`1.0.0`)

Before tagging `1.0.0` GA, remove the `0.20.x` compatibility defaults from `pyproject.toml` `[project.dependencies]`:

- [ ] `[project.dependencies]` contains **only** the minimal core:
  - `apache-airflow-providers-common-sql>=1.31.0`
  - `pydantic>=2.12.5`
  - `minijinja>=3.1.0`
- [ ] Verify bare `airsql` no longer installs `apache-airflow-providers-postgres`, `apache-airflow-providers-google`, `pandas`, `pyarrow`, `sqlalchemy`, `psycopg`, or `db-dtypes` in a clean venv.
- [ ] Confirm missing-extra invocations raise actionable `MissingExtraError` messages naming the package, extra, and install command.
- [ ] Update `scripts/check_compatibility.py` and [Compatibility Matrix](compatibility.md) expectations if any `extra-core` / `default` profile assertion changes at GA cutover.

## 5. Upgrade Evidence Checklist (`0.26.0` → `1.0.0rc1` → `1.0.0`)

Record concrete verification evidence before advancing from staging to production:

| Check | Command / Action | Expected Outcome | Artifact / Run Link | Owner | Status |
| --- | --- | --- | --- | --- | --- |
| Lockfile upgrade | `uv add "airsql[postgres,bigquery,dataframe]==1.0.0rc1"` (or `pip install`) | Resolves cleanly without conflicts against `apache-airflow>=3.3.1` | `TBD (CI run / PR URL)` | `TBD` | `[ ]` |
| Explicit extras audit | Verify installed extras match DAG imports (`postgres`, `bigquery`, `dataframe`, optional `analysis`, `openlineage`, `trino`, `duckdb`, `datafusion`, `polars`) | Zero unintended missing or bloated deps | `TBD (pip freeze / lock diff)` | `TBD` | `[ ]` |
| `MissingExtraError` check | Invoke an uninstalled optional feature in an isolated `core` env | Raises `MissingExtraError` with exact `pip`/`uv` install command | `TBD (compat matrix artifact)` | `TBD` | `[ ]` |
| Canonical URI audit | Search DAG repo for `airsql://postgres/` and `airsql://bigquery/` | `0` legacy dialect-prefixed Asset URIs remaining | `TBD (grep log / PR URL)` | `TBD` | `[ ]` |
| Offline SQL validation | `airsql --version && airsql validate <sql> --schema <schema.json> --dialect postgres --strict` | Exit `0` with no parse/binding errors | `TBD (CI log)` | `TBD` | `[ ]` |
| Staging DAG parse & smoke run | Parse all DAGs and trigger representative read/write/transfer/SCD2 tasks | Zero parse errors; expected rows and `outlet_events` metrics | `TBD (Airflow DagRun URL)` | `TBD` | `[ ]` |
| DataFrame / Parquet XCom round-trip | Run `@sql.dataframe` → `@sql.load_dataframe` across scheduler and worker | Zero `TypeError` serde errors; schema/dtypes preserved | `TBD (Airflow task log)` | `TBD` | `[ ]` |

## 6. Rollback Evidence & Procedure Checklist (`1.0.0rc1` → `0.26.0`)

### Procedure

1. Restore previous pin/lockfile and redeploy scheduler, DAG processor, and workers **together** (never run mixed AirSQL versions):

```bash
# uv (preferred)
uv add "airsql==0.26.0"
# or restore lockfile:
git checkout -- pyproject.toml uv.lock && uv sync --frozen

# pip
pip install "airsql==0.26.0"
```

2. Clean up orphaned staging and working tables **only after confirming no active attempt owns them**:
   - Inspect `_airsql_stg_*` candidate tables and `_airsql_bak_*` backup tables (never run `DROP ... CASCADE` on backup tables).
   - Inspect schema-scoped temporary tables (`temporary_mode='schema'`, e.g., `tmp_etl.*`).
3. Audit durable incremental cursors (`airsql.cursors`) for partial writes on non-atomic targets; reset or backfill affected windows explicitly.
4. Clear or reject any paused `awaiting_input` HITL approval tasks (`airsql.approvals`) before switching DAG versions, because `ApprovalToken` binds to `RunFreshnessIdentity` and the plan fingerprint.

### Non-Rollbackable Airflow Boundaries

!!! caution "Do not downgrade Apache Airflow below active feature floors"
    - **Do not downgrade Apache Airflow below `3.3.1`** while pandas 3.x DataFrame XComs exist in the Airflow metadata DB or object storage (`3.2.x–3.3.0` fail with `TypeError` on `pandas.DataFrame` deserialization).
    - **Do not downgrade Apache Airflow below `3.4.0`** while DAGs using logical `asset_partition_key` or `airsql.partitions` timetables are deployed.

### Rollback Evidence Table

| Check | Command / Action | Expected Outcome | Artifact / Run Link | Owner | Status |
| --- | --- | --- | --- | --- | --- |
| Pin downgrade & redeploy | `uv add "airsql==0.26.0"` (or `pip install "airsql==0.26.0"`) | All Airflow components report `0.26.0` | `TBD (deploy log)` | `TBD` | `[ ]` |
| Staging / temp cleanup | Query warehouse catalog for orphaned `_airsql_stg_*`, `_airsql_bak_*`, and `tmp_etl.*` tables | Zero orphaned tables left from failed RC attempts | `TBD (SQL check output)` | `TBD` | `[ ]` |
| Cursor state integrity | Inspect persisted `airsql.cursors` records for rolled-back pipelines | No unrecorded partial writes or premature watermark advances | `TBD (cursor dump / check)` | `TBD` | `[ ]` |
| Airflow floor verified | Check `airflow version` across scheduler, DAG processor, and workers | `>= 3.3.1` (and `>= 3.4.0` if partitions active) | `TBD (version check output)` | `TBD` | `[ ]` |
| Post-rollback smoke DAG | Re-run baseline DAG parse and smoke task on `0.26.0` | Green run with expected outputs | `TBD (Airflow DagRun URL)` | `TBD` | `[ ]` |

## 7. RC Soak & Final Go/No-Go Sign-Off

- [ ] `1.0.0rc1` soak completed with **`0` open release blockers**.
- [ ] `docs/changelog.md` and `docs/pt/changelog.md` updated with final `1.0.0` release notes and minimal-core upgrade callout.
- [ ] Package built and published to PyPI (`airsql==1.0.0`).
- [ ] GitHub Release tagged and published with release notes and `#74` / `#75` references.
- [ ] Post-release smoke check executed from PyPI (`uv pip install "airsql[all]==1.0.0"` + import/CLI `--version` verification).
- [ ] Release Go/No-Go sign-off recorded (Maintainer: `TBD`, Date: `TBD`).

## Related Pages

- [Public API Freeze (1.0.0)](reference/public-api-freeze.md) — frozen surface, exceptions, retries, and extras
- [Release Qualification (1.0)](architecture/release-qualification.md) — PG16 qualification suite, `1edd245` contracts, benchmarks, and live-cloud matrix
- [Compatibility Matrix](compatibility.md) — verified versions and incompatibility reproductions
- [Migrating from AirSQL 0.x to 1.0](migrations/airsql-0x-to-1x.md) — detailed upgrade and rollback guide
- [Interoperability Guide](guides/interoperability.md) — dbt, SQLMesh, `dlt`, and cross-engine boundaries
- [XCom Serialization & Storage Guide](guides/xcom-storage.md) — DataFrame, Polars, and Parquet storage patterns
- [Release Notes](changelog.md) — historical version changelog
