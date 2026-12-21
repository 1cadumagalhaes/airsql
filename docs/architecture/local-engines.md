---
icon: lucide/scale
description: "Evidence-based architecture decision comparing DuckDB 2.0.1 and DataFusion 56.0.0 as optional local execution engines for AirSQL (#87, informing #64 and #49)."
---

# Local Execution Engines: DuckDB vs DataFusion

This architecture decision records the empirical comparison between **DuckDB `2.0.1`** and **Apache DataFusion Python `56.0.0`** run for AirSQL issue `#87`. It informs two downstream optional integrations without changing `pyproject.toml` or `uv.lock` today:

- **Issue `#64`** — bounded multi-source local execution alongside the optional Trino provider.
- **Issue `#49`** — optional pre-load file [`@sql.check`](../usage/query/check.md) evaluation over `ObjectStoragePath` via Airflow Common SQL's DataFusion integration.

All measurements in this page come verbatim from `benchmarks/results/latest.json` (107,571 bytes, SHA-256 `b5727a57f79d9b7d27df9b19e7fadca4fcd784cb791f4c8f3533ee4dca46ab3e`).

## Decision Summary

**Neither DuckDB nor DataFusion belongs in `airsql` core or `default` dependencies.** Both engines stay strictly optional extras with zero eager top-level imports.

| Boundary | Recommendation | Primary evidence |
| --- | --- | --- |
| `core` / `default` | **Neither engine** | Avoids adding `61.53 MiB` (`duckdb`) or `269.86 MiB` (`datafusion` + transitive deps) and native binary wheels to DAG-parsing and remote-only Airflow environments. |
| `airsql[duckdb]` (`#64`) | **Primary engine for bounded multi-source local execution** (alongside optional Trino) | Zero transitive deps (`61.53 MiB`, 1 package vs `269.86 MiB`, 4 packages; `61.028 MiB` vs `119.614 MiB` wheel delta even when `pyarrow` is already installed), ~1.9× (`1.87×`) lower cold-import baseline `VmHWM` (`39.92 MiB` vs `74.74 MiB`), lower peak `VmHWM` across all `15/15` measured workloads, native engine-level path allowlisting and lockdown (`allowed_directories` → `enable_external_access = false` → `lock_configuration = true`), and native disk-spill cap (`max_temp_directory_size`). |
| `airsql[datafusion]` (`#49`) | **Strictly scoped to optional pre-load file `@sql.check` over `ObjectStoragePath`** | Competitive or faster execution on scan, join, and medium-to-large DQ (`large` `dq_checks`: exec `375.12 ms` vs `425.57 ms`, wall `409.65 ms` vs `570.05 ms`), lower process startup/teardown overhead on small/medium wall clock (`init_ms_median` `~35–37 ms` vs `~85–97 ms`), and alignment with Airflow Common SQL DataFusion. Requires AirSQL-side guards (`SQLOptions`, `validate_approved_path`, and an external spill monitor) because DataFusion Python `56.0.0` lacks engine-level local path allowlisting and a native `max_temp_directory_size` cap. |

### Why Not a Single Engine Everywhere?

A single-engine option (`duckdb` only) would minimize packaging surface, memory footprint, and engine-level security code. Keeping `airsql[datafusion]` as a second optional extra is justified **only** by `#49`'s direct integration with Airflow Common SQL's DataFusion path over `ObjectStoragePath` — not as a general-purpose local fallback. For `#64` (bounded multi-source local execution), AirSQL stays on `airsql[duckdb]` alongside optional Trino.

### Cross-Cutting Mandatory Contract (Both Engines)

1. **Zero eager top-level imports.** Importing `airsql` or `airsql.planner` must never import `duckdb` or `datafusion`.
2. **Actionable missing-extra failure.** When an operator or policy requests an engine that is not installed, raise `MissingExtraError` (`airsql._extras`) with the exact install command (for example, `pip install "airsql[duckdb]"` or `pip install "airsql[datafusion]"`).
3. **Parent-owned per-attempt spill cleanup.** Both engines left residual spill files behind on disk after `SIGTERM` and `SIGKILL` during active spill (`6/6` cleanup probes verified). Every execution path must own a per-attempt temporary spill directory cleaned up by a parent-owned guard (`SpillDirectoryGuard` / operator `finally`).
4. **OS memory headroom above engine limits.** Reserve **+160–270 MiB** of OS memory headroom above the configured engine `memory_limit` / `fair_spill_pool` for Python, PyArrow, and allocator overhead. Observed peak `VmHWM` exceeded the configured cap by `+164.68 MiB` (`duckdb`, `large`/128 MB: `292.68 MiB`), `+256.36 MiB` (`datafusion`, `large`/128 MB: `384.36 MiB`), `+160.3 MiB` (`duckdb`, `large`/256 MB: `416.3 MiB`), `+240.27 MiB` (`datafusion`, `medium`/64 MB: `304.27 MiB`), and `+172.6 MiB` before `OutOfMemoryException` (`duckdb`, `large`/64 MB: `236.6 MiB`).

## Methodology, Host & Reproducibility

Every run executes inside a fresh isolated subprocess with deterministic synthetic Parquet files generated via pure `pyarrow` and arithmetic (no `random`, no `numpy`). Results, scripts, and tests live in:

- `benchmarks/README.md` — harness overview, schema definitions, and CLI flags
- `benchmarks/results/latest.json` — full structured JSON artifact (SHA-256 `b5727a57f79d9b7d27df9b19e7fadca4fcd784cb791f4c8f3533ee4dca46ab3e`)
- `tests/test_engine_benchmark.py` — unit and `importorskip` parity tests (including live DQ scalar checks against `expected_dq`)

### Recorded Environment

| Field | Value |
| --- | --- |
| Timestamp (UTC) | `2026-12-20T23:40:16.520564+00:00` |
| OS / Kernel / Arch | `Linux 7.0.0-1017-oracle` (`aarch64`) |
| CPUs / RAM | `2` CPUs, `11924.4 MiB` total RAM |
| Python | `3.12.16` |
| Engines & Arrow | `duckdb 2.0.1`, `datafusion 56.0.0`, `pyarrow 26.0.1` |
| CLI parameters | `scales=small,medium,large`, `repeats=3`, `memory_limit_mb=1024`, `spill_caps_mb=64,128,256`, `threads=2` |

### Dataset Manifest

Each scale writes **6 Zstd-compressed Parquet files**: 4 `orders` partitions (`orders_part_00.parquet` .. `orders_part_03.parquet`) and 2 `customers` partitions (`customers_part_00.parquet` .. `customers_part_01.parquet`). For `#49`, deterministic DQ violations (duplicate keys, negative amounts, and orphan foreign keys) are injected **strictly past row 100** (specifically at rows `> 150`, as documented in `benchmarks/README.md`) so naive head-sampling checks miss them.

| Scale | `orders` files / rows | `customers` files / rows | Total bytes | `null_amount_rows` | `negative_amount_rows` | `orphan_fk_rows` | `duplicate_key_groups` |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `small` | 4 / 100,000 | 2 / 10,000 | 2,783,751 | 5,000 | 100 | 500 | 100 |
| `medium` | 4 / 500,000 | 2 / 50,000 | 14,551,209 | 25,000 | 500 | 2,500 | 100 |
| `large` | 4 / 2,000,000 | 2 / 200,000 | 60,014,008 | 100,000 | 2,000 | 10,000 | 100 |

### Reproducing the Run

Both engines are installed ephemerally with `--no-project --with ...` so `pyproject.toml` and `uv.lock` stay untouched. Pass `--threads 2` to match the recorded run (the CLI default is `4`):

```bash
uv run --no-project --with duckdb --with datafusion --with pyarrow \
  python benchmarks/local_engines_benchmark.py \
  --scales small,medium,large \
  --repeats 3 \
  --memory-limit-mb 1024 \
  --spill-caps-mb 64,128,256 \
  --threads 2 \
  --output-json benchmarks/results/latest.json
```

## Empirical Comparison

### Dependency Footprint & Cold Import

Measured in disposable `uv venv` environments per engine. Note that `ru_maxrss_mib` (`110.02 MiB` for both entries) reflects the parent runner process high-water mark, so `baseline_vm_hwm_mib_median` is the per-engine cold-import memory metric.

| Engine | Version | `site_packages_mib` | Packages | Per-package size (`MiB`) | Cold import samples (`ms`) | Cold import median (`ms`) | Baseline `VmHWM` median (`MiB`) |
| --- | --- | ---: | ---: | --- | --- | ---: | ---: |
| `duckdb` | `2.0.1` | `61.53` | `1` | `duckdb`: `61.028` | `153.7`, `54.39`, `52.87` | `54.39` | `39.92` |
| `datafusion` | `56.0.0` | `269.86` | `4` | `pyarrow`: `148.911`, `datafusion`: `119.614`, `typing_extensions`: `0.174`, `cloudpickle`: `0.066` | `173.5`, `56.05`, `52.35` | `56.05` | `74.74` |

Even in environments where `pyarrow` is already installed (such as `airsql[dataframe]` or `airsql[bigquery]`), `datafusion` adds `119.614 MiB` — nearly double DuckDB's `61.028 MiB` wheel size — and starts with a `1.87×` higher cold-import `VmHWM` (`74.74 MiB` vs `39.92 MiB`). Cold import latency medians are effectively tied (`54.39 ms` vs `56.05 ms`).

### Workload Latency & Peak RSS (`VmHWM`)

All main workloads ran with `memory_limit_mb=1024`, `max_spill_mb=1024`, `threads=2`, and `3` fresh subprocess repeats per `(scale, workload, engine)`. Every main workload recorded `status="ok"` and `peak_spill_bytes_max=0`.

| Scale | Workload | Engine | Rows | `init_ms` med | `exec_ms` min / med / max | `wall_ms` med | `VmHWM` max (`MiB`) |
| --- | --- | --- | ---: | ---: | --- | ---: | ---: |
| `small` | `parquet_scan` | `duckdb` | 500 | 93.04 | 16.58 / 17.82 / 24.68 | 118.7 | 183.66 |
| `small` | `parquet_scan` | `datafusion` | 500 | 34.86 | 14.52 / 15.9 / 25.03 | 51.69 | 221.3 |
| `small` | `multi_table_join` | `duckdb` | 24 | 86.44 | 21.77 / 23.76 / 28.23 | 114.72 | 184.29 |
| `small` | `multi_table_join` | `datafusion` | 24 | 37.07 | 15.43 / 15.82 / 17.58 | 52.78 | 217.1 |
| `small` | `aggregations` | `duckdb` | 18 | 90.48 | 16.54 / 16.86 / 39.51 | 111.7 | 185.86 |
| `small` | `aggregations` | `datafusion` | 18 | 35.03 | 12.64 / 16.01 / 17.31 | 51.44 | 217.59 |
| `small` | `dq_checks` | `duckdb` | 4 | 92.97 | 30.89 / 33.63 / 34.69 | 128.79 | 185.57 |
| `small` | `dq_checks` | `datafusion` | 4 | 35.78 | 24.06 / 25.8 / 31.6 | 61.81 | 226.9 |
| `small` | `spill_stress` | `duckdb` | 100 | 88.66 | 29.6 / 43.54 / 52.85 | 137.62 | 199.42 |
| `small` | `spill_stress` | `datafusion` | 100 | 37.37 | 26.95 / 29.57 / 50.58 | 67.24 | 233.34 |
| `medium` | `parquet_scan` | `duckdb` | 500 | 95.07 | 50.79 / 77.75 / 116.31 | 187.0 | 208.14 |
| `medium` | `parquet_scan` | `datafusion` | 500 | 34.87 | 49.02 / 61.29 / 73.52 | 104.81 | 249.6 |
| `medium` | `multi_table_join` | `duckdb` | 24 | 89.67 | 86.45 / 91.3 / 129.05 | 194.76 | 201.57 |
| `medium` | `multi_table_join` | `datafusion` | 24 | 37.33 | 60.0 / 67.51 / 110.2 | 105.06 | 224.93 |
| `medium` | `aggregations` | `duckdb` | 18 | 87.14 | 42.56 / 42.64 / 78.57 | 135.83 | 203.38 |
| `medium` | `aggregations` | `datafusion` | 18 | 35.13 | 39.99 / 41.72 / 50.1 | 85.41 | 233.08 |
| `medium` | `dq_checks` | `duckdb` | 4 | 84.65 | 97.32 / 108.82 / 109.72 | 202.0 | 208.14 |
| `medium` | `dq_checks` | `datafusion` | 4 | 36.46 | 70.17 / 71.1 / 105.48 | 107.79 | 276.84 |
| `medium` | `spill_stress` | `duckdb` | 100 | 96.66 | 101.94 / 109.34 / 169.79 | 209.73 | 228.75 |
| `medium` | `spill_stress` | `datafusion` | 100 | 34.69 | 114.55 / 114.67 / 118.12 | 149.63 | 280.25 |
| `large` | `parquet_scan` | `duckdb` | 500 | 99.62 | 261.2 / 379.26 / 379.75 | 490.41 | 238.13 |
| `large` | `parquet_scan` | `datafusion` | 500 | 51.33 | 172.52 / 191.77 / 411.94 | 231.51 | 290.86 |
| `large` | `multi_table_join` | `duckdb` | 24 | 88.7 | 259.36 / 259.59 / 266.85 | 359.23 | 234.48 |
| `large` | `multi_table_join` | `datafusion` | 24 | 35.97 | 184.56 / 187.84 / 211.04 | 224.03 | 268.91 |
| `large` | `aggregations` | `duckdb` | 18 | 96.91 | 135.95 / 138.9 / 173.8 | 249.19 | 231.42 |
| `large` | `aggregations` | `datafusion` | 18 | 101.66 | 150.88 / 360.18 / 555.41 | 462.06 | 264.49 |
| `large` | `dq_checks` | `duckdb` | 4 | 132.03 | 424.98 / 425.57 / 711.5 | 570.05 | 288.7 |
| `large` | `dq_checks` | `datafusion` | 4 | 35.84 | 334.2 / 375.12 / 480.98 | 409.65 | 389.17 |
| `large` | `spill_stress` | `duckdb` | 100 | 86.51 | 334.25 / 348.91 / 538.28 | 450.52 | 334.8 |
| `large` | `spill_stress` | `datafusion` | 100 | 41.35 | 681.31 / 764.92 / 854.89 | 806.52 | 347.21 |

Key observations:

- **Wall vs exec startup/teardown.** DuckDB shows higher fixed per-subprocess initialization and teardown overhead (`init_ms_median` `84.65–132.03 ms` vs DataFusion's `34.69–101.66 ms`), which dominates `small` and `medium` `wall_ms_median`. On `exec_ms_median`, the gap at `small` is modest (within `~1–14 ms`).
- **Winners at `large` (2M `orders`, 200k `customers`).** DataFusion was faster on `parquet_scan` (`191.77 ms` vs `379.26 ms`), `multi_table_join` (`187.84 ms` vs `259.59 ms`), and `dq_checks` (`375.12 ms` vs `425.57 ms`). DuckDB was faster on `aggregations` (`138.9 ms` vs `360.18 ms`) and `spill_stress` (`348.91 ms` vs `764.92 ms`).
- **Peak memory (`VmHWM`).** DuckDB used less peak resident memory in **all `15/15` `(scale, workload)` pairs**, saving between `12.41 MiB` (`large` `spill_stress`) and `100.47 MiB` (`large` `dq_checks`).

### Spill-to-Disk Matrix

The spill matrix runs `spill_stress` under tight `memory_limit_mb` caps (`64`, `128`, `256`). The harness sets `max_spill_mb = max(cap_mb * 4, 256)`, so effective disk-spill caps are `256 MB` (`268,435,456 B`) for the `64 MB` row, `512 MB` (`536,870,912 B`) for `128 MB`, and `1024 MB` for `256 MB`.

| Scale | Memory cap (`MB`) | Effective `max_spill_mb` | Engine | Enforcement | Status / Error | `exec_ms` | `wall_ms` | `VmHWM` (`MiB`) | `peak_spill_bytes` | `post_close_spill_bytes` | `residual_spill_bytes` |
| --- | ---: | ---: | --- | --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| `small` | 64 | 256 | `duckdb` | `engine_native` | `ok` | 30.67 | 123.4 | 192.0 | 0 | 0 | 0 |
| `small` | 64 | 256 | `datafusion` | `external_monitor` | `ok` | 26.73 | 62.92 | 226.59 | 0 | 0 | 0 |
| `small` | 128 | 512 | `duckdb` | `engine_native` | `ok` | 73.84 | 268.74 | 194.17 | 0 | 0 | 0 |
| `small` | 128 | 512 | `datafusion` | `external_monitor` | `ok` | 25.51 | 61.28 | 226.83 | 0 | 0 | 0 |
| `small` | 256 | 1024 | `duckdb` | `engine_native` | `ok` | 46.73 | 160.32 | 196.04 | 0 | 0 | 0 |
| `small` | 256 | 1024 | `datafusion` | `external_monitor` | `ok` | 24.83 | 59.65 | 226.97 | 0 | 0 | 0 |
| `medium` | 64 | 256 | `duckdb` | `engine_native` | `ok` | 131.35 | 228.05 | 216.84 | 0 | 0 | 0 |
| `medium` | 64 | 256 | `datafusion` | `external_monitor` | `ok` | 269.85 | 306.39 | 304.27 | 2,148,448 | 0 | 0 |
| `medium` | 128 | 512 | `duckdb` | `engine_native` | `ok` | 107.18 | 211.74 | 224.3 | 0 | 0 | 0 |
| `medium` | 128 | 512 | `datafusion` | `external_monitor` | `ok` | 637.76 | 712.47 | 266.93 | 0 | 0 | 0 |
| `medium` | 256 | 1024 | `duckdb` | `engine_native` | `ok` | 108.3 | 231.28 | 228.06 | 0 | 0 | 0 |
| `medium` | 256 | 1024 | `datafusion` | `external_monitor` | `ok` | 125.11 | 161.8 | 281.2 | 0 | 0 | 0 |
| `large` | 64 | 256 | `duckdb` | `engine_native` | `oom_or_error` (`OutOfMemoryException`) | 0.0 | 186.38 | 236.6 | 0 | 0 | 0 |
| `large` | 64 | 256 | `datafusion` | `external_monitor` | `spill_cap_exceeded` (`SpillCapExceeded`) | — | — | — | 270,194,656 | — | 0 |
| `large` | 128 | 512 | `duckdb` | `engine_native` | `ok` | 668.32 | 805.22 | 292.68 | 0 | 0 | 0 |
| `large` | 128 | 512 | `datafusion` | `external_monitor` | `ok` | 5878.82 | 5943.32 | 384.36 | 425,699,592 | 0 | 0 |
| `large` | 256 | 1024 | `duckdb` | `engine_native` | `ok` | 958.52 | 1062.17 | 416.3 | 1,474,560 | 0 | 0 |
| `large` | 256 | 1024 | `datafusion` | `external_monitor` | `ok` | 651.45 | 695.77 | 356.34 | 0 | 0 | 0 |

Failure details and variability notes:

- **`large` / `64 MB` (`duckdb`):** `OutOfMemoryException` — `"could not allocate block of size 256.0 KiB (60.9 MiB/61.0 MiB used)"`. Failed cleanly inside the engine with `0` bytes spilled and `0` residual bytes.
- **`large` / `64 MB` (`datafusion`):** Terminated via `SIGTERM` by the `external_monitor` (`SpillCapExceeded`) after spill usage reached `270,194,656 B` against the `268,435,456 B` cap (`+1,759,200 B` overshoot). Brief overshoot is inherent to 25 ms polling because DataFusion Python `56.0.0` exposes no native `max_temp_directory_size` setter. Pre-cleanup left `32` files (`270,194,656 B`); `SpillDirectoryGuard` reduced residual files/bytes to `0`.
- **Run-to-run variability at `large` / `128 MB`.** In the spill matrix run, DuckDB reported `peak_spill_bytes=0`, whereas in the active-spill cleanup probe at the same `large` / `128 MB` configuration, DuckDB spilled `15,990,784 B` (4 files) and completed cleanly. Parallel scheduling and allocator timing can shift whether a borderline query stays in RAM or spills.

### Result Type Parity Matrix

Across all 3 scales × 5 workloads (`15/15` cells), **`values_equal=True` with `0` value mismatches**. Every Arrow column type difference below was identical across `small`, `medium`, and `large`:

| Workload | `values_equal` | `schema_exact_match` | Arrow column type diffs (`duckdb` vs `datafusion`) |
| --- | --- | --- | --- |
| `parquet_scan` | `true` | `false` | `region`, `status`: `string` vs `string_view`; `created_at_utc`: `timestamp[us, tz=Etc/UTC]` vs `timestamp[us, tz=UTC]` |
| `multi_table_join` | `true` | `false` | `segment`, `region`: `string` vs `string_view`; `gross_amount`, `total_credit_limit`: `decimal128(38, 2)` vs `decimal128(28, 2)`; `avg_amount`: `double` vs `decimal128(22, 6)` |
| `aggregations` | `true` | `false` | `region`, `status`: `string` vs `string_view`; `sum_amount`: `decimal128(38, 2)` vs `decimal128(28, 2)`; `avg_amount`: `double` vs `decimal128(22, 6)`; `min_created_utc`: `timestamp[us, tz=Etc/UTC]` vs `timestamp[us, tz=UTC]` |
| `dq_checks` | `true` | `false` | `null_rate.null_amount_rows`: `decimal128(38, 0)` vs `int64` *(sub-checks `negative_amount`, `orphan_fk`, and `duplicate_keys` are exact schema matches: `schema_exact_match=true`)* |
| `spill_stress` | `true` | `false` | `region`, `segment`, `first_note`, `last_note`: `string` vs `string_view`; `total_amount`: `decimal128(38, 2)` vs `decimal128(28, 2)`; `avg_amount`: `double` vs `decimal128(22, 6)` |

> **DQ ground-truth note.** `benchmarks/results/latest.json` stores aggregate run metadata and parity diffs rather than raw `dq_checks` scalar outputs. Live verification that both engines' `dq_checks` SQL results match `DatasetManifest.expected_dq` runs in `tests/test_engine_benchmark.py`.

#### Normalization Rules for AirSQL Operators & Check Evaluators

1. **String views:** normalize Arrow `string_view` to `string` (or UTF-8 Python `str`) before downstream XCom/contract comparisons.
2. **UTC timezone aliases:** canonicalize `Etc/UTC` and `UTC` to UTC when checking schema contracts.
3. **`SUM(decimal128(18, 2))` precision:** do not hardcode exact `decimal128(38, 2)` vs `decimal128(28, 2)` precision across engines; widen or compare against the AirSQL `SchemaContract` target precision/scale.
4. **`AVG(decimal128(18, 2))`:** DuckDB returns `double` while DataFusion returns `decimal128(22, 6)`; cast explicitly according to target contract or tolerance rules.
5. **`SUM(CASE ...)` counters in DQ checks:** DuckDB returns `decimal128(38, 0)` while DataFusion returns `int64`; coerce integer-scale counts with `CAST(... AS BIGINT)` in SQL or normalize to Python `int` in check evaluators.

### Security Isolation & Extension Lockdown

All **`13/13` security probes passed** (`6/6` DuckDB, `7/7` DataFusion):

| Engine | Probe | Expected | Status | Passed | Error type |
| --- | --- | --- | --- | --- | --- |
| `duckdb` | `allowed_read` | `allowed` | `allowed` | `true` | `—` |
| `duckdb` | `outside_path` | `blocked` | `blocked` | `true` | `PermissionException` |
| `duckdb` | `https_uri` | `blocked` | `blocked` | `true` | `PermissionException` |
| `duckdb` | `s3_uri` | `blocked` | `blocked` | `true` | `PermissionException` |
| `duckdb` | `install_httpfs` | `blocked` | `blocked` | `true` | `PermissionException` |
| `duckdb` | `reenable_external_access` | `blocked` | `blocked` | `true` | `InvalidInputException` |
| `datafusion` | `allowed_read` | `allowed` | `allowed` | `true` | `—` |
| `datafusion` | `guard_outside_path` | `blocked` | `blocked` | `true` | `PermissionError` |
| `datafusion` | `guard_https_uri` | `blocked` | `blocked` | `true` | `PermissionError` |
| `datafusion` | `guard_s3_uri` | `blocked` | `blocked` | `true` | `PermissionError` |
| `datafusion` | `engine_https_uri` | `blocked` | `blocked` | `true` | `Exception` |
| `datafusion` | `engine_s3_uri` | `blocked` | `blocked` | `true` | `Exception` |
| `datafusion` | `ddl_create_external_table` | `blocked` | `blocked` | `true` | `ValueError` |

#### Verified DuckDB `2.0.1` Configuration Ordering Requirement

Passing `allowed_directories` and `enable_external_access = false` together inside `duckdb.connect(config=...)` raises `InvalidInputException`. Hardening statements **must** run in this exact order after connecting (with extension autoload/autoinstall and community extensions disabled in `config=`):

1. `SET allowed_directories = ?` (including approved input roots **and** the attempt spill directory)
2. `SET enable_external_access = false`
3. `SET lock_configuration = true`

DataFusion `56.0.0` relies on **AirSQL-side guards**: `validate_approved_path` (rejecting URI schemes, null bytes, glob metacharacters, and paths outside `allowed_roots`), no `register_object_store(...)` calls, `SQLOptions().with_allow_ddl(False).with_allow_dml(False).with_allow_statements(False)`, and the external spill monitor.

### Active-Spill Cancellation & Timeout Cleanup

All **`6/6` cleanup probes passed** on `large` at `memory_limit_mb=128` (`max_spill_mb=512`). Every signaled run observed active spill on disk *before* sending the signal (`spill_observed_before_signal=true`).

| Engine | Mode | Return code | Signal sent | `query_started` | `spill_observed_before_signal` | `peak_spill_files` | `peak_spill_bytes` | `post_close_spill_bytes` | `pre_cleanup_spill_files` | `pre_cleanup_spill_bytes` | `residual_files` | `residual_bytes` |
| --- | --- | ---: | --- | --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `duckdb` | `normal` | `0` | `—` | `true` | `false` | 4 | 15,990,784 | 0 | 0 | 0 | 0 | 0 |
| `duckdb` | `sigterm` | `-15` | `SIGTERM` | `true` | `true` | 3 | 458,752 | `—` | 3 | 458,752 | 0 | 0 |
| `duckdb` | `timeout_sigkill` | `-9` | `SIGKILL` | `true` | `true` | 4 | 1,048,576 | `—` | 4 | 1,048,576 | 0 | 0 |
| `datafusion` | `normal` | `0` | `—` | `true` | `false` | 24 | 354,902,969 | 0 | 0 | 0 | 0 | 0 |
| `datafusion` | `sigterm` | `-15` | `SIGTERM` | `true` | `true` | 1 | 738,544 | `—` | 1 | 738,544 | 0 | 0 |
| `datafusion` | `timeout_sigkill` | `-9` | `SIGKILL` | `true` | `true` | 1 | 6,114,912 | `—` | 1 | 6,114,912 | 0 | 0 |

Normal exit self-cleans (`post_close_spill_bytes=0`) on both engines, but **neither engine can clean up after `SIGTERM` or `SIGKILL`**. Both left active temporary files behind (`458,752 B`–`6,114,912 B`), which `SpillDirectoryGuard` cleared to `0` residual files and `0` residual bytes.

## Optional Extra Boundaries & Lazy-Import Contract

Neither extra is added to `pyproject.toml` or `uv.lock` in `#87`; they are scheduled for `#64` and `#49`. See the [Compatibility Matrix](../compatibility.md) for current profiles.

| Extra | Status in `#87` | Intended scope | Engine dependency | Import & error contract |
| --- | --- | --- | --- | --- |
| `core` | Existing | Bare `airsql` default (`1.0.0`) | None | No local engine imports; requesting one raises `MissingExtraError`. |
| `default` | Existing | `0.20.x` compatibility profile (`core` + `postgres` + `bigquery` + `dataframe`) | None | Neither DuckDB nor DataFusion is pulled in. |
| `airsql[duckdb]` | Planned (`#64`) | Bounded multi-source local execution alongside optional Trino provider | `duckdb` (zero transitive deps) | Lazy import only; missing extra raises `MissingExtraError` with install hint. |
| `airsql[datafusion]` | Planned (`#49`) | Optional pre-load file `@sql.check` over `ObjectStoragePath` via Airflow Common SQL DataFusion | `datafusion` (pulls `pyarrow`, `cloudpickle`, `typing_extensions`) | Lazy import only; missing extra raises `MissingExtraError` with install hint; enforces AirSQL-side guards and external spill monitor. |

## Planner Policy Rules (`airsql.planner`)

Local engine execution plugs into AirSQL's existing deterministic route order (`DEFAULT_ROUTE_ORDER` in `src/airsql/planner/policies.py`):

1. `TransferRouteKind.SAME_ENGINE_SQL`
2. `TransferRouteKind.FEDERATED_QUERY`
3. `TransferRouteKind.DIRECT_ARROW_STREAM`
4. `TransferRouteKind.STAGED_OBJECT_STORAGE`
5. `TransferRouteKind.BOUNDED_LOCAL_FALLBACK`

`airsql.planner.routing` defines `DEFAULT_BOUNDED_LOCAL_MAX_ROWS = 10_000_000`, while `BoundedLocalPolicy` defaults to `enabled=False`, `max_rows=None`, `max_bytes=None`, and `require_known_estimate=False`. `MovementMode` controls physical movement (`DENY`, `FEDERATED_ONLY`, `ALLOW`).

| Condition | Planner decision | Code / error class |
| --- | --- | --- |
| Same connection / engine or approved federation / streaming / staging route is eligible | **Keep Remote** (preferred earlier in `DEFAULT_ROUTE_ORDER`) | — |
| `MovementMode.DENY` (or `FEDERATED_ONLY` for physical movement) | **Keep Remote / Reject local movement** | `RejectionCode.MOVEMENT_DENIED` |
| `dry_run=True` with `allow_movement_on_dry_run=False` | **Reject** | `RejectionCode.DRY_RUN_MOVEMENT_FORBIDDEN` |
| `BoundedLocalPolicy.enabled=False` | **Hard Reject** | `RejectionCode.LOCAL_EXECUTION_DISABLED` |
| Missing bounds (`max_rows=None` and `max_bytes=None`) or unknown estimate when `require_known_estimate=True` | **Hard Reject** | `RejectionCode.LOCAL_EXECUTION_UNBOUNDED` |
| Estimated rows or bytes exceed `BoundedLocalPolicy.max_rows` / `BoundedLocalPolicy.max_bytes` | **Hard Reject** (current `airsql.planner`) | `RejectionCode.LOCAL_EXECUTION_LIMIT_EXCEEDED` |
| Unsupported target write mode for the route | **Hard Reject** | `RejectionCode.UNSUPPORTED_WRITE_MODE` |
| Read-only destination | **Hard Reject** | `RejectionCode.READ_ONLY_TARGET` |
| Engine memory limit + `+160–270 MiB` OS headroom exceeded | **Hard Reject** (runtime/integration guard to implement in `#64`/`#49`; not current `airsql.planner`) | Planned runtime guard (separate from `LOCAL_EXECUTION_LIMIT_EXCEEDED`) |
| Unapproved local path, glob, null byte, or remote URI scheme passed to local engine | **Hard Reject** (runtime/integration guard to implement in `#64`/`#49`; not current `airsql.planner`) | `PermissionError` (AirSQL guard) / DuckDB `PermissionException` |
| Required optional extra (`airsql[duckdb]` or `airsql[datafusion]`) not installed | **Hard Reject** | `RejectionCode.PROVIDER_UNAVAILABLE` (current `airsql.planner` when provider unavailable) / `MissingExtraError` (planned runtime import in `#64`/`#49`) |
| Configured spill directory missing or unwritable / spill cap exceeded at runtime | **Hard Reject** (runtime/integration guard to implement in `#64`/`#49`; not current `airsql.planner`) | Fail-fast before execution / `OutOfMemoryException` (DuckDB) or `SpillCapExceeded` (DataFusion external monitor) |
| All checks pass: `enabled=True`, bounded estimate within `BoundedLocalPolicy` limits, plus `#64`/`#49` runtime guards (OS headroom, approved paths, extra installed, spill guard active) | **Allow Bounded Local** (`#64` on `airsql[duckdb]`, `#49` file check on `airsql[datafusion]`) | `ExecutionPolicyError` is not raised |

## Limitations & Follow-Ups

- **Single host & architecture.** Measurements come from one `Linux 7.0.0-1017-oracle` (`aarch64`, 2 CPUs, `11924.4 MiB` RAM) host. Relative latency and `VmHWM` headroom should be spot-checked on `x86_64` Airflow workers if tight container limits are used.
- **Parquet-only synthetic dataset.** No live Trino, GCS, or S3 network latency or object-store throughput was benchmarked.
- **No native spill cap in DataFusion Python `56.0.0`.** `airsql[datafusion]` requires a parent-process polling monitor until upstream exposes a native disk-spill cap setter in Python bindings.
- **`parquet_scan` tie-breaker fix.** During Stage 2 benchmarking, `parquet_scan` was tightened to `ORDER BY order_id ASC, customer_id ASC, created_at_utc ASC, amount ASC NULLS LAST LIMIT 500` to make cross-engine row ordering deterministic before recording `latest.json`.
- **Raw DQ scalars not embedded in `latest.json`.** `latest.json` records schema/value parity metadata; raw `dq_checks` return scalars are verified live against `DatasetManifest.expected_dq` in `tests/test_engine_benchmark.py`.
- **Next issues:** implement `airsql[duckdb]` behind lazy imports in `#64` and `airsql[datafusion]` (with `validate_approved_path`, `SQLOptions`, and external spill monitor) in `#49`.
- **Related pages:** [Compatibility Matrix](../compatibility.md), [Getting Started](../getting-started.md), [Data Quality Checks (`@sql.check`)](../usage/query/check.md), and [Planner API Reference](../reference/planner.md).
