# AirSQL Local Engine Benchmarks (Issue #87)

Reproducible comparison harness for **DuckDB** vs **DataFusion** local analytical execution without adding either engine to `pyproject.toml` or `uv.lock`.

## Quick Start

Always run with ephemeral `--no-project --with ...` installs:

```bash
# Smoke run (small scale, 1 repeat, no footprint venvs)
uv run --no-project --with duckdb --with datafusion --with pyarrow \
  python benchmarks/local_engines_benchmark.py \
  --scales small --repeats 1 --spill-caps-mb 64 --skip-footprint \
  --output-json benchmarks/results/smoke.json

# Full run (all scales, 3 repeats, dependency footprint, spill matrix, security & cleanup probes)
uv run --no-project --with duckdb --with datafusion --with pyarrow \
  python benchmarks/local_engines_benchmark.py \
  --scales small,medium,large --repeats 3 --spill-caps-mb 64,128,256 \
  --output-json benchmarks/results/latest.json
```

CLI flags:

- `--scales`: comma-separated subset of `small`, `medium`, `large` (default: `small,medium,large`)
- `--repeats`: fresh subprocess runs per `(scale, workload, engine)` (default: `3`)
- `--memory-limit-mb`: baseline engine memory cap for main workloads (default: `1024`)
- `--spill-caps-mb`: comma-separated tight memory caps for `spill_stress` (default: `64,128,256`)
- `--threads`: DuckDB `threads` / DataFusion `target_partitions` (default: `4`)
- `--output-json`: path for the full structured JSON report (default: `benchmarks/results/latest.json`)
- `--skip-footprint`, `--skip-spill`, `--skip-security`, `--skip-cleanup`: optional toggles

## Deterministic Multi-File Parquet Dataset

Generated with pure `pyarrow` + arithmetic (no `random`, no `numpy`) in chunked batches across:

- `orders/orders_part_00.parquet .. orders_part_03.parquet` (4 files, Zstd)
- `customers/customers_part_00.parquet .. customers_part_01.parquet` (2 files, Zstd)

| Scale | `orders` rows | `customers` rows |
| --- | ---: | ---: |
| `small` | 100,000 | 10,000 |
| `medium` | 500,000 | 50,000 |
| `large` | 2,000,000 | 200,000 |

### Schemas & DQ Violation Design (for #49)

`orders`:
- `order_id` (`int64`): unique except deterministic duplicate keys injected strictly at rows `> 150`
- `customer_id` (`int64`): ~0.5% orphan FKs (`>= customers_rows`) injected strictly at rows `> 150`
- `amount` (`decimal128(18, 2)`): ~5% `NULL`; ~0.1% negative values injected strictly at rows `> 150`
- `discount` (`decimal128(10, 2)`): ~25% `NULL`
- `region` (`utf8`), `status` (`utf8`)
- `created_at_utc` (`timestamp[us, tz=UTC]`), `created_at_naive` (`timestamp[us]`)
- `payload_note` (`utf8`): realistic multi-byte UTF-8 text (accents/punctuation/CJK), ~10% `NULL`

`customers`:
- `customer_id` (`int64`), `segment` (`utf8`), `country` (`utf8`), `signup_ts_utc` (`timestamp[us, tz=UTC]`), `credit_limit` (`decimal128(18, 2)`)

Exact ground-truth counts (`total_rows`, `null_amount_rows`, `negative_amount_rows`, `orphan_fk_rows`, `duplicate_key_groups`) are returned in `DatasetManifest.expected_dq` and recorded in the JSON report.

## Metrics

- **Timing (`init_ms`, `exec_ms`, `wall_ms`)**: measured inside a fresh subprocess per run.
- **`vm_hwm_mib`**: Linux `/proc/self/status` `VmHWM` peak resident memory (falls back to `ru_maxrss_mib`).
- **`peak_spill_bytes`**: polled every 25 ms inside both the worker daemon thread and the parent process so crashes/`SIGKILL` still record peak disk spill.
- **`post_close_spill_bytes` / `residual_bytes`**: measures engine self-cleanup vs `SpillDirectoryGuard` cleanup after normal exit, `SIGTERM`, and `SIGKILL`.
- **Parity (`compare_engine_results`)**: side-by-side Arrow schema type diffs (e.g., `decimal128(38, 2)` vs `decimal128(18, 2)`, timezone presence, `string` vs `string_view`) plus normalized row value comparisons.
- **Footprint (`measure_dependency_footprint`)**: disposable `uv venv` per engine measuring disk size, transitive package count/breakdown, cold import latency (median of 3), and baseline `VmHWM`.

## Security & No-Implicit-Download Guards

Both engines operate strictly offline on explicitly approved local paths:

- `validate_approved_path` rejects URI schemes (`http://`, `https://`, `s3://`, `gs://`, `gcs://`, `az://`, `abfs://`, `abfss://`, `hf://`, `ftp://`, `file://`, etc.), null bytes, glob metacharacters (`*`, `?`, `[`, `]`), and paths resolving outside `allowed_roots`.
- **DuckDB 2.0.1 ordering requirement**: passing `allowed_directories` together with `enable_external_access = false` inside `duckdb.connect(config=...)` raises `InvalidInputException`. The harness therefore applies hardening statements strictly in order after connect:
  1. `SET allowed_directories = ?` (including `allowed_roots` + `spill_dir`)
  2. `SET enable_external_access = false`
  3. `SET lock_configuration = true`
  Extension autoload/autoinstall and community extensions are disabled in `config=`.
- **DataFusion 56.0.0**: constructed via `RuntimeEnvBuilder().with_fair_spill_pool(...).with_temp_file_path(...)`, `SessionConfig().with_target_partitions(...).with_parquet_pruning(True)`, no `register_object_store(...)`, and `SQLOptions().with_allow_ddl(False).with_allow_dml(False).with_allow_statements(False)`.

## Spill Cap Enforcement (`spill_cap_enforcement`)

- **DuckDB (`engine_native`)**: enforces `max_spill_mb` inside the engine via `max_temp_directory_size`.
- **DataFusion (`external_monitor`)**: Python DataFusion 56.0.0 `RuntimeEnvBuilder` has no native `max_temp_directory_size` setter, so `DataFusionSecurityConfig.engine_enforces_spill_cap` is `False`. The parent subprocess monitor loop polls `spill_dir` every 25 ms and, if usage exceeds `max_spill_mb * 1024 * 1024` bytes, terminates the worker (`SIGTERM`, escalating to `SIGKILL` after a 2 s grace period), cleans up via `SpillDirectoryGuard`, and records `status = "spill_cap_exceeded"` with `error_type = "SpillCapExceeded"`. Because enforcement is poll-based, brief overshoot between polls is possible before termination.
- Every worker record, workload summary, and spill-matrix row includes `spill_cap_enforcement`.

## Zero Top-Level Engine Imports

`duckdb` and `datafusion` are loaded lazily via `importlib.import_module` inside `_load_duckdb()` and `_load_datafusion()` so `uv run ty check` and default CI (without either engine installed) succeed cleanly.
