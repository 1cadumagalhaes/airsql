---
icon: lucide/shield-check
description: "Release qualification report for AirSQL 1.0.0rc1 (#74) covering commit 1edd245 regressions, data integrity, crash recovery, PostgreSQL 16 benchmarks, v1.0.0 release gates, and unverified live-cloud combinations."
---

# Release Qualification Architecture Report (`1.0.0rc1` / `#74`)

This report documents the empirical release qualification baseline for AirSQL **`1.0.0rc1`** (GitHub issue **`#74`**), covering the four production regressions fixed in commit `1edd245` (`0.19.1`), offline and real PostgreSQL 16 data-integrity and crash-recovery verification, the isolated subprocess performance benchmark, the blocking gate policy for tagging `v1.0.0` stable, and the live-cloud combinations that remain unverified without cloud credentials.

All benchmark numbers in this document come verbatim from `benchmarks/results/release_qualification.json` (`22,974` bytes, SHA-256 `9bf15d02772990fe0845a8c6918325753b4933c132eb5f3497c897d65ec3e14c`).

## Scope & Commit `1edd245` (`0.19.1`) Regression Baseline

Commit `1edd245` restored `0.18.x` production semantics that regressed during the `0.19.0` rewrite. Every one of those four fixes is covered by dedicated offline contract tests in `tests/test_release_qualification.py` and real PostgreSQL 16 integration tests in `tests/integration/test_release_qualification_postgres.py`.

| # | Production regression fixed in `1edd245` | Root cause & implemented fix | Qualifying tests |
| --- | --- | --- | --- |
| 1 | **Named-column append preserving `BIGSERIAL` and column defaults** (`src/airsql/backends/postgres.py`) | Positional `INSERT INTO t SELECT * FROM (...)` failed when queries emitted fewer or reordered columns against targets with `BIGSERIAL` / default columns. `PostgresBackend` now probes incoming columns, emits explicit named-column `INSERT INTO ... (<matched>) SELECT <matched> FROM (...) AS _src`, raises `ValueError` when zero columns match, and preserves target sequences and defaults. | `TestNamedColumnsAndDefaults.test_fewer_reordered_columns_bigserial_defaults_and_zero_match` (`tests/integration/test_release_qualification_postgres.py`); `TestReleaseQualificationNamedColumns.test_postgres_append_emits_named_columns_omitting_serial_and_defaults`, `test_postgres_append_zero_matching_columns_raises_without_insert`, `test_bigquery_named_column_append_replace_and_merge_contracts` (`tests/test_release_qualification.py`) |
| 2 | **`PG_TO_BQ_TYPE_MAP` mapping `int8` / `bigint` to `INTEGER`** (`src/airsql/transfers/_common.py`) | Mapping `int8`/`bigint` to `BIGINT` caused BigQuery schema API rejections (`Invalid value for type: BIGINT`). Both now map to `INTEGER` across standard and normalized modes, and every entry in `PG_TO_BQ_TYPE_MAP` is guarded against valid BigQuery schema types. | `TestPostgresToBigQueryTypeMapping.test_all_pg_types_map_to_valid_bq_schema_types` (`tests/integration/test_release_qualification_postgres.py`); `TestReleaseQualificationSchemaMapping.test_every_pg_to_bq_entry_is_valid_and_never_bigint`, `test_1edd245_regressions_and_type_variants` (`tests/test_release_qualification.py`) |
| 3 | **`PG_TO_BQ_TYPE_MAP` mapping `timestamp` to `TIMESTAMP` consistently** (`src/airsql/transfers/_common.py`) | Mapping `timestamp` to `DATETIME` diverged from `0.18.1` and `_NORM_PG_TO_BQ`, breaking loads into existing `TIMESTAMP` tables. `timestamp` now maps consistently to `TIMESTAMP`, while `schema_overrides={'<col>': 'DATETIME'}` provides an explicit escape hatch for legacy `DATETIME` tables. | `TestPostgresToBigQueryTypeMapping.test_all_pg_types_map_to_valid_bq_schema_types` (`tests/integration/test_release_qualification_postgres.py`); `TestReleaseQualificationSchemaMapping.test_1edd245_regressions_and_type_variants`, `TestReleaseQualificationUnicodeAndTimestamps.test_postgres_to_bigquery_serializes_unicode_and_timestamp_schema` (`tests/test_release_qualification.py`) |
| 4 | **Direct `BlobWriter` streaming with zero local temp files & post-close `blob.reload()`** (`src/airsql/transfers/_pg_copy.py`) | Requesting a cleanup receipt previously disabled direct `BlobWriter` streaming, forcing `PostgresToGCSOperator` to spool exports onto local ephemeral pod disk. Direct `BlobWriter` streaming is restored (`use_temp_file=False`), and the object's generation is captured via one post-close `blob.reload()` into cleanup receipts for generation-matched cleanup (`if_generation_match`). | `TestStreamingExportNoTempFiles.test_unsharded_streams_without_temp_files_and_reloads_generation`, `test_sharded_csv_no_temp_files_unicode_and_multiline` (`tests/integration/test_release_qualification_postgres.py`); `TestReleaseQualificationStreamingAndCleanup.test_open_gcs_uses_blob_writer_zero_temp_files_and_generation_cleanup`, `test_postgres_to_gcs_operator_streaming_end_to_end_zero_temp_files` (`tests/test_release_qualification.py`) |

## Data Integrity, Streaming & Recovery Qualification Matrix

Release qualification spans three distinct test suites:

- **Offline contract suite (`25 passed`):** `uv run pytest tests/test_release_qualification.py -m "not integration" -v`
- **Live PostgreSQL 16 integration suite (`15 passed`):** `unset DOCKER_DEFAULT_PLATFORM && uv run pytest tests/integration/test_release_qualification_postgres.py -m integration -v`
- **Live-cloud GCP suite (`2 skipped` with `UNVERIFIED_LIVE_CLOUD` when live GCP credentials/resources are absent):** `uv run pytest tests/integration/test_release_qualification_bq_gcs.py -m integration -v`

| Qualification dimension | Offline contract (`tests/test_release_qualification.py`, `25 passed`) | Real PostgreSQL 16 (`tests/integration/test_release_qualification_postgres.py`, `15 passed`) | Live-gated GCP (`tests/integration/test_release_qualification_bq_gcs.py`, `2 skipped`) |
| --- | --- | --- | --- |
| **Named columns + `BIGSERIAL` / defaults** | `TestReleaseQualificationNamedColumns` (3 tests): PG named `INSERT` omitting `id`/`created_at`, zero-match `ValueError`, BQ `WRITE_APPEND`/`WRITE_TRUNCATE`/`MERGE` | `TestNamedColumnsAndDefaults` (1 test): fewer & reordered columns via `PostgresBackend`, `SQLAppendOperator`, `@sql.append`, plus zero-match rejection | — |
| **Type mapping (29 PG16 columns & full `PG_TO_BQ_TYPE_MAP`)** | `TestReleaseQualificationSchemaMapping` (2 tests): exhaustive `PG_TO_BQ_TYPE_MAP` check (`INTEGER`, never `BIGINT`), `normalize_types`, `json_mode`, `schema_overrides` | `TestPostgresToBigQueryTypeMapping` (1 test): live PG16 inspection of 29 column types (`int2`–`int8`, `numeric`, `timestamp`/`timestamptz`, `json`/`jsonb`, `bytea`, `uuid`, `inet`/`cidr`/`macaddr`, arrays) | `test_live_bigquery_schema_unicode_empty_merge_staging_and_recovery` (gated) |
| **Multibyte Unicode** | `TestReleaseQualificationUnicodeAndTimestamps` (4 tests): UTF-8 accents (`São Paulo — café ☕`, `Ñoño naïve résumé`), CJK + emoji (`東京🚀データ`), ZWJ (`👩‍👩‍👧‍👦🎉`), quotes/newlines, `'NULL'` literal across CSV/JSONL/records | `TestUnicodeAndTimestamps.test_unicode_roundtrip_sql_and_gcs_csv_jsonl`: PG16 round-trips via `SQLAppendOperator`, `SQLMergeOperator`, and streaming CSV/JSONL | `test_live_gcs_direct_blobwriter_streaming_generation_and_cleanup`, `test_live_bigquery_schema_unicode_empty_merge_staging_and_recovery` (gated) |
| **Timestamps & precision** | `TestReleaseQualificationUnicodeAndTimestamps`: UTC `.123456`, `-03:00` `.000001`, naive `.123456`, leap day `2024-02-29T23:59:59.123456+00:00`, Unix epoch `1970-01-01T00:00:00+00:00` | `TestUnicodeAndTimestamps.test_timestamp_tz_microseconds_leap_day_and_epoch`: UTC, `-03:00`, `+05:30` `.654321`, naive `.123456`/`.000001`, `2024-02-29`, `1970-01-01` across SQL, CSV, JSONL | `test_live_bigquery_schema_unicode_empty_merge_staging_and_recovery` (gated) |
| **Empty loads & fail-closed replace** | `TestReleaseQualificationEmptyLoads` (6 tests): `create_if_empty=True\|False` (PG→BQ), `allow_empty_snapshot=False\|True` (BQ→PG `reader_safe`), 0-row CSV/JSONL PG→GCS | `TestEmptyLoadsAndMerge.test_empty_loads_across_sql_modes_and_gcs`: `Append`, `Merge`, `Replace(reader_safe=True, allow_empty_snapshot=False)` failing closed vs `allow_empty_snapshot=True`, 0-row CSV/JSONL | `test_live_bigquery_schema_unicode_empty_merge_staging_and_recovery` (gated) |
| **Merge / Upsert & idempotency** | `TestReleaseQualificationMergeAndUpsert` (2 tests): composite-key BQ `MERGE` with `update_where`/`pre_truncate`, `WRITE_APPEND`, BQ→PG `ON CONFLICT (...) DO UPDATE` | `TestEmptyLoadsAndMerge.test_merge_single_composite_subset_and_gcs_upsert_idempotency`: single & composite keys, `update_columns` subset, idempotent SQL & GCS CSV re-execution | `test_live_bigquery_schema_unicode_empty_merge_staging_and_recovery` (gated) |
| **Staging validation, promotion & rollback** | `TestReleaseQualificationStagedReplace` (3 tests): pre-publish check pass + promote + drop candidate, `StagedCheckFailedError` rollback, `StaleApprovalError` rejection | `TestStagingValidationPromotionRollback` (2 tests): real PG16 `in_place` promotion preserving table OID, dependent `VIEW` OID, FK constraint, and `GRANT`s; `StagedCheckFailedError` and `StagedCheckTimeoutError` rollback with `0` leftover staging tables | `test_live_bigquery_schema_unicode_empty_merge_staging_and_recovery` (gated) |
| **Direct zero-temp-file streaming** | `TestReleaseQualificationStreamingAndCleanup` (2 tests): `BlobWriter` (`if_generation_match=0`), `NamedTemporaryFile` & `mkstemp` forbidden, post-close `blob.reload()`, generation-matched cleanup skipping `None`/mismatches | `TestStreamingExportNoTempFiles` (2 tests): unsharded CSV/JSONL and sharded CSV (`shard_size_mb=0.00003`) against PG16 with `NamedTemporaryFile`/`mkstemp` blocked and post-close `blob.reload()` generation verified | `test_live_gcs_direct_blobwriter_streaming_generation_and_cleanup` (gated) |
| **Worker termination & retry idempotency** | `TestReleaseQualificationRecoveryAndIdempotency` (3 tests): `TaskStateCheckpointStore` + `reconcile_external_job` crash recovery, `RecoveryPlanMismatchError`, composite PG→BQ retry preserving foreign GCS objects, `on_kill()` cancellation | `TestWorkerTerminationAndRetryIdempotency` (4 tests): real `SIGTERM` subprocess against PG16 + `on_kill()` cleanup + durable retry idempotency, `KeyboardInterrupt` & mid-publish `RuntimeError` rollback/retry, BQ→PG cleanup failure & PG→BQ `KeyboardInterrupt` preserving foreign GCS objects | `test_live_bigquery_schema_unicode_empty_merge_staging_and_recovery` (gated deterministic job ID reconciliation) |

## Performance Qualification Benchmark (Exact Verbatim Output)

Every `(path, repeat)` executes inside a fresh isolated Python subprocess against a live `postgres:16-alpine` container so Linux `VmHWM` and `ru_maxrss` peak memory metrics reflect true per-run process footprints without cross-run memory accumulation.

### Reproduction & Artifact Provenance

```bash
unset DOCKER_DEFAULT_PLATFORM && uv run python benchmarks/release_qualification_benchmark.py
```

- **Artifact path:** `benchmarks/results/release_qualification.json`
- **File size:** `22,974` bytes
- **SHA-256:** `9bf15d02772990fe0845a8c6918325753b4933c132eb5f3497c897d65ec3e14c`

### Recorded Environment & Dataset Manifest

| Field | Recorded value |
| --- | --- |
| Benchmark ID | `airsql_release_qualification_74` |
| Timestamp (UTC) | `2026-12-21T07:53:42.883412+00:00` |
| Environment mode | `live_postgres_16_docker` |
| Docker image | `postgres:16-alpine` |
| PostgreSQL server version | `PostgreSQL 16.16 on aarch64-unknown-linux-musl, compiled by gcc (Alpine 15.2.0) 15.2.0, 64-bit` |
| OS / Kernel / Arch | `Linux` / `7.0.0-1017-oracle` / `aarch64` |
| Host CPUs / RAM | `2` CPUs, `11924.4` MiB |
| Python | `3.12.16` |
| CLI parameters | `orders_rows=50000`, `customers_rows=5000`, `campaigns_rows=50`, `repeats=3`, `output_json="benchmarks/results/release_qualification.json"` |
| Join input rows | `55,050` (`crm.customers`: `5,000`; `orders.orders`: `50,000`; `mart.campaigns`: `50`) |
| Relation sizes (`pg_relation_size` / `pg_total_relation_size`) | `crm.customers`: `1,114,112` / `1,277,952` B; `orders.orders`: `9,756,672` / `10,928,128` B; `mart.campaigns`: `8,192` / `32,768` B (`total_source_relation_bytes`: `10,878,976` B; `total_source_total_relation_bytes`: `12,238,848` B) |
| Projected CSV payload bytes | `customers`: `178,117` B; `orders_paid`: `710,594` B; `campaigns`: `791` B; `total_remote`: `888,711` B; `total_all`: `889,502` B |

### Measured Results Across All 4 Execution Paths

All primary join paths (`native`, `staged`, `federated`) produced bit-identical query outputs (`3,500` rows, `result_checksum_sha256 = a758f68532e70edc7f91770f1efed168d0f07f10d9f0032451a98dd2c4e5ad86`, `parity_verified = true`, `leftover_staging_tables = 0`). The supplementary streaming copy path (`staged_gcs_stream_copy`) copied all `50,000` `orders.orders` rows via `PostgresToGCSOperator` → `GCSToPostgresOperator` with `temp_files_created = 0` and `leftover_staging_tables = 0`.

| Path (`path_label`) | Comparable group | Worker Slot Time (ms) `min / median / max` | Peak `VmHWM` (MiB) `median / max` | Peak `ru_maxrss` (MiB) `median / max` | Throughput `in / out` (rows/s, med) | Throughput `MiB/s` (med) & `throughput_basis` | Worker `bytes_moved` (`MiB`, `source`) | Engine `engine_bytes_moved` (`MiB`, `source`) | Parity & Cleanup |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| `native` (`same_engine_sql`) | `primary_cross_engine_join` | `799.988 / 804.599 / 813.105` | `198.3086 / 198.4102` | `198.0938 / 198.2344` | `68419.19 / 4349.99` | `12.89` (`engine_bytes_moved_mib / (worker_slot_ms / 1000); engine_bytes_moved = sum of pg_relation_size for source tables`) | `0` B (`0.0` MiB, `worker_moves_zero_rows`) | `10878976` B (`10.375` MiB, `sum_source_pg_relation_size_bytes`) | `3500` rows, `a758f68532e70edc7f91770f1efed168d0f07f10d9f0032451a98dd2c4e5ad86`, `leftover=0` |
| `staged` (`cross_engine_staged_move`) | `primary_cross_engine_join` | `1738.762 / 1754.729 / 1804.435` | `303.3125 / 303.4453` | `303.3125 / 303.4453` | `31372.37 / 1994.61` | `0.58` (`bytes_moved_mib / (worker_slot_ms / 1000); bytes_moved = staged extract UTF-8 CSV wire bytes moved via worker`) | `1063711` B (`1.0144` MiB, `extract_sql_copy_csv_utf8_bytes`) | `0` B (`0.0` MiB, `worker_moves_staged_sources`) | `3500` rows, `a758f68532e70edc7f91770f1efed168d0f07f10d9f0032451a98dd2c4e5ad86`, `leftover=0` |
| `federated` (`postgres_fdw_federated`) | `primary_cross_engine_join` | `939.725 / 958.078 / 964.48` | `197.4766 / 198.2852` | `197.1602 / 198.1211` | `57458.76 / 3653.15` | `0.88` (`engine_bytes_moved_mib / (worker_slot_ms / 1000); engine_bytes_moved = projected UTF-8 CSV wire bytes read via postgres_fdw`) | `0` B (`0.0` MiB, `worker_moves_zero_rows`) | `888711` B (`0.8475` MiB, `postgres_fdw_projected_copy_csv_utf8_bytes`) | `3500` rows, `a758f68532e70edc7f91770f1efed168d0f07f10d9f0032451a98dd2c4e5ad86`, `leftover=0` |
| `staged_gcs_stream_copy` (`streaming_pg_to_gcs_to_pg_copy`) | `supplementary_streaming_copy` | `987.699 / 993.381 / 1077.521` | `243.75 / 244.3008` | `243.75 / 244.3008` | `50333.16 / 50333.16` | `8.41` (`bytes_moved_mib / (worker_slot_ms / 1000); bytes_moved = exact GCS stream CSV payload bytes`) | `8763656` B (`8.3577` MiB, `in_memory_gcs_stream_object_bytes`) | `0` B (`0.0` MiB, `supplementary_copy_transfer`) | `50000` rows, `9319c3a95cb7982619c8e9e8f116a7aa7e015ea8e6740596acb4b423a2fbddca`, `leftover=0`, `temp_files_created=0` |

> **Scope note on `federated`:** The `federated` path measures local PostgreSQL 16 loopback `postgres_fdw` (`federation_scope = "postgres_16_loopback_postgres_fdw"`). It validates AirSQL's federated planner routing, pushdown wiring, and zero-row worker footprint locally, and **does not** substitute for live GCP BigQuery `EXTERNAL_QUERY` or managed AlloyDB `bigquery_fdw` execution.

### Verbatim Aggregated JSON Summary

The JSON block below reproduces the metadata, dataset summary, and per-path aggregates directly from `benchmarks/results/release_qualification.json` with zero altered digits (per-repeat `samples` arrays omitted here for readability; see the source JSON artifact for all 12 sample records):

```json
{
  "benchmark": "airsql_release_qualification_74",
  "timestamp_utc": "2026-12-21T07:53:42.883412+00:00",
  "environment_mode": "live_postgres_16_docker",
  "docker_image": "postgres:16-alpine",
  "postgres_server_version": "PostgreSQL 16.16 on aarch64-unknown-linux-musl, compiled by gcc (Alpine 15.2.0) 15.2.0, 64-bit",
  "host": {
    "os": "Linux",
    "kernel": "7.0.0-1017-oracle",
    "machine": "aarch64",
    "cpu_count": 2,
    "total_ram_mib": 11924.4,
    "python_version": "3.12.16"
  },
  "cli_params": {
    "orders_rows": 50000,
    "customers_rows": 5000,
    "campaigns_rows": 50,
    "repeats": 3,
    "output_json": "benchmarks/results/release_qualification.json"
  },
  "dataset": {
    "customers_rows": 5000,
    "orders_rows": 50000,
    "campaigns_rows": 50,
    "join_input_rows": 55050,
    "tables": {
      "crm.customers": {
        "rows": 5000,
        "pg_relation_size_bytes": 1114112,
        "pg_total_relation_size_bytes": 1277952
      },
      "orders.orders": {
        "rows": 50000,
        "pg_relation_size_bytes": 9756672,
        "pg_total_relation_size_bytes": 10928128
      },
      "mart.campaigns": {
        "rows": 50,
        "pg_relation_size_bytes": 8192,
        "pg_total_relation_size_bytes": 32768
      }
    },
    "total_source_relation_bytes": 10878976,
    "total_source_total_relation_bytes": 12238848,
    "projected_payload_csv_bytes": {
      "customers": 178117,
      "orders_paid": 710594,
      "campaigns": 791,
      "total_remote": 888711,
      "total_all": 889502
    }
  },
  "parity_verified": true,
  "leftover_staging_tables": 0,
  "paths": {
    "native": {
      "path_label": "same_engine_sql",
      "comparable_group": "primary_cross_engine_join",
      "throughput_basis": "engine_bytes_moved_mib / (worker_slot_ms / 1000); engine_bytes_moved = sum of pg_relation_size for source tables",
      "repeats": 3,
      "worker_slot_ms": {
        "min": 799.988,
        "median": 804.599,
        "max": 813.105
      },
      "peak_rss_vm_hwm_mib": {
        "median": 198.3086,
        "max": 198.4102
      },
      "peak_rss_ru_maxrss_mib": {
        "median": 198.0938,
        "max": 198.2344
      },
      "rows_input": 55050,
      "rows_output": 3500,
      "throughput_input_rows_per_sec_median": 68419.19,
      "throughput_output_rows_per_sec_median": 4349.99,
      "bytes_moved": 0,
      "bytes_moved_mib": 0.0,
      "bytes_moved_source": "worker_moves_zero_rows",
      "engine_bytes_moved": 10878976,
      "engine_bytes_moved_mib": 10.375,
      "engine_bytes_moved_source": "sum_source_pg_relation_size_bytes",
      "throughput_mib_per_sec_median": 12.89,
      "result_row_count": 3500,
      "result_checksum_sha256": "a758f68532e70edc7f91770f1efed168d0f07f10d9f0032451a98dd2c4e5ad86",
      "leftover_staging_tables": 0
    },
    "staged": {
      "path_label": "cross_engine_staged_move",
      "comparable_group": "primary_cross_engine_join",
      "throughput_basis": "bytes_moved_mib / (worker_slot_ms / 1000); bytes_moved = staged extract UTF-8 CSV wire bytes moved via worker",
      "repeats": 3,
      "worker_slot_ms": {
        "min": 1738.762,
        "median": 1754.729,
        "max": 1804.435
      },
      "peak_rss_vm_hwm_mib": {
        "median": 303.3125,
        "max": 303.4453
      },
      "peak_rss_ru_maxrss_mib": {
        "median": 303.3125,
        "max": 303.4453
      },
      "rows_input": 55050,
      "rows_output": 3500,
      "throughput_input_rows_per_sec_median": 31372.37,
      "throughput_output_rows_per_sec_median": 1994.61,
      "bytes_moved": 1063711,
      "bytes_moved_mib": 1.0144,
      "bytes_moved_source": "extract_sql_copy_csv_utf8_bytes",
      "engine_bytes_moved": 0,
      "engine_bytes_moved_mib": 0.0,
      "engine_bytes_moved_source": "worker_moves_staged_sources",
      "throughput_mib_per_sec_median": 0.58,
      "result_row_count": 3500,
      "result_checksum_sha256": "a758f68532e70edc7f91770f1efed168d0f07f10d9f0032451a98dd2c4e5ad86",
      "leftover_staging_tables": 0
    },
    "federated": {
      "path_label": "postgres_fdw_federated",
      "comparable_group": "primary_cross_engine_join",
      "throughput_basis": "engine_bytes_moved_mib / (worker_slot_ms / 1000); engine_bytes_moved = projected UTF-8 CSV wire bytes read via postgres_fdw",
      "repeats": 3,
      "worker_slot_ms": {
        "min": 939.725,
        "median": 958.078,
        "max": 964.48
      },
      "peak_rss_vm_hwm_mib": {
        "median": 197.4766,
        "max": 198.2852
      },
      "peak_rss_ru_maxrss_mib": {
        "median": 197.1602,
        "max": 198.1211
      },
      "rows_input": 55050,
      "rows_output": 3500,
      "throughput_input_rows_per_sec_median": 57458.76,
      "throughput_output_rows_per_sec_median": 3653.15,
      "bytes_moved": 0,
      "bytes_moved_mib": 0.0,
      "bytes_moved_source": "worker_moves_zero_rows",
      "engine_bytes_moved": 888711,
      "engine_bytes_moved_mib": 0.8475,
      "engine_bytes_moved_source": "postgres_fdw_projected_copy_csv_utf8_bytes",
      "throughput_mib_per_sec_median": 0.88,
      "result_row_count": 3500,
      "result_checksum_sha256": "a758f68532e70edc7f91770f1efed168d0f07f10d9f0032451a98dd2c4e5ad86",
      "leftover_staging_tables": 0,
      "federation_scope": "postgres_16_loopback_postgres_fdw"
    },
    "staged_gcs_stream_copy": {
      "path_label": "streaming_pg_to_gcs_to_pg_copy",
      "comparable_group": "supplementary_streaming_copy",
      "throughput_basis": "bytes_moved_mib / (worker_slot_ms / 1000); bytes_moved = exact GCS stream CSV payload bytes",
      "repeats": 3,
      "worker_slot_ms": {
        "min": 987.699,
        "median": 993.381,
        "max": 1077.521
      },
      "peak_rss_vm_hwm_mib": {
        "median": 243.75,
        "max": 244.3008
      },
      "peak_rss_ru_maxrss_mib": {
        "median": 243.75,
        "max": 244.3008
      },
      "rows_input": 50000,
      "rows_output": 50000,
      "throughput_input_rows_per_sec_median": 50333.16,
      "throughput_output_rows_per_sec_median": 50333.16,
      "bytes_moved": 8763656,
      "bytes_moved_mib": 8.3577,
      "bytes_moved_source": "in_memory_gcs_stream_object_bytes",
      "engine_bytes_moved": 0,
      "engine_bytes_moved_mib": 0.0,
      "engine_bytes_moved_source": "supplementary_copy_transfer",
      "throughput_mib_per_sec_median": 8.41,
      "result_row_count": 50000,
      "result_checksum_sha256": "9319c3a95cb7982619c8e9e8f116a7aa7e015ea8e6740596acb4b423a2fbddca",
      "leftover_staging_tables": 0
    }
  },
  "unverified_live_cloud_combinations": [
    "BigQuery",
    "GCS",
    "BigQuery EXTERNAL_QUERY",
    "AlloyDB FDW",
    "BigQuery External/BigLake tables",
    "BigQuery Storage Read API",
    "Trino"
  ]
}
```

## Release Blocking Policy for `v1.0.0` Stable

Tagging **`v1.0.0`** stable is blocked if any of the following seven checks fails or lacks its required pre-GA sign-off:

| # | Gate | Exact command / verification rule | Failure blocks `v1.0.0`? |
| --- | --- | --- | --- |
| 1 | **Static lint, format & type safety** | `uv run ruff check . && uv run ruff format --check . && uv run ty check` | **Yes** (hard block) |
| 2 | **Offline unit & release qualification contract suite** | `uv run pytest -q -m "not integration"` (must pass all tests including all `25` tests in `tests/test_release_qualification.py`) | **Yes** (hard block) |
| 3 | **Real PostgreSQL 16 release qualification suite** | `unset DOCKER_DEFAULT_PLATFORM && uv run pytest tests/integration/test_release_qualification_postgres.py -m integration -v` (`15` tests including real `SIGTERM` subprocess + retry idempotency) | **Yes** (hard block) |
| 4 | **Compatibility matrix gate** | `uv run python scripts/check_compatibility.py --profile default` locally and the full CI profile matrix in `.github/workflows/compatibility.yml` (`minimum`, `current`, `core`, `postgres`, `bigquery`, `dataframe`, `openlineage`, `analysis`, `trino`, `duckdb`, `datafusion`, `polars`, `default`) | **Yes** (hard block; see [Compatibility Matrix](../compatibility.md)) |
| 5 | **Documentation build** | `uv run zensical build --clean` exits `0` with zero broken relative links | **Yes** (hard block) |
| 6 | **Performance qualification benchmark** | `unset DOCKER_DEFAULT_PLATFORM && uv run python benchmarks/release_qualification_benchmark.py` with `parity_verified == true`, `leftover_staging_tables == 0`, `bytes_moved == 0` on `native` and `federated`, and `temp_files_created == 0` on `staged_gcs_stream_copy` | **Yes** (hard block) |
| 7 | **Live-cloud pre-GA sign-off gate** | `1.0.0rc1` qualifies **offline contracts + live PostgreSQL 16** only. Before tagging `v1.0.0` stable, execute `tests/integration/test_release_qualification_bq_gcs.py` against real GCP credentials/resources (`BigQuery` + `GCS`), or record an explicit release-manager waiver in the release checklist for any waived live-cloud target | **Yes** (hard block unless an explicit release-manager waiver is documented) |

## Skipped & Unverified Live-Cloud Combinations

Live-cloud success is never fabricated. When live cloud credentials or managed cluster endpoints are unavailable, `tests/integration/test_release_qualification_bq_gcs.py` skips cleanly with `UNVERIFIED_LIVE_CLOUD`. The seven entries below mirror `UNVERIFIED_LIVE_CLOUD_COMBINATIONS` verbatim:

| Combination | Status | Required environment variables / skip reason | Local / offline coverage executed | Command to run live verification |
| --- | --- | --- | --- | --- |
| `BigQuery` | `SKIPPED / UNVERIFIED_LIVE_CLOUD` | `GOOGLE_APPLICATION_CREDENTIALS` (or `AIRSQL_QUAL_LIVE_GCP=1`), `AIRSQL_QUAL_GCP_PROJECT` (or `GOOGLE_CLOUD_PROJECT`), `AIRSQL_QUAL_BQ_DATASET` | `tests/test_release_qualification.py`, `tests/test_backends.py`, `tests/test_bigquery_deferrable.py`, `tests/test_staged_validation.py` | `AIRSQL_QUAL_LIVE_GCP=1 AIRSQL_QUAL_GCP_PROJECT=<project> AIRSQL_QUAL_BQ_DATASET=<dataset> AIRSQL_QUAL_GCS_BUCKET=<bucket> uv run pytest tests/integration/test_release_qualification_bq_gcs.py -m integration -v` |
| `GCS` | `SKIPPED / UNVERIFIED_LIVE_CLOUD` | `GOOGLE_APPLICATION_CREDENTIALS` (or `AIRSQL_QUAL_LIVE_GCP=1`), `AIRSQL_QUAL_GCP_PROJECT` (or `GOOGLE_CLOUD_PROJECT`), `AIRSQL_QUAL_GCS_BUCKET` | `tests/test_release_qualification.py`, `tests/test_postgres_gcs.py`, `tests/integration/test_postgres_export.py`, `tests/integration/test_gcs_postgres_import.py` | `AIRSQL_QUAL_LIVE_GCP=1 AIRSQL_QUAL_GCP_PROJECT=<project> AIRSQL_QUAL_BQ_DATASET=<dataset> AIRSQL_QUAL_GCS_BUCKET=<bucket> uv run pytest tests/integration/test_release_qualification_bq_gcs.py -m integration -v -k test_live_gcs_direct_blobwriter` |
| `BigQuery EXTERNAL_QUERY` | `SKIPPED / UNVERIFIED_LIVE_CLOUD` | `GOOGLE_APPLICATION_CREDENTIALS` (or `AIRSQL_QUAL_LIVE_GCP=1`), `AIRSQL_QUAL_GCP_PROJECT` (or `GOOGLE_CLOUD_PROJECT`), `AIRSQL_QUAL_BQ_DATASET`, `AIRSQL_QUAL_BQ_CONNECTION_ID` | `tests/test_bigquery_federation.py`, `tests/test_dialect_pushdown.py` | Configure `AIRSQL_QUAL_BQ_CONNECTION_ID` alongside live GCP vars and run live federation qualification against an active BigQuery Cloud SQL/Postgres connection |
| `AlloyDB FDW` | `SKIPPED / UNVERIFIED_LIVE_CLOUD` | `AIRSQL_QUAL_ALLOYDB_DSN`, `GOOGLE_APPLICATION_CREDENTIALS` (or `AIRSQL_QUAL_LIVE_GCP=1`) | `tests/test_alloydb_fdw.py` (plus local loopback `postgres_fdw` benchmark in `benchmarks/release_qualification_benchmark.py`) | Set `AIRSQL_QUAL_ALLOYDB_DSN` and live GCP credentials and run `tests/test_alloydb_fdw.py` / AlloyDB FDW validation against a provisioned AlloyDB instance |
| `BigQuery External/BigLake tables` | `SKIPPED / UNVERIFIED_LIVE_CLOUD` | `GOOGLE_APPLICATION_CREDENTIALS` (or `AIRSQL_QUAL_LIVE_GCP=1`), `AIRSQL_QUAL_GCP_PROJECT` (or `GOOGLE_CLOUD_PROJECT`), `AIRSQL_QUAL_BQ_DATASET`, `AIRSQL_QUAL_GCS_BUCKET` | `tests/test_bigquery_external_tables.py` | Provide live GCP BigLake/External table credentials and validate against `AIRSQL_QUAL_BQ_DATASET` + `AIRSQL_QUAL_GCS_BUCKET` |
| `BigQuery Storage Read API` | `SKIPPED / UNVERIFIED_LIVE_CLOUD` | `GOOGLE_APPLICATION_CREDENTIALS` (or `AIRSQL_QUAL_LIVE_GCP=1`), `AIRSQL_QUAL_GCP_PROJECT` (or `GOOGLE_CLOUD_PROJECT`), `AIRSQL_QUAL_BQ_DATASET` | `tests/test_arrow_streaming.py` | Provide live GCP credentials with BigQuery Read API enabled and run Arrow streaming verification against `AIRSQL_QUAL_BQ_DATASET` |
| `Trino` | `SKIPPED / UNVERIFIED_LIVE_CLOUD` | `AIRSQL_QUAL_TRINO_HOST` | `tests/test_trino_backend.py`, `tests/test_trino_federation.py` | Set `AIRSQL_QUAL_TRINO_HOST` against a live Trino coordinator and execute Trino backend & federation integration checks |

## Related Documentation

- [Compatibility Matrix](../compatibility.md)
- [Local Execution Engines: DuckDB vs DataFusion](local-engines.md)
- [HITL Approvals](hitl-approvals.md)
