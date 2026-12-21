---
icon: lucide/shield-check
description: "Relatório de qualificação de release para o AirSQL 1.0.0rc1 (#74) cobrindo regressões do commit 1edd245, integridade de dados, recuperação de falhas, benchmarks no PostgreSQL 16, gates de bloqueio da v1.0.0 e combinações live-cloud não verificadas."
---

# Relatório de Arquitetura de Qualificação de Release (`1.0.0rc1` / `#74`)

Este relatório documenta a linha de base empírica de qualificação de release do AirSQL **`1.0.0rc1`** (issue **`#74`** do GitHub), cobrindo as quatro regressões de produção corrigidas no commit `1edd245` (`0.19.1`), a verificação offline e em PostgreSQL 16 real de integridade de dados e recuperação de falhas, o benchmark de desempenho em subprocessos isolados, a política de gates bloqueantes para a tag estável `v1.0.0` e as combinações de nuvem ao vivo (*live-cloud*) que permanecem não verificadas sem credenciais de nuvem.

Todos os números de benchmark nesta página vêm literalmente de `benchmarks/results/release_qualification.json` (`22,974` bytes, SHA-256 `9bf15d02772990fe0845a8c6918325753b4933c132eb5f3497c897d65ec3e14c`).

## Escopo e Linha de Base de Regressões do Commit `1edd245` (`0.19.1`)

O commit `1edd245` restaurou semânticas de produção da série `0.18.x` que haviam regredido na reescrita `0.19.0`. Cada uma dessas quatro correções é coberta por testes de contrato offline dedicados em `tests/test_release_qualification.py` e por testes de integração em PostgreSQL 16 real em `tests/integration/test_release_qualification_postgres.py`.

| # | Regressão de produção corrigida em `1edd245` | Causa raiz e correção implementada | Testes qualificadores |
| --- | --- | --- | --- |
| 1 | **Append por nome de coluna preservando `BIGSERIAL` e defaults** (`src/airsql/backends/postgres.py`) | O `INSERT INTO t SELECT * FROM (...)` posicional falhava quando consultas emitiam menos colunas ou colunas em ordem diferente contra tabelas com `BIGSERIAL` e defaults. O `PostgresBackend` agora inspeciona as colunas recebidas, gera `INSERT INTO ... (<matched>) SELECT <matched> FROM (...) AS _src` explícito, levanta `ValueError` quando nenhuma coluna coincide e preserva sequências e defaults do destino. | `TestNamedColumnsAndDefaults.test_fewer_reordered_columns_bigserial_defaults_and_zero_match` (`tests/integration/test_release_qualification_postgres.py`); `TestReleaseQualificationNamedColumns.test_postgres_append_emits_named_columns_omitting_serial_and_defaults`, `test_postgres_append_zero_matching_columns_raises_without_insert`, `test_bigquery_named_column_append_replace_and_merge_contracts` (`tests/test_release_qualification.py`) |
| 2 | **`PG_TO_BQ_TYPE_MAP` mapeando `int8` / `bigint` para `INTEGER`** (`src/airsql/transfers/_common.py`) | Mapear `int8`/`bigint` para `BIGINT` causava rejeição na API de schema do BigQuery (`Invalid value for type: BIGINT`). Ambos agora mapeiam para `INTEGER` nos modos padrão e normalizado, e todas as entradas de `PG_TO_BQ_TYPE_MAP` são validadas contra os tipos aceitos pela API do BigQuery. | `TestPostgresToBigQueryTypeMapping.test_all_pg_types_map_to_valid_bq_schema_types` (`tests/integration/test_release_qualification_postgres.py`); `TestReleaseQualificationSchemaMapping.test_every_pg_to_bq_entry_is_valid_and_never_bigint`, `test_1edd245_regressions_and_type_variants` (`tests/test_release_qualification.py`) |
| 3 | **`PG_TO_BQ_TYPE_MAP` mapeando `timestamp` para `TIMESTAMP` de forma consistente** (`src/airsql/transfers/_common.py`) | Mapear `timestamp` para `DATETIME` divergia da `0.18.1` e de `_NORM_PG_TO_BQ`, quebrando cargas em tabelas `TIMESTAMP` existentes. `timestamp` agora mapeia consistentemente para `TIMESTAMP`, mantendo `schema_overrides={'<col>': 'DATETIME'}` como válvula de escape explícita para tabelas legadas `DATETIME`. | `TestPostgresToBigQueryTypeMapping.test_all_pg_types_map_to_valid_bq_schema_types` (`tests/integration/test_release_qualification_postgres.py`); `TestReleaseQualificationSchemaMapping.test_1edd245_regressions_and_type_variants`, `TestReleaseQualificationUnicodeAndTimestamps.test_postgres_to_bigquery_serializes_unicode_and_timestamp_schema` (`tests/test_release_qualification.py`) |
| 4 | **Streaming direto via `BlobWriter` com zero arquivos temporários locais e `blob.reload()` pós-fechamento** (`src/airsql/transfers/_pg_copy.py`) | Solicitar recibo de limpeza desativava o streaming direto com `BlobWriter`, fazendo o `PostgresToGCSOperator` gravar arquivos temporários no disco efêmero do pod. O streaming direto via `BlobWriter` foi restaurado (`use_temp_file=False`), e a geração do objeto é capturada via um `blob.reload()` após o fechamento do stream para limpeza segura com `if_generation_match`. | `TestStreamingExportNoTempFiles.test_unsharded_streams_without_temp_files_and_reloads_generation`, `test_sharded_csv_no_temp_files_unicode_and_multiline` (`tests/integration/test_release_qualification_postgres.py`); `TestReleaseQualificationStreamingAndCleanup.test_open_gcs_uses_blob_writer_zero_temp_files_and_generation_cleanup`, `test_postgres_to_gcs_operator_streaming_end_to_end_zero_temp_files` (`tests/test_release_qualification.py`) |

## Matriz de Qualificação de Integridade de Dados, Streaming e Recuperação

A qualificação de release cobre três suítes de teste distintas:

- **Suíte offline de contratos (`25 passed`):** `uv run pytest tests/test_release_qualification.py -m "not integration" -v`
- **Suíte de integração em PostgreSQL 16 real (`15 passed`):** `unset DOCKER_DEFAULT_PLATFORM && uv run pytest tests/integration/test_release_qualification_postgres.py -m integration -v`
- **Suíte live-cloud GCP (`2 skipped` com `UNVERIFIED_LIVE_CLOUD` quando credenciais/recursos reais do GCP estão ausentes):** `uv run pytest tests/integration/test_release_qualification_bq_gcs.py -m integration -v`

| Dimensão qualificada | Contrato offline (`tests/test_release_qualification.py`, `25 passed`) | PostgreSQL 16 real (`tests/integration/test_release_qualification_postgres.py`, `15 passed`) | GCP com gate ao vivo (`tests/integration/test_release_qualification_bq_gcs.py`, `2 skipped`) |
| --- | --- | --- | --- |
| **Colunas nomeadas + `BIGSERIAL` / defaults** | `TestReleaseQualificationNamedColumns` (3 testes): `INSERT` nomeado no PG omitindo `id`/`created_at`, `ValueError` em zero correspondências, contratos `WRITE_APPEND`/`WRITE_TRUNCATE`/`MERGE` no BQ | `TestNamedColumnsAndDefaults` (1 teste): menos colunas e ordem trocada via `PostgresBackend`, `SQLAppendOperator`, `@sql.append`, e rejeição sem correspondência | — |
| **Mapeamento de tipos (29 colunas PG16 e `PG_TO_BQ_TYPE_MAP` completo)** | `TestReleaseQualificationSchemaMapping` (2 testes): verificação exaustiva de `PG_TO_BQ_TYPE_MAP` (`INTEGER`, nunca `BIGINT`), `normalize_types`, `json_mode`, `schema_overrides` | `TestPostgresToBigQueryTypeMapping` (1 teste): inspeção no PG16 de 29 tipos de coluna (`int2`–`int8`, `numeric`, `timestamp`/`timestamptz`, `json`/`jsonb`, `bytea`, `uuid`, `inet`/`cidr`/`macaddr`, arrays) | `test_live_bigquery_schema_unicode_empty_merge_staging_and_recovery` (com gate) |
| **Unicode multibyte** | `TestReleaseQualificationUnicodeAndTimestamps` (4 testes): acentos UTF-8 (`São Paulo — café ☕`, `Ñoño naïve résumé`), CJK + emoji (`東京🚀データ`), ZWJ (`👩‍👩‍👧‍👦🎉`), aspas/quebras de linha, literal `'NULL'` em CSV/JSONL/records | `TestUnicodeAndTimestamps.test_unicode_roundtrip_sql_and_gcs_csv_jsonl`: round-trips no PG16 via `SQLAppendOperator`, `SQLMergeOperator` e streaming CSV/JSONL | `test_live_gcs_direct_blobwriter_streaming_generation_and_cleanup`, `test_live_bigquery_schema_unicode_empty_merge_staging_and_recovery` (com gate) |
| **Timestamps e precisão** | `TestReleaseQualificationUnicodeAndTimestamps`: UTC `.123456`, `-03:00` `.000001`, naive `.123456`, ano bissexto `2024-02-29T23:59:59.123456+00:00`, Unix epoch `1970-01-01T00:00:00+00:00` | `TestUnicodeAndTimestamps.test_timestamp_tz_microseconds_leap_day_and_epoch`: UTC, `-03:00`, `+05:30` `.654321`, naive `.123456`/`.000001`, `2024-02-29`, `1970-01-01` em SQL, CSV e JSONL | `test_live_bigquery_schema_unicode_empty_merge_staging_and_recovery` (com gate) |
| **Cargas vazias e replace fail-closed** | `TestReleaseQualificationEmptyLoads` (6 testes): `create_if_empty=True\|False` (PG→BQ), `allow_empty_snapshot=False\|True` (BQ→PG `reader_safe`), exportação CSV/JSONL com 0 linhas PG→GCS | `TestEmptyLoadsAndMerge.test_empty_loads_across_sql_modes_and_gcs`: `Append`, `Merge`, `Replace(reader_safe=True, allow_empty_snapshot=False)` falhando de modo fechado vs `allow_empty_snapshot=True`, CSV/JSONL com 0 linhas | `test_live_bigquery_schema_unicode_empty_merge_staging_and_recovery` (com gate) |
| **Merge / Upsert e idempotência** | `TestReleaseQualificationMergeAndUpsert` (2 testes): `MERGE` com chave composta, `update_where` e `pre_truncate` no BQ, `WRITE_APPEND`, `ON CONFLICT (...) DO UPDATE` no BQ→PG | `TestEmptyLoadsAndMerge.test_merge_single_composite_subset_and_gcs_upsert_idempotency`: chaves simples e compostas, subconjunto `update_columns`, reexecução idempotente em SQL e GCS CSV | `test_live_bigquery_schema_unicode_empty_merge_staging_and_recovery` (com gate) |
| **Validação em staging, promoção e rollback** | `TestReleaseQualificationStagedReplace` (3 testes): aprovação em pré-publicação + promoção + remoção de candidato, rollback por `StagedCheckFailedError`, rejeição por `StaleApprovalError` | `TestStagingValidationPromotionRollback` (2 testes): promoção `in_place` no PG16 preservando OID da tabela, OID da `VIEW` dependente, FK e `GRANT`s; rollback em `StagedCheckFailedError` e `StagedCheckTimeoutError` com `0` tabelas de staging residuais | `test_live_bigquery_schema_unicode_empty_merge_staging_and_recovery` (com gate) |
| **Streaming direto sem arquivos temporários** | `TestReleaseQualificationStreamingAndCleanup` (2 testes): `BlobWriter` (`if_generation_match=0`), `NamedTemporaryFile` e `mkstemp` bloqueados, `blob.reload()` pós-fechamento, limpeza por geração ignorando `None`/incompatibilidades | `TestStreamingExportNoTempFiles` (2 testes): CSV/JSONL sem sharding e CSV com sharding (`shard_size_mb=0.00003`) contra PG16 com `NamedTemporaryFile`/`mkstemp` bloqueados e geração via `blob.reload()` verificada | `test_live_gcs_direct_blobwriter_streaming_generation_and_cleanup` (com gate) |
| **Encerramento de worker e idempotência de retry** | `TestReleaseQualificationRecoveryAndIdempotency` (3 testes): recuperação de crash com `TaskStateCheckpointStore` + `reconcile_external_job`, `RecoveryPlanMismatchError`, retry de transferência composta PG→BQ preservando objetos GCS externos, cancelamento em `on_kill()` | `TestWorkerTerminationAndRetryIdempotency` (4 testes): subprocesso real com `SIGTERM` contra PG16 + limpeza em `on_kill()` + retry durável idempotente, rollback/retry em `KeyboardInterrupt` e `RuntimeError` durante publicação, falha de limpeza em BQ→PG e `KeyboardInterrupt` em PG→BQ preservando objetos GCS externos | `test_live_bigquery_schema_unicode_empty_merge_staging_and_recovery` (reconciliação determinística de job ID com gate) |

## Benchmark de Qualificação de Desempenho (Saída Literal)

Cada par `(path, repeat)` executa em um subprocesso Python novo e isolado contra um contêiner `postgres:16-alpine` ativo, garantindo que `VmHWM` e `ru_maxrss` do Linux reflitam o pico real de memória por execução, sem acúmulo entre repetições.

### Reprodução e Proveniência do Artefato

```bash
unset DOCKER_DEFAULT_PLATFORM && uv run python benchmarks/release_qualification_benchmark.py
```

- **Caminho do artefato:** `benchmarks/results/release_qualification.json`
- **Tamanho do arquivo:** `22,974` bytes
- **SHA-256:** `9bf15d02772990fe0845a8c6918325753b4933c132eb5f3497c897d65ec3e14c`

### Ambiente Registrado e Manifesto do Dataset

| Campo | Valor registrado |
| --- | --- |
| ID do benchmark | `airsql_release_qualification_74` |
| Timestamp (UTC) | `2026-12-21T07:53:42.883412+00:00` |
| Modo de ambiente | `live_postgres_16_docker` |
| Imagem Docker | `postgres:16-alpine` |
| Versão do servidor PostgreSQL | `PostgreSQL 16.16 on aarch64-unknown-linux-musl, compiled by gcc (Alpine 15.2.0) 15.2.0, 64-bit` |
| SO / Kernel / Arquitetura | `Linux` / `7.0.0-1017-oracle` / `aarch64` |
| CPUs / RAM do host | `2` CPUs, `11924.4` MiB |
| Python | `3.12.16` |
| Parâmetros da CLI | `orders_rows=50000`, `customers_rows=5000`, `campaigns_rows=50`, `repeats=3`, `output_json="benchmarks/results/release_qualification.json"` |
| Linhas de entrada do join | `55,050` (`crm.customers`: `5,000`; `orders.orders`: `50,000`; `mart.campaigns`: `50`) |
| Tamanhos das relações (`pg_relation_size` / `pg_total_relation_size`) | `crm.customers`: `1,114,112` / `1,277,952` B; `orders.orders`: `9,756,672` / `10,928,128` B; `mart.campaigns`: `8,192` / `32,768` B (`total_source_relation_bytes`: `10,878,976` B; `total_source_total_relation_bytes`: `12,238,848` B) |
| Bytes de payload CSV projetado | `customers`: `178,117` B; `orders_paid`: `710,594` B; `campaigns`: `791` B; `total_remote`: `888,711` B; `total_all`: `889,502` B |

### Resultados Medidos nos 4 Caminhos de Execução

Todos os caminhos primários de join (`native`, `staged`, `federated`) produziram saídas idênticas bit a bit (`3,500` linhas, `result_checksum_sha256 = a758f68532e70edc7f91770f1efed168d0f07f10d9f0032451a98dd2c4e5ad86`, `parity_verified = true`, `leftover_staging_tables = 0`). O caminho suplementar de cópia em streaming (`staged_gcs_stream_copy`) copiou todas as `50,000` linhas de `orders.orders` via `PostgresToGCSOperator` → `GCSToPostgresOperator` com `temp_files_created = 0` e `leftover_staging_tables = 0`.

| Caminho (`path_label`) | Grupo comparável | Worker Slot Time (ms) `min / median / max` | Pico `VmHWM` (MiB) `median / max` | Pico `ru_maxrss` (MiB) `median / max` | Throughput `in / out` (linhas/s, med) | Throughput `MiB/s` (med) e `throughput_basis` | Worker `bytes_moved` (`MiB`, `source`) | Engine `engine_bytes_moved` (`MiB`, `source`) | Paridade e limpeza |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| `native` (`same_engine_sql`) | `primary_cross_engine_join` | `799.988 / 804.599 / 813.105` | `198.3086 / 198.4102` | `198.0938 / 198.2344` | `68419.19 / 4349.99` | `12.89` (`engine_bytes_moved_mib / (worker_slot_ms / 1000); engine_bytes_moved = sum of pg_relation_size for source tables`) | `0` B (`0.0` MiB, `worker_moves_zero_rows`) | `10878976` B (`10.375` MiB, `sum_source_pg_relation_size_bytes`) | `3500` linhas, `a758f68532e70edc7f91770f1efed168d0f07f10d9f0032451a98dd2c4e5ad86`, `leftover=0` |
| `staged` (`cross_engine_staged_move`) | `primary_cross_engine_join` | `1738.762 / 1754.729 / 1804.435` | `303.3125 / 303.4453` | `303.3125 / 303.4453` | `31372.37 / 1994.61` | `0.58` (`bytes_moved_mib / (worker_slot_ms / 1000); bytes_moved = staged extract UTF-8 CSV wire bytes moved via worker`) | `1063711` B (`1.0144` MiB, `extract_sql_copy_csv_utf8_bytes`) | `0` B (`0.0` MiB, `worker_moves_staged_sources`) | `3500` linhas, `a758f68532e70edc7f91770f1efed168d0f07f10d9f0032451a98dd2c4e5ad86`, `leftover=0` |
| `federated` (`postgres_fdw_federated`) | `primary_cross_engine_join` | `939.725 / 958.078 / 964.48` | `197.4766 / 198.2852` | `197.1602 / 198.1211` | `57458.76 / 3653.15` | `0.88` (`engine_bytes_moved_mib / (worker_slot_ms / 1000); engine_bytes_moved = projected UTF-8 CSV wire bytes read via postgres_fdw`) | `0` B (`0.0` MiB, `worker_moves_zero_rows`) | `888711` B (`0.8475` MiB, `postgres_fdw_projected_copy_csv_utf8_bytes`) | `3500` linhas, `a758f68532e70edc7f91770f1efed168d0f07f10d9f0032451a98dd2c4e5ad86`, `leftover=0` |
| `staged_gcs_stream_copy` (`streaming_pg_to_gcs_to_pg_copy`) | `supplementary_streaming_copy` | `987.699 / 993.381 / 1077.521` | `243.75 / 244.3008` | `243.75 / 244.3008` | `50333.16 / 50333.16` | `8.41` (`bytes_moved_mib / (worker_slot_ms / 1000); bytes_moved = exact GCS stream CSV payload bytes`) | `8763656` B (`8.3577` MiB, `in_memory_gcs_stream_object_bytes`) | `0` B (`0.0` MiB, `supplementary_copy_transfer`) | `50000` linhas, `9319c3a95cb7982619c8e9e8f116a7aa7e015ea8e6740596acb4b423a2fbddca`, `leftover=0`, `temp_files_created=0` |

> **Nota de escopo sobre `federated`:** O caminho `federated` mede `postgres_fdw` em loopback local no PostgreSQL 16 (`federation_scope = "postgres_16_loopback_postgres_fdw"`). Ele valida localmente o roteamento federado do planejador, o pushdown e o consumo zero de movimentação pelo worker, mas **não** substitui a execução em GCP ao vivo com `EXTERNAL_QUERY` do BigQuery ou `bigquery_fdw` do AlloyDB gerenciado.

### Resumo JSON Literal Agregado

O bloco JSON abaixo reproduz literalmente os metadados, o resumo do dataset e os agregados por caminho de `benchmarks/results/release_qualification.json` sem alterar nenhum dígito (os arrays `samples` individuais por repetição foram omitidos aqui para legibilidade; consulte o artefato JSON original para os 12 registros de amostra):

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

## Política de Bloqueio de Release para a `v1.0.0` Estável

A criação da tag estável **`v1.0.0`** é bloqueada se qualquer uma das sete verificações abaixo falhar ou não possuir a aprovação pré-GA exigida:

| # | Gate | Comando / regra de verificação exata | Falha bloqueia `v1.0.0`? |
| --- | --- | --- | --- |
| 1 | **Lint estático, formatação e tipagem** | `uv run ruff check . && uv run ruff format --check . && uv run ty check` | **Sim** (bloqueio rígido) |
| 2 | **Suíte unitária offline e contratos de qualificação** | `uv run pytest -q -m "not integration"` (deve aprovar todos os testes, incluindo os `25` testes de `tests/test_release_qualification.py`) | **Sim** (bloqueio rígido) |
| 3 | **Suíte de qualificação em PostgreSQL 16 real** | `unset DOCKER_DEFAULT_PLATFORM && uv run pytest tests/integration/test_release_qualification_postgres.py -m integration -v` (`15` testes incluindo subprocesso real com `SIGTERM` + idempotência de retry) | **Sim** (bloqueio rígido) |
| 4 | **Gate da matriz de compatibilidade** | `uv run python scripts/check_compatibility.py --profile default` localmente e matriz completa de perfis no CI em `.github/workflows/compatibility.yml` (`minimum`, `current`, `core`, `postgres`, `bigquery`, `dataframe`, `openlineage`, `analysis`, `trino`, `duckdb`, `datafusion`, `polars`, `default`) | **Sim** (bloqueio rígido; veja [Matriz de Compatibilidade](../compatibility.md)) |
| 5 | **Build da documentação** | `uv run zensical build --clean` sai com código `0` e zero links relativos quebrados | **Sim** (bloqueio rígido) |
| 6 | **Benchmark de qualificação de desempenho** | `unset DOCKER_DEFAULT_PLATFORM && uv run python benchmarks/release_qualification_benchmark.py` com `parity_verified == true`, `leftover_staging_tables == 0`, `bytes_moved == 0` em `native` e `federated`, e `temp_files_created == 0` em `staged_gcs_stream_copy` | **Sim** (bloqueio rígido) |
| 7 | **Gate de assinatura pré-GA em nuvem ao vivo** | A `1.0.0rc1` qualifica **apenas contratos offline + PostgreSQL 16 real**. Antes de criar a tag estável `v1.0.0`, você deve executar `tests/integration/test_release_qualification_bq_gcs.py` com credenciais/recursos reais do GCP (`BigQuery` + `GCS`), ou registrar um *waiver* explícito do release manager na checklist de release para qualquer alvo live-cloud dispensado | **Sim** (bloqueio rígido salvo *waiver* explícito documentado pelo release manager) |

## Combinações Live-Cloud Ignoradas e Não Verificadas

Sucesso em nuvem ao vivo nunca é simulado como se fosse execução real. Quando credenciais de nuvem ou endpoints gerenciados não estão disponíveis, `tests/integration/test_release_qualification_bq_gcs.py` faz skip limpo com `UNVERIFIED_LIVE_CLOUD`. As sete entradas abaixo espelham literalmente `UNVERIFIED_LIVE_CLOUD_COMBINATIONS`:

| Combinação | Status | Variáveis de ambiente obrigatórias / motivo do skip | Cobertura local / offline executada | Comando para executar a verificação ao vivo |
| --- | --- | --- | --- | --- |
| `BigQuery` | `SKIPPED / UNVERIFIED_LIVE_CLOUD` | `GOOGLE_APPLICATION_CREDENTIALS` (ou `AIRSQL_QUAL_LIVE_GCP=1`), `AIRSQL_QUAL_GCP_PROJECT` (ou `GOOGLE_CLOUD_PROJECT`), `AIRSQL_QUAL_BQ_DATASET` | `tests/test_release_qualification.py`, `tests/test_backends.py`, `tests/test_bigquery_deferrable.py`, `tests/test_staged_validation.py` | `AIRSQL_QUAL_LIVE_GCP=1 AIRSQL_QUAL_GCP_PROJECT=<project> AIRSQL_QUAL_BQ_DATASET=<dataset> AIRSQL_QUAL_GCS_BUCKET=<bucket> uv run pytest tests/integration/test_release_qualification_bq_gcs.py -m integration -v` |
| `GCS` | `SKIPPED / UNVERIFIED_LIVE_CLOUD` | `GOOGLE_APPLICATION_CREDENTIALS` (ou `AIRSQL_QUAL_LIVE_GCP=1`), `AIRSQL_QUAL_GCP_PROJECT` (ou `GOOGLE_CLOUD_PROJECT`), `AIRSQL_QUAL_GCS_BUCKET` | `tests/test_release_qualification.py`, `tests/test_postgres_gcs.py`, `tests/integration/test_postgres_export.py`, `tests/integration/test_gcs_postgres_import.py` | `AIRSQL_QUAL_LIVE_GCP=1 AIRSQL_QUAL_GCP_PROJECT=<project> AIRSQL_QUAL_BQ_DATASET=<dataset> AIRSQL_QUAL_GCS_BUCKET=<bucket> uv run pytest tests/integration/test_release_qualification_bq_gcs.py -m integration -v -k test_live_gcs_direct_blobwriter` |
| `BigQuery EXTERNAL_QUERY` | `SKIPPED / UNVERIFIED_LIVE_CLOUD` | `GOOGLE_APPLICATION_CREDENTIALS` (ou `AIRSQL_QUAL_LIVE_GCP=1`), `AIRSQL_QUAL_GCP_PROJECT` (ou `GOOGLE_CLOUD_PROJECT`), `AIRSQL_QUAL_BQ_DATASET`, `AIRSQL_QUAL_BQ_CONNECTION_ID` | `tests/test_bigquery_federation.py`, `tests/test_dialect_pushdown.py` | Configure `AIRSQL_QUAL_BQ_CONNECTION_ID` junto às variáveis de GCP ao vivo e execute a qualificação de federação contra uma conexão ativa do BigQuery para Cloud SQL/Postgres |
| `AlloyDB FDW` | `SKIPPED / UNVERIFIED_LIVE_CLOUD` | `AIRSQL_QUAL_ALLOYDB_DSN`, `GOOGLE_APPLICATION_CREDENTIALS` (ou `AIRSQL_QUAL_LIVE_GCP=1`) | `tests/test_alloydb_fdw.py` (além do benchmark local em loopback `postgres_fdw` em `benchmarks/release_qualification_benchmark.py`) | Defina `AIRSQL_QUAL_ALLOYDB_DSN` e credenciais GCP ao vivo e execute `tests/test_alloydb_fdw.py` / validação de AlloyDB FDW contra uma instância AlloyDB provisionada |
| `BigQuery External/BigLake tables` | `SKIPPED / UNVERIFIED_LIVE_CLOUD` | `GOOGLE_APPLICATION_CREDENTIALS` (ou `AIRSQL_QUAL_LIVE_GCP=1`), `AIRSQL_QUAL_GCP_PROJECT` (ou `GOOGLE_CLOUD_PROJECT`), `AIRSQL_QUAL_BQ_DATASET`, `AIRSQL_QUAL_GCS_BUCKET` | `tests/test_bigquery_external_tables.py` | Forneça credenciais GCP com tabelas BigLake/External ativas e valide contra `AIRSQL_QUAL_BQ_DATASET` + `AIRSQL_QUAL_GCS_BUCKET` |
| `BigQuery Storage Read API` | `SKIPPED / UNVERIFIED_LIVE_CLOUD` | `GOOGLE_APPLICATION_CREDENTIALS` (ou `AIRSQL_QUAL_LIVE_GCP=1`), `AIRSQL_QUAL_GCP_PROJECT` (ou `GOOGLE_CLOUD_PROJECT`), `AIRSQL_QUAL_BQ_DATASET` | `tests/test_arrow_streaming.py` | Forneça credenciais GCP com a BigQuery Read API habilitada e execute a verificação de streaming Arrow contra `AIRSQL_QUAL_BQ_DATASET` |
| `Trino` | `SKIPPED / UNVERIFIED_LIVE_CLOUD` | `AIRSQL_QUAL_TRINO_HOST` | `tests/test_trino_backend.py`, `tests/test_trino_federation.py` | Defina `AIRSQL_QUAL_TRINO_HOST` apontando para um coordenador Trino ativo e execute as verificações de integração de backend e federação Trino |

## Documentação Relacionada

- [Matriz de Compatibilidade](../compatibility.md)
- [Engines Locais de Execução: DuckDB vs DataFusion](local-engines.md)
- [Aprovações HITL](hitl-approvals.md)
