---
icon: lucide/scale
description: "Decisão de arquitetura baseada em evidências comparando DuckDB 2.0.1 e DataFusion 56.0.0 como engines locais opcionais de execução no AirSQL (#87, apoiando #64 e #49)."
---

# Engines Locais de Execução: DuckDB vs DataFusion

Esta decisão de arquitetura registra a comparação empírica entre **DuckDB `2.0.1`** e **Apache DataFusion Python `56.0.0`** executada para a issue `#87` do AirSQL. Ela embasa duas integrações opcionais futuras sem alterar o `pyproject.toml` nem o `uv.lock` neste momento:

- **Issue `#64`** — execução local limitada multi-fonte ao lado do provedor opcional Trino.
- **Issue `#49`** — avaliação opcional pré-carga de [`@sql.check`](../usage/query/check.md) sobre arquivos via `ObjectStoragePath` usando a integração DataFusion do Airflow Common SQL.

Todos os números desta página vêm literalmente de `benchmarks/results/latest.json` (107.571 bytes, SHA-256 `b5727a57f79d9b7d27df9b19e7fadca4fcd784cb791f4c8f3533ee4dca46ab3e`).

## Resumo da Decisão

**Nem DuckDB nem DataFusion pertencem ao core do `airsql` nem às dependências `default`.** Ambas as engines permanecem estritamente como extras opcionais, com zero imports antecipados no topo dos módulos.

| Fronteira | Recomendação | Evidência principal |
| --- | --- | --- |
| `core` / `default` | **Nenhuma engine** | Evita adicionar `61.53 MiB` (`duckdb`) ou `269.86 MiB` (`datafusion` + deps transitivas) e wheels binários nativos em ambientes Airflow usados apenas para parsing de DAGs ou execução remota. |
| `airsql[duckdb]` (`#64`) | **Engine principal para execução local limitada multi-fonte** (junto ao Trino opcional) | Zero dependências transitivas (`61.53 MiB`, 1 pacote vs `269.86 MiB`, 4 pacotes; delta de wheel `61.028 MiB` vs `119.614 MiB` mesmo quando `pyarrow` já está instalado), `VmHWM` de baseline no cold import ~1,9× (`1.87×`) menor (`39.92 MiB` vs `74.74 MiB`), menor pico de `VmHWM` em todos os `15/15` workloads medidos, allowlist nativa de caminhos e lockdown no nível da engine (`allowed_directories` → `enable_external_access = false` → `lock_configuration = true`) e limite nativo de spill em disco (`max_temp_directory_size`). |
| `airsql[datafusion]` (`#49`) | **Estritamente restrito ao `@sql.check` opcional pré-carga sobre `ObjectStoragePath`** | Execução competitiva ou mais rápida em scan, join e DQ médio/grande (`large` `dq_checks`: exec `375.12 ms` vs `425.57 ms`, wall `409.65 ms` vs `570.05 ms`), menor overhead de inicialização/encerramento de processo nos wall times pequenos e médios (`init_ms_median` `~35–37 ms` vs `~85–97 ms`) e alinhamento com o DataFusion do Airflow Common SQL. Exige guardas do lado do AirSQL (`SQLOptions`, `validate_approved_path` e monitor externo de spill) porque o DataFusion Python `56.0.0` não possui allowlist nativa de caminhos locais nem `max_temp_directory_size` nativo. |

### Por Que Não Usar Apenas Uma Engine?

Uma alternativa com engine única (apenas `duckdb`) reduziria a superfície de empacotamento, o consumo de memória e o código de segurança. Manter `airsql[datafusion]` como segundo extra opcional se justifica **apenas** pela integração direta da `#49` com o caminho DataFusion do Airflow Common SQL sobre `ObjectStoragePath` — não como fallback local genérico. Para a `#64` (execução local limitada multi-fonte), o AirSQL permanece em `airsql[duckdb]` ao lado do Trino opcional.

### Contrato Transversal Obrigatório (Ambas as Engines)

1. **Zero imports antecipados no topo.** Importar `airsql` ou `airsql.planner` nunca pode importar `duckdb` nem `datafusion`.
2. **Erro claro para extra ausente.** Quando um operador ou política solicitar uma engine não instalada, levante `MissingExtraError` (`airsql._extras`) com o comando exato de instalação (por exemplo, `pip install "airsql[duckdb]"` ou `pip install "airsql[datafusion]"`).
3. **Limpeza do diretório de spill sob responsabilidade do processo pai.** Ambas as engines deixaram arquivos temporários de spill no disco após `SIGTERM` e `SIGKILL` durante spill ativo (`6/6` probes de limpeza verificados). Todo caminho de execução deve manter um diretório temporário por tentativa gerenciado por guarda no processo pai (`SpillDirectoryGuard` / `finally` do operador).
4. **Folga de memória do SO acima do limite da engine.** Reserve **+160–270 MiB** de folga de memória no SO acima do `memory_limit` / `fair_spill_pool` configurado para Python, PyArrow e overhead do alocador. O pico observado de `VmHWM` ultrapassou o limite configurado em `+164.68 MiB` (`duckdb`, `large`/128 MB: `292.68 MiB`), `+256.36 MiB` (`datafusion`, `large`/128 MB: `384.36 MiB`), `+160.3 MiB` (`duckdb`, `large`/256 MB: `416.3 MiB`), `+240.27 MiB` (`datafusion`, `medium`/64 MB: `304.27 MiB`) e `+172.6 MiB` antes de `OutOfMemoryException` (`duckdb`, `large`/64 MB: `236.6 MiB`).

## Metodologia, Host e Reprodutibilidade

Cada execução ocorre em um subprocesso novo e isolado com arquivos Parquet sintéticos e determinísticos gerados via `pyarrow` puro e aritmética (sem `random`, sem `numpy`). Os scripts, resultados e testes ficam em:

- `benchmarks/README.md` — visão geral do harness, definição dos schemas e flags da CLI
- `benchmarks/results/latest.json` — artefato JSON estruturado completo (SHA-256 `b5727a57f79d9b7d27df9b19e7fadca4fcd784cb791f4c8f3533ee4dca46ab3e`)
- `tests/test_engine_benchmark.py` — testes unitários e de paridade com `importorskip` (incluindo verificação ao vivo dos escalares de DQ contra `expected_dq`)

### Ambiente Registrado

| Campo | Valor |
| --- | --- |
| Timestamp (UTC) | `2026-12-20T23:40:16.520564+00:00` |
| SO / Kernel / Arquitetura | `Linux 7.0.0-1017-oracle` (`aarch64`) |
| CPUs / RAM | `2` CPUs, `11924.4 MiB` de RAM total |
| Python | `3.12.16` |
| Engines e Arrow | `duckdb 2.0.1`, `datafusion 56.0.0`, `pyarrow 26.0.1` |
| Parâmetros da CLI | `scales=small,medium,large`, `repeats=3`, `memory_limit_mb=1024`, `spill_caps_mb=64,128,256`, `threads=2` |

### Manifesto do Dataset

Cada escala grava **6 arquivos Parquet com compressão Zstd**: 4 partições de `orders` (`orders_part_00.parquet` .. `orders_part_03.parquet`) e 2 partições de `customers` (`customers_part_00.parquet` .. `customers_part_01.parquet`). Para a `#49`, violações determinísticas de qualidade de dados (chaves duplicadas, valores negativos e chaves estrangeiras órfãs) são injetadas **estritamente após a linha 100** (especificamente em linhas `> 150`, conforme documentado em `benchmarks/README.md`), evitando que verificações por amostragem inicial deixem passar os erros.

| Escala | Arquivos / linhas de `orders` | Arquivos / linhas de `customers` | Total de bytes | `null_amount_rows` | `negative_amount_rows` | `orphan_fk_rows` | `duplicate_key_groups` |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `small` | 4 / 100.000 | 2 / 10.000 | 2.783.751 | 5.000 | 100 | 500 | 100 |
| `medium` | 4 / 500.000 | 2 / 50.000 | 14.551.209 | 25.000 | 500 | 2.500 | 100 |
| `large` | 4 / 2.000.000 | 2 / 200.000 | 60.014.008 | 100.000 | 2.000 | 10.000 | 100 |

### Como Reproduzir a Execução

Ambas as engines são instaladas de forma efêmera via `--no-project --with ...`, preservando `pyproject.toml` e `uv.lock` intactos. Passe `--threads 2` para reproduzir a execução registrada (o padrão da CLI é `4`):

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

## Comparação Empírica

### Pegada de Dependências e Cold Import

Medido em ambientes `uv venv` descartáveis por engine. O campo `ru_maxrss_mib` (`110.02 MiB` em ambas as entradas) reflete o processo pai do runner; portanto, `baseline_vm_hwm_mib_median` é a métrica de memória de cold import por engine.

| Engine | Versão | `site_packages_mib` | Pacotes | Tamanho por pacote (`MiB`) | Amostras de cold import (`ms`) | Mediana de cold import (`ms`) | Mediana de `VmHWM` baseline (`MiB`) |
| --- | --- | ---: | ---: | --- | --- | ---: | ---: |
| `duckdb` | `2.0.1` | `61.53` | `1` | `duckdb`: `61.028` | `153.7`, `54.39`, `52.87` | `54.39` | `39.92` |
| `datafusion` | `56.0.0` | `269.86` | `4` | `pyarrow`: `148.911`, `datafusion`: `119.614`, `typing_extensions`: `0.174`, `cloudpickle`: `0.066` | `173.5`, `56.05`, `52.35` | `56.05` | `74.74` |

Mesmo em ambientes onde `pyarrow` já está instalado (como `airsql[dataframe]` ou `airsql[bigquery]`), `datafusion` adiciona `119.614 MiB` — quase o dobro dos `61.028 MiB` do wheel do DuckDB — e inicia com `VmHWM` de cold import `1.87×` maior (`74.74 MiB` vs `39.92 MiB`). As medianas de latência de cold import são praticamente empatadas (`54.39 ms` vs `56.05 ms`).

### Latência dos Workloads e Pico de RSS (`VmHWM`)

Todos os workloads principais rodaram com `memory_limit_mb=1024`, `max_spill_mb=1024`, `threads=2` e `3` repetições em subprocessos novos por `(scale, workload, engine)`. Todos registraram `status="ok"` e `peak_spill_bytes_max=0`.

| Escala | Workload | Engine | Linhas | `init_ms` med | `exec_ms` min / med / max | `wall_ms` med | `VmHWM` max (`MiB`) |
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

Principais observações:

- **Wall vs exec (inicialização e encerramento).** O DuckDB apresentou maior overhead fixo por subprocesso (`init_ms_median` `84.65–132.03 ms` vs `34.69–101.66 ms` no DataFusion), o que domina o `wall_ms_median` nas escalas `small` e `medium`. Em `exec_ms_median`, a diferença em `small` é pequena (na faixa de `~1–14 ms`).
- **Vencedores em `large` (2M `orders`, 200k `customers`).** O DataFusion foi mais rápido em `parquet_scan` (`191.77 ms` vs `379.26 ms`), `multi_table_join` (`187.84 ms` vs `259.59 ms`) e `dq_checks` (`375.12 ms` vs `425.57 ms`). O DuckDB foi mais rápido em `aggregations` (`138.9 ms` vs `360.18 ms`) e `spill_stress` (`348.91 ms` vs `764.92 ms`).
- **Pico de memória (`VmHWM`).** O DuckDB consumiu menos memória residente de pico em **todos os `15/15` pares `(scale, workload)`**, economizando entre `12.41 MiB` (`large` `spill_stress`) e `100.47 MiB` (`large` `dq_checks`).

### Matriz de Spill em Disco

A matriz executa `spill_stress` sob limites rígidos de `memory_limit_mb` (`64`, `128`, `256`). O harness define `max_spill_mb = max(cap_mb * 4, 256)`, de modo que os limites efetivos de spill em disco são `256 MB` (`268,435,456 B`) para `64 MB`, `512 MB` (`536,870,912 B`) para `128 MB` e `1024 MB` para `256 MB`.

| Escala | Limite de memória (`MB`) | `max_spill_mb` efetivo | Engine | Modo de enforcement | Status / Erro | `exec_ms` | `wall_ms` | `VmHWM` (`MiB`) | `peak_spill_bytes` | `post_close_spill_bytes` | `residual_spill_bytes` |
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

Detalhes das falhas e variabilidade entre execuções:

- **`large` / `64 MB` (`duckdb`):** `OutOfMemoryException` — `"could not allocate block of size 256.0 KiB (60.9 MiB/61.0 MiB used)"`. Falhou de forma limpa dentro da engine com `0` bytes gravados em spill e `0` bytes residuais.
- **`large` / `64 MB` (`datafusion`):** encerrado via `SIGTERM` pelo `external_monitor` (`SpillCapExceeded`) após o uso de spill atingir `270,194,656 B` contra o limite de `268,435,456 B` (`+1,759,200 B` de overshoot). Esse pequeno overshoot é inerente ao polling de 25 ms porque o DataFusion Python `56.0.0` não expõe setter nativo de `max_temp_directory_size`. Antes da limpeza restaram `32` arquivos (`270,194,656 B`); o `SpillDirectoryGuard` reduziu arquivos e bytes residuais a `0`.
- **Variabilidade entre execuções em `large` / `128 MB`.** Na matriz de spill, o DuckDB registrou `peak_spill_bytes=0`, enquanto no probe de limpeza com a mesma configuração `large` / `128 MB` ele gravou `15,990,784 B` (4 arquivos) em spill e concluiu normalmente. Escalonamento paralelo e timing do alocador podem fazer uma consulta limítrofe permanecer em RAM ou acionar spill.

### Matriz de Paridade de Tipos e Resultados

Em todas as 3 escalas × 5 workloads (`15/15` células), **`values_equal=True` com `0` divergências de valor**. Cada diferença de tipo Arrow abaixo foi idêntica em `small`, `medium` e `large`:

| Workload | `values_equal` | `schema_exact_match` | Diferenças de tipo Arrow (`duckdb` vs `datafusion`) |
| --- | --- | --- | --- |
| `parquet_scan` | `true` | `false` | `region`, `status`: `string` vs `string_view`; `created_at_utc`: `timestamp[us, tz=Etc/UTC]` vs `timestamp[us, tz=UTC]` |
| `multi_table_join` | `true` | `false` | `segment`, `region`: `string` vs `string_view`; `gross_amount`, `total_credit_limit`: `decimal128(38, 2)` vs `decimal128(28, 2)`; `avg_amount`: `double` vs `decimal128(22, 6)` |
| `aggregations` | `true` | `false` | `region`, `status`: `string` vs `string_view`; `sum_amount`: `decimal128(38, 2)` vs `decimal128(28, 2)`; `avg_amount`: `double` vs `decimal128(22, 6)`; `min_created_utc`: `timestamp[us, tz=Etc/UTC]` vs `timestamp[us, tz=UTC]` |
| `dq_checks` | `true` | `false` | `null_rate.null_amount_rows`: `decimal128(38, 0)` vs `int64` *(as sub-checagens `negative_amount`, `orphan_fk` e `duplicate_keys` tiveram schema exato: `schema_exact_match=true`)* |
| `spill_stress` | `true` | `false` | `region`, `segment`, `first_note`, `last_note`: `string` vs `string_view`; `total_amount`: `decimal128(38, 2)` vs `decimal128(28, 2)`; `avg_amount`: `double` vs `decimal128(22, 6)` |

> **Nota sobre o gabarito de DQ.** O arquivo `benchmarks/results/latest.json` guarda metadados agregados e diffs de paridade, não os escalares brutos retornados por `dq_checks`. A verificação ao vivo de que o SQL de `dq_checks` bate com `DatasetManifest.expected_dq` em ambas as engines está em `tests/test_engine_benchmark.py`.

#### Regras de Normalização para Operadores e Avaliadores de Check no AirSQL

1. **String views:** normalize `string_view` do Arrow para `string` (ou `str` UTF-8 em Python) antes de comparar contratos ou enviar via XCom.
2. **Aliases de timezone UTC:** canonicalize `Etc/UTC` e `UTC` para UTC ao validar contratos de schema.
3. **Precisão de `SUM(decimal128(18, 2))`:** não assuma `decimal128(38, 2)` nem `decimal128(28, 2)` como únicos entre engines; faça o alargamento ou comparação segundo a precisão/escala alvo do `SchemaContract`.
4. **`AVG(decimal128(18, 2))`:** o DuckDB retorna `double` enquanto o DataFusion retorna `decimal128(22, 6)`; faça cast explícito conforme o contrato alvo ou regras de tolerância.
5. **Contadores `SUM(CASE ...)` em checks de DQ:** o DuckDB retorna `decimal128(38, 0)` enquanto o DataFusion retorna `int64`; converta contagens inteiras com `CAST(... AS BIGINT)` no SQL ou normalize para `int` em Python nos avaliadores de check.

### Isolamento de Segurança e Lockdown de Extensões

Todos os **`13/13` probes de segurança passaram** (`6/6` DuckDB, `7/7` DataFusion):

| Engine | Probe | Esperado | Status | Passou | Tipo de erro |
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

#### Requisito Verificado de Ordem de Configuração no DuckDB `2.0.1`

Passar `allowed_directories` e `enable_external_access = false` juntos em `duckdb.connect(config=...)` levanta `InvalidInputException`. Os comandos de hardening **precisam** rodar exatamente nesta ordem após a conexão (com autoload/autoinstall de extensões e extensões comunitárias desabilitados em `config=`):

1. `SET allowed_directories = ?` (incluindo os diretórios de entrada aprovados **e** o diretório de spill da tentativa)
2. `SET enable_external_access = false`
3. `SET lock_configuration = true`

O DataFusion `56.0.0` depende de **guardas do lado do AirSQL**: `validate_approved_path` (rejeitando esquemas de URI, bytes nulos, metacaracteres glob e caminhos fora de `allowed_roots`), nenhuma chamada a `register_object_store(...)`, `SQLOptions().with_allow_ddl(False).with_allow_dml(False).with_allow_statements(False)` e o monitor externo de spill.

### Cancelamento com Spill Ativo e Limpeza por Timeout

Todos os **`6/6` probes de limpeza passaram** em `large` com `memory_limit_mb=128` (`max_spill_mb=512`). Em todas as execuções sinalizadas, o spill ativo em disco foi observado *antes* do envio do sinal (`spill_observed_before_signal=true`).

| Engine | Modo | Código de retorno | Sinal enviado | `query_started` | `spill_observed_before_signal` | `peak_spill_files` | `peak_spill_bytes` | `post_close_spill_bytes` | `pre_cleanup_spill_files` | `pre_cleanup_spill_bytes` | `residual_files` | `residual_bytes` |
| --- | --- | ---: | --- | --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `duckdb` | `normal` | `0` | `—` | `true` | `false` | 4 | 15,990,784 | 0 | 0 | 0 | 0 | 0 |
| `duckdb` | `sigterm` | `-15` | `SIGTERM` | `true` | `true` | 3 | 458,752 | `—` | 3 | 458,752 | 0 | 0 |
| `duckdb` | `timeout_sigkill` | `-9` | `SIGKILL` | `true` | `true` | 4 | 1,048,576 | `—` | 4 | 1,048,576 | 0 | 0 |
| `datafusion` | `normal` | `0` | `—` | `true` | `false` | 24 | 354,902,969 | 0 | 0 | 0 | 0 | 0 |
| `datafusion` | `sigterm` | `-15` | `SIGTERM` | `true` | `true` | 1 | 738,544 | `—` | 1 | 738,544 | 0 | 0 |
| `datafusion` | `timeout_sigkill` | `-9` | `SIGKILL` | `true` | `true` | 1 | 6,114,912 | `—` | 1 | 6,114,912 | 0 | 0 |

No encerramento normal, ambas as engines limpam o próprio diretório (`post_close_spill_bytes=0`), mas **nenhuma das duas consegue limpar após `SIGTERM` ou `SIGKILL`**. Ambas deixaram arquivos temporários ativos (`458,752 B`–`6,114,912 B`), zerados pelo `SpillDirectoryGuard`.

## Fronteiras dos Extras Opcionais e Contrato de Lazy Import

Nenhum dos dois extras foi adicionado ao `pyproject.toml` ou ao `uv.lock` na `#87`; eles estão previstos para a `#64` e a `#49`. Consulte a [Matriz de Compatibilidade](../compatibility.md) para os perfis atuais.

| Extra | Status na `#87` | Escopo planejado | Dependência da engine | Contrato de import e erro |
| --- | --- | --- | --- | --- |
| `core` | Existente | Padrão do `airsql` sem extras (`1.0.0`) | Nenhuma | Nenhum import de engine local; solicitar uma levanta `MissingExtraError`. |
| `default` | Existente | Perfil de compatibilidade da `0.20.x` (`core` + `postgres` + `bigquery` + `dataframe`) | Nenhuma | Não puxa DuckDB nem DataFusion. |
| `airsql[duckdb]` | Planejado (`#64`) | Execução local limitada multi-fonte junto ao provedor opcional Trino | `duckdb` (zero deps transitivas) | Apenas lazy import; extra ausente levanta `MissingExtraError` com comando de instalação. |
| `airsql[datafusion]` | Planejado (`#49`) | `@sql.check` opcional pré-carga sobre `ObjectStoragePath` via Airflow Common SQL DataFusion | `datafusion` (puxa `pyarrow`, `cloudpickle`, `typing_extensions`) | Apenas lazy import; extra ausente levanta `MissingExtraError` com comando de instalação; exige guardas do lado do AirSQL e monitor externo de spill. |

## Regras de Política do Planner (`airsql.planner`)

A execução local se encaixa na ordem determinística de rotas existente no AirSQL (`DEFAULT_ROUTE_ORDER` em `src/airsql/planner/policies.py`):

1. `TransferRouteKind.SAME_ENGINE_SQL`
2. `TransferRouteKind.FEDERATED_QUERY`
3. `TransferRouteKind.DIRECT_ARROW_STREAM`
4. `TransferRouteKind.STAGED_OBJECT_STORAGE`
5. `TransferRouteKind.BOUNDED_LOCAL_FALLBACK`

O módulo `airsql.planner.routing` define `DEFAULT_BOUNDED_LOCAL_MAX_ROWS = 10_000_000`, enquanto `BoundedLocalPolicy` usa por padrão `enabled=False`, `max_rows=None`, `max_bytes=None` e `require_known_estimate=False`. `MovementMode` controla a movimentação física (`DENY`, `FEDERATED_ONLY`, `ALLOW`).

| Condição | Decisão do planner | Código / classe de erro |
| --- | --- | --- |
| Mesma conexão/engine ou rota elegível de federação, streaming ou staging | **Manter Remoto** (prioridade anterior em `DEFAULT_ROUTE_ORDER`) | — |
| `MovementMode.DENY` (ou `FEDERATED_ONLY` para movimentação física) | **Manter Remoto / Rejeitar movimentação local** | `RejectionCode.MOVEMENT_DENIED` |
| `dry_run=True` com `allow_movement_on_dry_run=False` | **Rejeitar** | `RejectionCode.DRY_RUN_MOVEMENT_FORBIDDEN` |
| `BoundedLocalPolicy.enabled=False` | **Rejeição Rígida** | `RejectionCode.LOCAL_EXECUTION_DISABLED` |
| Ausência de limites (`max_rows=None` e `max_bytes=None`) ou estimativa desconhecida com `require_known_estimate=True` | **Rejeição Rígida** | `RejectionCode.LOCAL_EXECUTION_UNBOUNDED` |
| Linhas ou bytes estimados acima de `BoundedLocalPolicy.max_rows` / `BoundedLocalPolicy.max_bytes` | **Rejeição Rígida** (`airsql.planner` atual) | `RejectionCode.LOCAL_EXECUTION_LIMIT_EXCEEDED` |
| Modo de escrita não suportado pela rota | **Rejeição Rígida** | `RejectionCode.UNSUPPORTED_WRITE_MODE` |
| Destino somente leitura | **Rejeição Rígida** | `RejectionCode.READ_ONLY_TARGET` |
| Limite de memória da engine + folga de `+160–270 MiB` do SO excedido | **Rejeição Rígida** (guarda de runtime/integração a implementar na `#64`/`#49`; não faz parte do `airsql.planner` atual) | Guarda de runtime planejada (separada de `LOCAL_EXECUTION_LIMIT_EXCEEDED`) |
| Caminho local não aprovado, glob, byte nulo ou URI remota enviados à engine local | **Rejeição Rígida** (guarda de runtime/integração a implementar na `#64`/`#49`; não faz parte do `airsql.planner` atual) | `PermissionError` (guarda do AirSQL) / `PermissionException` no DuckDB |
| Extra opcional necessário (`airsql[duckdb]` ou `airsql[datafusion]`) não instalado | **Rejeição Rígida** | `RejectionCode.PROVIDER_UNAVAILABLE` (`airsql.planner` atual quando provedor indisponível) / `MissingExtraError` (import em runtime planejado na `#64`/`#49`) |
| Diretório de spill ausente/sem escrita ou limite de spill excedido em runtime | **Rejeição Rígida** (guarda de runtime/integração a implementar na `#64`/`#49`; não faz parte do `airsql.planner` atual) | Falha rápida antes da execução / `OutOfMemoryException` (DuckDB) ou `SpillCapExceeded` (monitor externo do DataFusion) |
| Todas as verificações aprovadas: `enabled=True`, estimativa limitada dentro dos limites de `BoundedLocalPolicy`, mais as guardas de runtime da `#64`/`#49` (folga do SO, caminhos aprovados, extra instalado e guarda de spill ativa) | **Permitir Local Limitado** (`#64` em `airsql[duckdb]`, `#49` para checks de arquivo em `airsql[datafusion]`) | `ExecutionPolicyError` não é levantado |

## Limitações e Próximos Passos

- **Host e arquitetura únicos.** As medições vêm de um único host `Linux 7.0.0-1017-oracle` (`aarch64`, 2 CPUs, `11924.4 MiB` de RAM). Vale validar a latência relativa e a folga de `VmHWM` em workers Airflow `x86_64` caso os contêineres tenham limites rígidos.
- **Dataset sintético apenas em Parquet.** Não foram medidas latência de rede nem vazão real de Trino, GCS ou S3.
- **Sem limite nativo de spill no DataFusion Python `56.0.0`.** O `airsql[datafusion]` exige monitor por polling no processo pai até que o upstream exponha um setter nativo de limite de spill em disco nos bindings Python.
- **Correção de desempate em `parquet_scan`.** Durante a Etapa 2 do benchmark, `parquet_scan` recebeu `ORDER BY order_id ASC, customer_id ASC, created_at_utc ASC, amount ASC NULLS LAST LIMIT 500` para garantir ordenação determinística entre engines antes da gravação de `latest.json`.
- **Escalares brutos de DQ fora de `latest.json`.** O `latest.json` registra metadados de paridade de schema e valores; os escalares brutos de `dq_checks` são verificados ao vivo contra `DatasetManifest.expected_dq` em `tests/test_engine_benchmark.py`.
- **Próximas issues:** implementar `airsql[duckdb]` com lazy imports na `#64` e `airsql[datafusion]` (com `validate_approved_path`, `SQLOptions` e monitor externo de spill) na `#49`.
- **Páginas relacionadas:** [Matriz de Compatibilidade](../compatibility.md), [Primeiros Passos](../getting-started.md), [Verificações de Qualidade de Dados (`@sql.check`)](../usage/query/check.md) e [Referência da API do Planner](../reference/planner.md).
