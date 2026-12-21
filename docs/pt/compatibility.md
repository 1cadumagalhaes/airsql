---
icon: lucide/layers
description: "Combinações suportadas de Python, Apache Airflow, Task SDK, provedores, pandas e extras modulares no AirSQL, com as incompatibilidades verificadas empiricamente."
---

# Matriz de Compatibilidade

O AirSQL tem como alvo o Task SDK do Apache Airflow 3 (`airflow.sdk`). Todas as versões desta página foram verificadas empiricamente — instalando o wheel publicado em um ambiente virtual limpo, sem nenhuma dependência de desenvolvimento, fazendo o parsing das DAGs, instanciando cada operador, sensor e operador de transferência e passando DataFrames por `airflow.sdk.serde`.

Dois conjuntos importam:

- **Conjunto mínimo compatível** — as versões mais baixas com que o AirSQL funciona, verificadas e cobradas na CI junto com os pisos das dependências declarados no `pyproject.toml`. O próprio `apache-airflow` é um requisito de runtime do host, não uma dependência de runtime do `pyproject.toml`.
- **Conjunto suportado atual** — as versões para as quais uma instalação nova resolve hoje e a combinação contra a qual o AirSQL é testado ativamente.

## Versões Verificadas

| Componente | Restrição declarada | Mínimo compatível (verificado) | Suportado atual (verificado) |
| --- | --- | --- | --- |
| Python | `>= 3.12` | `3.12` / `3.13` | `3.12.16` / `3.13.18` |
| `apache-airflow` | `>= 3.3.1` *(runtime do host; não fixado nas deps de runtime do `pyproject.toml`)* | `3.3.1` | `3.4.1` |
| `apache-airflow-task-sdk` | *(via Airflow)* | `1.3.1` | `1.4.1` |
| `apache-airflow-providers-common-sql` | `>= 1.31.0` | `1.31.0` | `3.2.0` |
| `apache-airflow-providers-postgres` | `>= 6.5.4` | `6.5.4` | `7.1.2` |
| `apache-airflow-providers-google` | `>= 19.5.0` | `19.5.0` | `23.1.0` |
| `apache-airflow-providers-trino` | `>= 6.4.0` | `6.4.0` | `7.0.1` |
| `apache-airflow-providers-openlineage` | `>= 2.10.0` | `2.10.0` | `2.21.2` |
| `pandas` | `>= 3.0.1` | `3.0.1` | `3.1.2` |
| `polars` | `>= 1.26.0` | `1.26.0` | `2.2.0` |
| `pyarrow` | `>= 23.0.1` | `23.0.1` | `26.0.1` |
| `pydantic` | `>= 2.12.5` | `2.12.5` | `2.14.4` |
| `minijinja` | `>= 3.1.0` | `3.1.0` | `3.1.0` |
| `sqlalchemy` | `>= 2.0.0` *(Airflow `3.3.1+` exige `>= 2.0.50`)* | `>= 2.0.50` *(transitivo sem pin: `2.1.10`)* | `2.1.10` |
| `psycopg[binary,pool]` | `>= 3.3.0` | `3.3.0` | `3.3.10` |
| `db-dtypes` | `>= 1.4.4` | `1.4.4` | `1.9.0` |
| `sqlglot` | `>= 30.40.0` | `30.40.0` | `30.41.0` |
| `duckdb` | `>= 1.4.4` | `1.4.4` | `2.0.1` |
| `datafusion` | `>= 50.0.0` | `50.0.0` | `56.0.0` |

O `sqlalchemy` é declarado como `>= 2.0.0` no extra `postgres`, mas o próprio Apache Airflow `3.3.1+` fixa `sqlalchemy[asyncio]>= 2.0.50`. Portanto, `2.0.50` é o piso efetivo em qualquer ambiente que consiga resolver o Airflow.

## Perfis de Extras Modulares

O AirSQL separa as integrações de provedores, DataFrames e linhagem em extras. Cada perfil abaixo foi instalado de forma isolada e verificado tanto pela presença do que declara quanto pela ausência do que não deve trazer.

| Perfil | Adiciona | Ausências relevantes |
| --- | --- | --- |
| `core` (core mínimo, padrão do `airsql` sem extras na `1.0.0`) | `apache-airflow-providers-common-sql>=1.31.0`, `pydantic>=2.12.5`, `minijinja>=3.1.0` | As checagens opcionais de provedores, DataFrame e OpenLineage são ignoradas com motivos de skip explícitos; extras ausentes levantam `MissingExtraError` com os comandos de instalação. |
| `postgres` | `apache-airflow-providers-postgres>=6.5.4`, `psycopg[binary,pool]>=3.3.0`, `sqlalchemy>=2.0.0` | Google/BigQuery, pandas/PyArrow e OpenLineage continuam ausentes. |
| `bigquery` (alias: `google`) | `apache-airflow-providers-google>=19.5.0`, `db-dtypes>=1.4.4` | O `db-dtypes` instala `pandas` e `pyarrow` de forma transitiva; `apache-airflow-providers-postgres`, `psycopg` e `apache-airflow-providers-openlineage` continuam ausentes. |
| `dataframe` (alias: `pandas`) | `pandas>=3.0.1`, `pyarrow>=23.0.1` | PostgreSQL, Google/BigQuery e OpenLineage continuam ausentes. |
| `openlineage` | `apache-airflow-providers-openlineage>=2.10.0` | PostgreSQL, Google/BigQuery e pandas/PyArrow continuam ausentes. |
| `analysis` | `sqlglot>=30.40.0` | PostgreSQL, Google/BigQuery, pandas/PyArrow e OpenLineage continuam ausentes; `import airsql` e `import airsql.analysis` não carregam o `sqlglot` de forma antecipada. |
| `trino` | `apache-airflow-providers-trino>=6.4.0` | Instala `pandas` transitivamente sem `pyarrow`, enquanto PostgreSQL, Google/BigQuery, `pyarrow`, OpenLineage, `sqlglot`, `duckdb` e `datafusion` continuam ausentes; imports de hook e cliente `trino` permanecem lazy. |
| `duckdb` | `duckdb>=1.4.4` | Zero dependências transitivas; PostgreSQL, Google/BigQuery, `pandas`/`pyarrow`, OpenLineage, `sqlglot`, Trino e `datafusion` continuam ausentes; imports permanecem lazy. |
| `datafusion` | `datafusion>=50.0.0` | Instala `pyarrow` transitivamente sem `pandas`; PostgreSQL, Google/BigQuery, `pandas`, OpenLineage, `sqlglot`, Trino e `duckdb` continuam ausentes; imports permanecem lazy. |
| `polars` | `polars>=1.26.0` | Zero dependências transitivas (`postgres`, `bigquery`, `pandas`, `pyarrow`, `openlineage`, `sqlglot`, `trino`, `duckdb` e `datafusion` continuam ausentes; imports permanecem lazy). |
| `default` (período de compatibilidade do `airsql` sem extras na `0.20.x`) | Core + `postgres` + `bigquery` + `dataframe` | Omite `openlineage`, `analysis`, `trino`, `duckdb`, `datafusion` e `polars`, então `build_openlineage_facets` retorna `None` e chamar `airsql.analysis`, backends/planejadores opcionais ausentes, checks de arquivo DataFusion ou `df_type='polars'` levanta `MissingExtraError`. |
| `all` | União sem duplicatas de `postgres`, `bigquery`, `dataframe`, `openlineage`, `analysis`, `trino`, `duckdb`, `datafusion` e `polars` | — |

Veja os [Primeiros Passos](getting-started.md) para os comandos de instalação e o caminho de migração de `0.20.x` para `1.0.0`.

## Combinações Incompatíveis Documentadas

Cada combinação abaixo foi reproduzida, não inferida. A remediação é a primeira configuração suportada que funciona.

### 1. Python `< 3.12`

**Não suportado.** O AirSQL declara `requires-python = ">=3.12"` e usa aliases de tipo PEP 695, que interpretadores anteriores não conseguem interpretar.

*Remediação:* atualize para Python `3.12` ou `3.13`.

### 2. Apache Airflow `2.x` (`< 3.0.0`)

**Não suportado.** O AirSQL tem como alvo o Task SDK do Airflow 3 (`airflow.sdk`); o Airflow 2 traz outro modelo de decorators e de serialização.

*Remediação:* atualize para Apache Airflow `>= 3.3.1`.

### 3. Apache Airflow `3.0.x` (`3.0.0` – `3.0.6`, `task-sdk 1.0.x`)

**Incompatível.** Três falhas independentes:

- O `apache-airflow-core 3.0.x` exige `sqlalchemy[asyncio]>= 1.4.49,<2.0`, em conflito com o `sqlalchemy>=2.0.0` do AirSQL.
- O `airflow.sdk.bases.decorator` não expõe `determine_kwargs`, então `import airsql` falha.
- O `airflow.sdk.serde` não existe.

*Remediação:* atualize para `apache-airflow >= 3.3.1`.

### 4. Apache Airflow `3.1.x` (`3.1.0` – `3.1.8`, `task-sdk 1.1.x`)

**Incompatível.** O `airflow.sdk.bases.decorator` ainda não tem `determine_kwargs`, o que quebra `import airsql` e o parsing de DAGs. A `3.1.0` também falha sem pin porque `structlog>=26` removeu `structlog.dev.Styles`.

*Remediação:* atualize para `apache-airflow >= 3.3.1`.

### 5. Apache Airflow `3.2.x` – `3.3.0` (`task-sdk 1.2.x` – `1.3.0`) com `pandas >= 3.0.1`

**Incompatível para serialização de DataFrame via XCom** (`@sql.dataframe`, `DataFrameLoadOperator`, `DataFrameMergeOperator`). O `airflow.sdk.serde.serialize(df)` levanta `TypeError: cannot serialize object of type <class 'pandas.DataFrame'>`, porque o pandas 3.x moveu `DataFrame.__module__` para `pandas` e o `apache-airflow-task-sdk` só passou a suportar isso na `1.3.1` (`apache-airflow >= 3.3.1`).

*Remediação:* atualize todos os componentes do Airflow — especialmente os workers, que são os processos que desserializam — para `>= 3.3.1`.

### 6. `apache-airflow-providers-openlineage < 2.10.0` com Apache Airflow `>= 3.3.1`

**Incompatível.** O provedor instala sem erro e quebra no import porque referencia internos do Airflow que não existem mais: `airflow.models.Operator` (`2.0.0`), `airflow.utils.module_loading` (`2.1.0` – `2.7.0`) e `airflow.models.mappedoperator` (`2.8.0` – `2.9.0`).

*Remediação:* instale `apache-airflow-providers-openlineage >= 2.10.0`. Os extras `openlineage` e `all` do AirSQL declaram esse piso.

### 7. `pandas < 3.0.1` ou `pyarrow` ausente

**Não suportado.** Ambos ficam abaixo do piso de dependências do AirSQL e quebram a normalização de dtypes com base em Arrow e as garantias do serde nativo de DataFrame via XCom do Airflow.

*Remediação:* instale o extra `dataframe` (`pandas>=3.0.1`, `pyarrow>=23.0.1`).

Para os detalhes de XCom com DataFrame — backends suportados, fidelidade do payload e offload para object storage — veja [Serialização via XCom e Compatibilidade](usage/query/dataframe.md#serializacao-via-xcom-e-compatibilidade).

## Como a CI Valida a Compatibilidade

O workflow [`Compatibility Matrix`](https://github.com/1cadumagalhaes/airsql/blob/main/.github/workflows/compatibility.yml) roda a cada `push` na `main`, a cada `pull_request` para a `main`, semanalmente (`0 6 * * 1` UTC, segundas-feiras) e em `workflow_dispatch`. Ele usa `fail-fast: false` para que uma célula quebrada não esconda as outras.

Ele constrói o wheel do AirSQL e o instala em um ambiente virtual limpo e isolado (`/tmp/compat-venv`), com **zero dependências de desenvolvimento**, em 15 células da matriz:

- `minimum-py312`, `minimum-py313` — pins exatos dos limites inferiores da tabela acima.
- `current-all-py312`, `current-all-py313` — versões mais recentes resolvidas com o extra `[all]`.
- `extra-core-py312`, `extra-postgres-py312`, `extra-bigquery-py312`, `extra-dataframe-py312`, `extra-openlineage-py312`, `extra-analysis-py312`, `extra-trino-py312`, `extra-duckdb-py312`, `extra-datafusion-py312`, `extra-polars-py312`, `extra-default-py312` — uma célula por perfil de extras modulares.

O runner é o `scripts/check_compatibility.py` — autônomo, sem dependências de desenvolvimento — e verifica:

1. Versões instaladas e a guarda de incompatibilidades conhecidas.
2. Parsing das DAGs de exemplo (`docs/examples/index.md` mais uma DAG embutida que cobre `Table`, `File`, `SQLTransformationDefinition` e `inspect_static()`).
3. Todos os 17 decorators `@sql.*`.
4. Todos os 12 operadores concretos de SQL e de DataFrame.
5. Todos os 7 operadores de transferência mais `lookback_where`.
6. Sensores: `PostgresSqlSensor`, `BigQuerySqlSensor` e `BigQueryTableExistenceSensor`, nos modos síncrono e deferrable.
7. Repasse de kwargs para as classes upstream via `inspect.signature` e instanciação real contra as classes instaladas do Airflow, do Task SDK e dos provedores — incluindo `BigQueryInsertJobTrigger`, `BigQueryTableExistenceTrigger`, `BigQueryInsertJobOperator`, `BigQueryToGCSOperator`, `GCSToBigQueryOperator`, `BigQueryHook`, `GCSHook`, `PostgresHook` e `TimeDeltaTrigger`.
8. Ida e volta de DataFrame por `airflow.sdk.serde`, mais uma guarda de zero mutação em subprocesso novo.
9. Emissão de `OperatorLineage` e `SchemaDatasetFacet` do OpenLineage.
10. Fronteiras dos extras opcionais e as orientações do `MissingExtraError`.

Os resultados são emitidos em JSON estruturado e Markdown, enviados como artefatos da CI e anexados ao `$GITHUB_STEP_SUMMARY`. Toda checagem ignorada carrega um motivo de skip explícito — não existem skips silenciosos.

## Reproduzindo a Matriz Localmente

O runner não precisa de nada além do wheel e das próprias dependências:

```bash
uv build --wheel --out-dir dist
uv venv --python 3.12 /tmp/compat-venv
WHEEL=$(ls dist/*.whl)
uv pip install --python /tmp/compat-venv/bin/python "${WHEEL}[all]" "apache-airflow>=3.3.1"
/tmp/compat-venv/bin/python scripts/check_compatibility.py --profile current --label local-current
```

Troque o perfil (`minimum`, `current`, `all`, `core`, `postgres`, `bigquery`, `dataframe`, `openlineage`, `analysis`, `trino`, `duckdb`, `datafusion`, `polars`, `default`) para exercitar outra célula.

## Próximos Passos

- [Primeiros Passos](getting-started.md) — instale o AirSQL com os extras que suas DAGs usam
- [Engines Locais de Execução: DuckDB vs DataFusion](architecture/local-engines.md) — comparação empírica e guardas obrigatórios para `airsql[duckdb]`
- [Serialização via XCom e Compatibilidade](usage/query/dataframe.md#serializacao-via-xcom-e-compatibilidade) — comportamento do payload de DataFrame entre versões de Airflow e pandas
- [Notas de Versão](changelog.md) — histórico de versões e mudanças que quebram compatibilidade
