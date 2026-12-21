---
icon: lucide/arrow-up-circle
description: "Caminho completo de atualização do AirSQL 0.19 para 0.20, 0.21–0.26, 1.0.0rc1 e 1.0.0, com mudanças que quebram compatibilidade, corte para core mínimo, auditoria prévia e plano de rollback."
---

# Migração do AirSQL 0.x para 1.0

Este guia cobre a trajetória completa de atualização do AirSQL de `0.19.x` até `0.20.0`, `0.21.0–0.26.0`, `1.0.0rc1` e `1.0.0`. Todos os pisos de versão, restrições de pacotes e limites de comportamento seguem exatamente o `pyproject.toml`, a [Matriz de Compatibilidade](../compatibility.md) e o [Congelamento da API Pública](../reference/public-api-freeze.md).

## Visão Geral da Trajetória

| Faixa | Tema Principal | Mudanças Quebrantes ou Acionáveis |
| --- | --- | --- |
| **`0.19` → `0.20`** | Unificação TaskFlow no Airflow 3 e extras modulares | Decorators `@sql.*` de escrita/DDL/check retornam `XComArg`; avaliação *lazy* de callables e `sql_file` em runtime; pisos `apache-airflow>=3.3.1`, `pandas>=3.0.1` e `apache-airflow-providers-openlineage>=2.10.0`; fim da mutação privada de serde; extras modulares com padrões de compatibilidade `0.20.x`. |
| **`0.20` → `0.26`** | Linhagem, segurança, planejamento cross-engine, interoperabilidade e engines opcionais | Asset URIs canônicas `airsql://database/<conn_id>/<fq_table>`, replace PostgreSQL `reader_safe`, checkpoints/watcher no `MultiTransferOperator`, streaming Arrow BQ→PG, `@sql.export`/`@sql.load`, planner cross-engine e `EXTERNAL_QUERY` no BigQuery, CLI offline, DagRun bundles, validação em staging, cursores duráveis, interoperabilidade dbt/SQLMesh, `modes.SCD2`, checks de arquivo DataFusion e regras de qualidade, partições Airflow 3.4+, `airsql.async_metadata`, aprovações HITL opcionais e Polars opcional (`df_type='polars'`). |
| **`0.26` → `1.0.0rc1` → `1.0.0`** | Corte para core mínimo como padrão | `airsql` sem extras instala **apenas** `apache-airflow-providers-common-sql>=1.31.0`, `pydantic>=2.12.5` e `minijinja>=3.1.0`. Todos os provedores, DataFrame, OpenLineage, análise SQL, engines e Polars viram extras opcionais; extras ausentes levantam `MissingExtraError`. |

## Etapa 1: `0.19` → `0.20`

A versão `0.20.0` refatorou os decorators sobre uma definição lógica compartilhada (`SQLTransformationDefinition`) e removeu a mutação global de serde do Airflow.

### 1. Retorno dos Decorators (`XComArg` vs Operador Concreto)

- Os **decorators `@sql.*` de escrita, DDL e check** (`@sql.query`, `@sql.append`, `@sql.replace`, `@sql.truncate`, `@sql.merge`, `@sql.delete_insert`, `@sql.ddl`, `@sql.check`, `@sql.extract_and_load`, `@sql.extract_and_merge`, `@sql.export`, `@sql.load`, além de `@sql.dataframe`, `@sql.records` e `@sql.scalar`) agora retornam um **`XComArg`** do TaskFlow do Airflow.
- Qualquer código que acessava atributos do operador diretamente no retorno do decorator deve usar **`.operator`**:

```python
# Antes (0.19.x)
task = refresh_daily_report()
print(task.task_id)

# Depois (0.20+)
task = refresh_daily_report()
print(task.operator.task_id)
print(task.operator.inspect_static())
```

- **Exceção:** `@sql.load_dataframe` e `@sql.merge_dataframe` continuam retornando instâncias concretas de `DataFrameLoadOperator` e `DataFrameMergeOperator`.

### 2. Execução *Lazy* em Runtime (Sem I/O de Callable ou `sql_file` no Parse)

- O corpo das funções Python decoradas e a leitura de `sql_file` / `airsql.File` acontecem **uma vez por tentativa de task em runtime**, nunca durante o parsing da DAG.
- Não dependa de efeitos colaterais ou tratamento de exceção dentro da função decorada rodando no scheduler/DAG processor durante o parse.
- A inspeção estática (`op.definition.to_dict()`, `op.inspect_static()`) funciona offline, sem ler arquivos nem abrir conexões de banco.

### 3. Pisos de Versão e Zero Mutação de Serde

Atualize todos os componentes do Airflow — especialmente os **workers** — antes de subir o AirSQL:

- **Python:** `>= 3.12` (`3.12` e `3.13` verificados).
- **Apache Airflow:** `>= 3.3.1` (`apache-airflow-task-sdk >= 1.3.1`), que inclui serialização Parquet nativa de `pandas.DataFrame` para pandas 3.x (`airflow.sdk.serde.serializers.pandas`).
- **pandas / PyArrow:** `pandas>=3.0.1` e `pyarrow>=23.0.1`.
- **OpenLineage (quando usado):** `apache-airflow-providers-openlineage>=2.10.0`.
- **Sem mutação de registro privado:** a `0.20.0` removeu o patch em tempo de import dos registros privados de serde e de `allowed_deserialization_classes`.

### 4. Extras Modulares (Padrões de Compatibilidade em `0.20.x–0.26.x`)

A `0.20.0` introduziu extras combináveis (`postgres`, `bigquery`/`google`, `dataframe`/`pandas`, `openlineage`, `analysis`, `all`). Durante `0.20.x–0.26.x`, instalar `airsql` sem extras ainda mantém os padrões de compatibilidade `0.20.x` (`postgres`, `bigquery` e `dataframe`) para não quebrar ambientes em uma atualização menor.

## Etapa 2: `0.20` → `0.26`

As versões menores entre `0.20.0` e `0.26.0` são aditivas, com uma mudança de convenção de URI para atualizar em agendamentos baseados em strings literais.

### Asset URIs Canônicas (`0.24.0`)

`Table.get_asset_uri()`, `Table.as_asset()`, `build_asset_uri()` e todos os operadores de transferência emitem a URI canônica e independente de contexto:

```text
airsql://database/<conn_id>/<fq_table>
```

URIs legadas com prefixo de dialeto, como `airsql://postgres/<conn_id>/...` ou `airsql://bigquery/<conn_id>/...`, não são mais emitidas. Atualize DAGs downstream para usar `Table(...).as_asset()` ou `airsql://database/<conn_id>/<fq_table>`. O parser interno de URIs do OpenLineage (`_parse_asset_uri` em `src/airsql/_lineage.py`) mantém compatibilidade retroativa com URIs legadas prefixadas por dialeto. Veja [Conceitos Fundamentais](../core-concepts.md#contrato-canonico-de-asset-uri).

### Recursos Adicionados por Versão Menor

| Versão | Principais Adições |
| --- | --- |
| **`0.21.0`** | Replace PostgreSQL `reader_safe` (`method='reader_safe'` / `replace_mode='reader_safe'` / `modes.Replace(reader_safe=True)` / `LoadReaderSafeReplace`); `PostgresSqlSensor` não bloqueante; recuperação de deferral no BigQuery e deferral composto em transferências; checkpoints limitados, limites de concorrência e modo watcher opcional no `MultiTransferOperator`. |
| **`0.22.0`** | I/O com `ObjectStoragePath`; capacidades de backend e políticas de roteamento; tabelas temporárias PostgreSQL (`temporary_mode='schema' \| 'session'`, `temp_schema`) e `SchemaContract`; [`@sql.export` / `@sql.load`](../usage/query/extract-and-load.md); streaming Arrow direto BigQuery→PostgreSQL (`BigQuery Storage Read API` / rotas copy); roteamento cross-connection limitado. |
| **`0.23.0`** | Fingerprinting de planos de execução (`ApprovalToken` / `ExecutionPlanFingerprint`); extra *lazy* `airsql[analysis]` (`sqlglot>=30.40.0`); pushdown por dialeto e planner cross-engine (`airsql.planner`); CLI offline ([`airsql validate \| explain \| lineage`](../usage/cli.md)); joins cross-DB e federação BigQuery `EXTERNAL_QUERY`. |
| **`0.24.0`** | ADR de engines locais ([DuckDB vs DataFusion](../architecture/local-engines.md)); suporte a federação BigLake e AlloyDB FDW; Asset URIs canônicas e métricas de escrita em `outlet_events`; `asset_partition_key` lógico e alinhamento em `airsql.partitions` para Airflow 3.4+; linhagem de colunas através de staging; backends opcionais `airsql[trino]` e `airsql[duckdb]`; resolução de DagRun bundles (`airsql.bundles`); validação em staging pré-publicação (`airsql.staging`). |
| **`0.25.0`** | [Contrato de interoperabilidade SQLMesh](../architecture/sqlmesh-interop.md) (`airsql.sqlmesh`, `airsql_sqlmesh_contract_v1`); [consumidor de modelos dbt compilados](../architecture/dbt-interop.md) (`airsql.dbt`, `manifest.json` v10–v12); cursores incrementais duráveis (`airsql.cursors`); `modes.SCD2` declarativo (**sem decorator `@sql.scd2`** — invocado via `SQLToTableOperator(..., mode=modes.SCD2(...))` ou `backend.execute_sql_to_table(..., mode=modes.SCD2(...))`); checks de arquivo pré-carga com DataFusion (`airsql[datafusion]`, `file_sources=...`) e regras reutilizáveis `@sql.check.not_null`, `@sql.check.unique` e `@sql.check.freshness`. |
| **`0.26.0`** | I/O assíncrono limitado de metadados ([`airsql.async_metadata`](../architecture/async-metadata.md)); aprovações HITL opcionais no Airflow 3 ([`airsql.approvals`](../usage/approvals.md)); suporte opcional a Polars em `@sql.dataframe` (`df_type='polars'`, `airsql[polars]>=1.26.0`, com `guard_polars_xcom_handoff`). |

!!! note "Não existe decorator `@sql.scd2`"
    O histórico declarativo SCD Type 2 é configurado passando `modes.SCD2(...)` para `SQLToTableOperator(..., mode=modes.SCD2(...))` ou diretamente para `PostgresBackend.execute_sql_to_table(...)` / `BigQueryBackend.execute_sql_to_table(...)`. Não existe decorator `@sql.scd2`. Veja [Merge/Upsert — SCD2](../usage/query/merge.md).

## Etapa 3: `0.26` → `1.0.0rc1` → `1.0.0` (Corte para Core Mínimo)

A partir da **`1.0.0`**, `pip install airsql` ou `uv add airsql` sem extras remove os padrões de compatibilidade `0.20.x` e instala **apenas o core mínimo**:

- `apache-airflow-providers-common-sql>=1.31.0`
- `pydantic>=2.12.5`
- `minijinja>=3.1.0`

Todas as demais integrações passam a ser extras opcionais declarados no `pyproject.toml`:

| Extra | Pacotes Adicionados (Restrições Atuais) | Necessário Para |
| --- | --- | --- |
| `postgres` | `apache-airflow-providers-postgres>=6.5.4`, `psycopg[binary,pool]>=3.3.0`, `sqlalchemy>=2.0.0` *(Airflow `3.3.1+` exige `>=2.0.50`)* | Backend, sensor, transferências, SCD2 e replace `reader_safe` no PostgreSQL |
| `bigquery` *(alias: `google`)* | `apache-airflow-providers-google>=19.5.0`, `db-dtypes>=1.4.4` | Backend BigQuery/GCS, sensores, transferências e `EXTERNAL_QUERY` |
| `dataframe` *(alias: `pandas`)* | `pandas>=3.0.1`, `pyarrow>=23.0.1` | `@sql.dataframe` (`df_type='pandas'`), `DataFrameLoadOperator`, `DataFrameMergeOperator` e staging Arrow/Parquet |
| `openlineage` | `apache-airflow-providers-openlineage>=2.10.0` | Emissão opcional de facetas OpenLineage |
| `analysis` | `sqlglot>=30.40.0` | `airsql.analysis`, reescrita AST do planner cross-engine e `airsql validate \| explain \| lineage` |
| `trino` | `apache-airflow-providers-trino>=6.4.0` | `TrinoBackend` opcional |
| `duckdb` | `duckdb>=1.4.4` | `DuckDBBackend` opcional para execução local limitada |
| `datafusion` | `datafusion>=50.0.0` | `@sql.check` pré-carga em arquivos via `ObjectStoragePath` |
| `polars` | `polars>=1.26.0` | `@sql.dataframe(df_type='polars')` |
| `all` | União sem duplicatas dos 9 extras acima | Ambientes com todos os recursos |

Se uma DAG usar uma integração cujo extra não está instalado em runtime, o AirSQL levanta um `MissingExtraError` acionável (subclasse de `ImportError`) indicando o pacote ausente, o extra e o comando exato de instalação.

## Procedimento de Atualização Passo a Passo

### 1. Auditoria Prévia (Antes de Alterar Versões)

1. **Valide o ambiente host** na [Matriz de Compatibilidade](../compatibility.md):
   - Python `>= 3.12`
   - `apache-airflow >= 3.3.1` (e `>= 3.4.0` se você usar `asset_partition_key` ou `airsql.partitions`)
   - `apache-airflow-providers-standard` instalado se você usar `airsql.approvals` (HITL)
   - `apache-airflow-providers-openlineage >= 2.10.0` se você emitir facetas OpenLineage
2. **Audite imports da API pública** antes da `1.0.0`:
   - Assim que as ferramentas de congelamento da `1.0.0` forem publicadas junto com a `1.0.0rc1` (acompanhadas no [Congelamento da API Pública](../reference/public-api-freeze.md)), rode `scripts/audit_public_api.py` sobre o seu repositório de DAGs para detectar helpers privados removidos ou imports fora da superfície pública.
3. **Valide SQL estático offline** com a [CLI](../usage/cli.md):

```bash
# Verifique a versão instalada e valide SQL/definições sem tocar no banco do Airflow
airsql --version
airsql validate path/to/query.sql --schema path/to/schema.json --dialect postgres --strict
```

4. **Substitua URIs legadas em strings:** procure `airsql://postgres/` e `airsql://bigquery/` nas DAGs e troque por `Table(...).as_asset()` ou `airsql://database/<conn_id>/<fq_table>`.
5. **Ajuste acessos diretos ao operador:** troque `task.attr` por `task.operator.attr` para todos os decorators `@sql.*`, exceto `@sql.load_dataframe` e `@sql.merge_dataframe`.

### 2. Declare os Extras Explicitamente

Substitua o `airsql` simples pelos extras que o seu ambiente realmente utiliza.

Com **`uv`**:

```bash
# Substitua a dependência simples pelos extras explícitos
uv remove airsql
uv add "airsql[postgres,bigquery,dataframe]"

# Adicione recursos opcionais conforme necessário
uv add "airsql[analysis,openlineage]"
# Ou para Polars / engines locais / checks de arquivo:
uv add "airsql[polars,duckdb,datafusion]"
```

Com **`pip`**:

```bash
pip uninstall airsql
pip install "airsql[postgres,bigquery,dataframe,analysis,openlineage]"
```

### 3. Teste em Staging com `1.0.0rc1`

Instale o release candidate em staging e valide o parsing das DAGs e execuções representativas:

Com **`uv`**:

```bash
uv add "airsql[postgres,bigquery,dataframe]==1.0.0rc1"
```

Com **`pip`**:

```bash
pip install "airsql[postgres,bigquery,dataframe]==1.0.0rc1"
```

Confira em staging:

1. Zero exceções `MissingExtraError` no parsing das DAGs e na execução das tasks.
2. Zero falhas de `TypeError` no round-trip de DataFrames via `airflow.sdk.serde` entre scheduler e workers.
3. DAGs downstream disparadas por Assets reagem às URIs canônicas `airsql://database/<conn_id>/<fq_table>` (e às chaves de partição esperadas quando usar `asset_partition_key`).
4. Transferências cross-engine, substituições em staging e eventuais tasks `modes.SCD2` concluem e emitem as métricas esperadas em `outlet_events`.
5. Rode `scripts/check_compatibility.py` contra o wheel instalado se você mantém um arquivo próprio de constraints do Airflow:

```bash
python scripts/check_compatibility.py --profile current --label staging-1.0rc1
```

### 4. Promova para `1.0.0`

Fixe a versão final com os extras explícitos:

```bash
# uv
uv add "airsql[postgres,bigquery,dataframe]==1.0.0"

# pip
pip install "airsql[postgres,bigquery,dataframe]==1.0.0"
```

## Plano de Rollback

Se a validação em staging ou produção detectar uma regressão após subir para `1.0.0rc1` ou `1.0.0`, reverta com segurança sem corromper metadados do Airflow nem tabelas do warehouse:

### 1. Volte para `airsql==0.26.0` e Restaure o Lockfile

Com **`uv`**:

```bash
git checkout -- pyproject.toml uv.lock
uv sync --frozen
```

Ou fixe explicitamente:

```bash
uv add "airsql==0.26.0"
```

Com **`pip`**:

```bash
pip install "airsql==0.26.0"
```

Reconstrua e publique as imagens de worker, scheduler e DAG processor juntas para que todos os componentes rodem a mesma versão do AirSQL.

### 2. Limites Não Reversíveis (Não Faça Downgrade do Airflow)

!!! caution "Não faça downgrade do Apache Airflow abaixo dos pisos de recursos ativos"
    - **Nunca reverta o Apache Airflow abaixo de `3.3.1`** enquanto houver XComs de DataFrame do pandas 3.x no banco de metadados ou no object storage. Versões anteriores (`3.2.x–3.3.0`) não desserializam `pandas.DataFrame` (divergência com `pandas.core.frame.DataFrame`) e clusters de versões mistas não são suportados.
    - **Nunca reverta o Apache Airflow abaixo de `3.4.0`** enquanto DAGs usando `asset_partition_key` lógico ou `airsql.partitions` (`PartitionedAssetTimetable` / `CronPartitionTimetable`) estiverem publicadas. Versões anteriores não possuem `OutletEventAccessor.add_partitions` nem agendamento APDR.

### 3. Higiene de Tabelas de Staging e Cursores Antes da Nova Tentativa

Antes de reexecutar pipelines após um rollback:

1. **Tabelas órfãs de validação em staging:** procure candidatas residuais `_airsql_stg_*` (ou backups de swap `_airsql_bak_*`) deixadas por execuções com `cleanup_on_failure=False` ou encerramento abrupto (`SIGKILL`). Confirme que nenhuma tentativa ativa as utiliza e remova apenas essas relações órfãs. Nunca use `DROP ... CASCADE` em tabelas de backup.
2. **Tabelas temporárias em modo `schema`:** se uma pipeline multi-task usando `temporary_mode='schema'` falhou antes da task de limpeza, inspecione `temp_schema` (por exemplo `tmp_etl.*`) e remova tabelas de trabalho residuais antes do retry.
3. **Cursores incrementais duráveis (`airsql.cursors`):** inspecione os registros persistidos de cursor antes de repetir uma task revertida. Se uma execução gravou parcialmente no destino antes de avançar o cursor (alvo não atômico), reinicie ou reconcilie a janela afetada com um intervalo explícito de backfill.
4. **Aprovações HITL em andamento (`airsql.approvals`):** rejeite ou limpe qualquer task de aprovação pausada em `awaiting_input` antes de trocar a versão da DAG, porque o `ApprovalToken` é vinculado à identidade de atualização da execução e ao fingerprint do plano.

## Páginas Relacionadas

- [Matriz de Compatibilidade](../compatibility.md) — versões verificadas empiricamente e reproduções de incompatibilidade
- [Primeiros Passos](../getting-started.md) — comandos de instalação dos extras
- [Migração do `astro-sdk`](astro-sdk.md) — guia de mapeamento para pipelines do Astronomer Astro SDK
- [Guia de Serialização via XCom e Armazenamento](../guides/xcom-storage.md) — padrões para DataFrame, Polars e referências Parquet
- [Congelamento da API Pública](../reference/public-api-freeze.md) — superfície pública da `1.0.0` e contrato de depreciação
- [Notas de Versão](../changelog.md) — histórico detalhado de alterações
