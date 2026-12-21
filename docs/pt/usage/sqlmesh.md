---
icon: lucide/workflow
description: "Exporte modelos SQLMesh em um ambiente de CI isolado e execute-os como tasks nativas do AirSQL no Airflow 3 com fixação de DAG bundle e relações sqlmesh_managed somente leitura (#90)."
---

# Interoperabilidade com o SQLMesh

Execute modelos SQL compilados do SQLMesh nativamente dentro do Apache Airflow 3 usando o AirSQL, sem instalar `sqlmesh` nem `dbt` no scheduler ou nos workers do Airflow.

## Visão Geral da Arquitetura em Dois Ambientes

Como `sqlmesh 0.237.0` fixa `sqlglot~=30.8.0` enquanto `airsql[analysis]` exige `sqlglot>=30.40.0` (veja o [Contrato de Interoperabilidade com o SQLMesh](../architecture/sqlmesh-interop.md)), o AirSQL divide a interoperabilidade com o SQLMesh em dois ambientes estritamente desacoplados:

| Estágio | Ambiente | Pacotes Instalados | Responsabilidade |
| --- | --- | --- | --- |
| **Build / Exportação na CI** | Venv efêmero isolado ou lockfile separado | `airsql` + `sqlmesh==0.237.0` (`sqlglot~=30.8.0`) | Carrega o projeto SQLMesh, renderiza o SQL, verifica as regras do contrato e grava `sqlmesh_contract.json` + `rendered/*.sql` com digests SHA-256. |
| **Scheduler e Workers do Airflow** | Runtime limpo do AirSQL | `airsql 0.24.0` + `apache-airflow>=3.3.1` (**zero `sqlmesh`**, **zero `dbt`**, `sqlglot>=30.40.0` opcional para `[analysis]`) | Faz o parsing da DAG a partir dos metadados do contrato, verifica versão do bundle + TTL + SHA-256 + limites de intervalo e executa SQL puro `SELECT`/`WITH` via `SQLMeshModelOperator` (`SQLReplaceOperator`). |

## Passo 1 — Exportar em Ambiente de CI Isolado

Nunca adicione `sqlmesh` à imagem dos workers do Airflow nem ao `pyproject.toml` principal. Mantenha a exportação do SQLMesh em um lockfile separado ou execute-a de forma efêmera com `uv run --no-project --with "sqlmesh==0.237.0"`.

### Workflow do GitHub Actions

```yaml
name: Export SQLMesh Contract

on:
  push:
    branches: [main]
    paths:
      - "sqlmesh_project/**"

jobs:
  export-contract:
    runs-on: ubuntu-latest
    steps:
      - uses: actions/checkout@v4
      - uses: astral-sh/setup-uv@v6

      - name: Export versioned AirSQL SQLMesh contract
        run: >
          uv run --no-project
          --with "airsql==0.24.0"
          --with "sqlmesh==0.237.0"
          python -m airsql.sqlmesh.exporter
          --project sqlmesh_project
          --output dags/bundles/sqlmesh_analytics
          --environment prod
          --gateway postgres_analytics
          --airflow-conn-id pg_analytics
          --bundle-name sqlmesh_analytics
          --bundle-version "${{ github.sha }}"
          --git-sha "${{ github.sha }}"
          --readonly-managed analytics.customer_segments
          --max-age-seconds 604800

      - uses: actions/upload-artifact@v4
        with:
          name: sqlmesh-contract-bundle
          path: dags/bundles/sqlmesh_analytics/
```

> **Nota sobre lockfile separado:** Se o seu pipeline de CI fixa dependências em vez de usar `--with` efêmero, mantenha um lockfile dedicado (por exemplo, `ci/sqlmesh-export/uv.lock`) isolado do `uv.lock` de runtime do Airflow para que `sqlglot~=30.8.0` nunca conflite com `sqlglot>=30.40.0`.

### Referência da CLI do Exporter (`python -m airsql.sqlmesh.exporter`)

| Flag | Padrão | Descrição |
| --- | --- | --- |
| `--project <path>` | *(obrigatório)* | Caminho para o diretório do projeto SQLMesh. |
| `--output <dir>` | *(obrigatório)* | Diretório de saída para `sqlmesh_contract.json` e `rendered/*.sql`. |
| `--environment <name>` | `prod` | Ambiente de destino registrado no contrato. |
| `--gateway <name>` | `None` | Sobrescrita do nome do gateway SQLMesh. |
| `--airflow-conn-id <id>` | `None` | `conn_id` padrão do Airflow armazenado em `environment.airflow_conn_id`. |
| `--bundle-name <name>` | `None` | Nome do Airflow DAG Bundle (`#67`). |
| `--bundle-version <ver>` | `None` | Versão fixada do Airflow DAG Bundle (`#67`). |
| `--git-sha <sha>` | `None` | SHA do commit Git de origem registrado em `source_metadata`. |
| `--model <name>` | `[]` | Seletor de modelo repetível (o padrão seleciona todos os modelos do contexto). |
| `--readonly-managed <name>` | `[]` | Relação gerenciada pelo SQLMesh repetível, exposta estritamente como `read_only`. |
| `--max-age-seconds <int>` | `None` | TTL de atualidade do artefato imposto por loaders e operadores. |
| `--inline-sql` | `false` | Embute `rendered_sql` inline dentro do contrato JSON. |
| `--no-write-sql-files` | `false` | Pula a gravação dos arquivos `rendered/*.sql` (implica SQL inline). |
| `--contract-filename <name>` | `sqlmesh_contract.json` | Nome simples de arquivo (sem separadores de caminho) para o arquivo JSON de saída. |
| `--migrated-from-dbt` | `false` | Marca `source_metadata.migrated_from_dbt = true`. |
| `--dbt-project-name <name>` | `None` | Nome do projeto dbt original quando migrado a partir do dbt. |

### API Python do Exporter

Para scripts de build personalizados dentro do ambiente isolado do SQLMesh, chame `export_sqlmesh_project` (carrega o caminho de um projeto de forma preguiçosa) ou `export_sqlmesh_context` (recebe um `sqlmesh.core.context.Context` já instanciado):

```python
from airsql.sqlmesh import SQLMeshExportOptions, export_sqlmesh_project

exported = export_sqlmesh_project(
    'sqlmesh_project',
    'dags/bundles/sqlmesh_analytics',
    options=SQLMeshExportOptions(
        environment='prod',
        gateway='postgres_analytics',
        airflow_conn_id='pg_analytics',
        bundle_name='sqlmesh_analytics',
        bundle_version='2026.01.15-rev1',
        readonly_managed_relations=('analytics.customer_segments',),
        max_age_seconds=604_800,
        migrated_from_dbt=True,
        dbt_project_name='commerce_dbt',
    ),
)
print(exported.contract_path, exported.contract_sha256)
```

## Passo 2 — Executar em DAGs do Airflow 3

Na sua DAG do Airflow, chame `build_sqlmesh_tasks` passando o caminho do contrato exportado. O AirSQL constrói um `SQLMeshModelOperator` (subclasse de `SQLReplaceOperator`) por modelo `airsql_owned`, conecta as dependências upstream em ordem topológica, mapeia gateways para IDs de conexão do Airflow e registra `Asset` URIs canônicas (`airsql://database/<conn_id>/<fq_table>`).

Veja [`examples/sqlmesh_compiled_models_dag.py`](https://github.com/1cadumagalhaes/airsql/blob/main/examples/sqlmesh_compiled_models_dag.py) para o exemplo executável completo:

```python
from datetime import UTC, datetime
from pathlib import Path

from airflow.sdk import DAG, TaskGroup

from airsql.sqlmesh import SQLMeshBuildOptions, build_sqlmesh_tasks

CONTRACT_PATH = Path(__file__).with_name('sqlmesh_contract.json')

with (
    DAG(
        dag_id='sqlmesh_compiled_models_prod',
        start_date=datetime(2026, 1, 1, tzinfo=UTC),
        schedule='@daily',
        catchup=False,
        tags=['airsql', 'sqlmesh'],
    ) as dag,
    TaskGroup(group_id='sqlmesh_models') as sqlmesh_group,
):
    graph = build_sqlmesh_tasks(
        CONTRACT_PATH,
        gateway_connections={'postgres_analytics': 'pg_analytics'},
        dag=dag,
        task_group=sqlmesh_group,
        options=SQLMeshBuildOptions(
            require_bundle_version=True,
            expected_bundle_version='2026.01.15-rev1',
            max_artifact_age_seconds=604_800,
            operator_kwargs={'retries': 2},
        ),
    )
```

### Comportamentos Principais em Runtime

- **Mapeamento de gateways (`gateway_connections`):** Resolve o `gateway` de cada modelo ou relação via `gateway_connections[gateway]`, recorrendo a `environment.airflow_conn_id` ou `SQLMeshBuildOptions.default_conn_id`.
- **Assets canônicos (`SQLMeshTaskGraph`):** `build_sqlmesh_tasks` expõe `model_assets`, `source_assets` e `managed_readonly_assets` (junto com `model_tables`, `source_tables` e `managed_readonly_tables`), cada um usando `airsql://database/<conn_id>/<fq_table>` como sua `Asset` URI do Airflow para agendamento orientado a dados e compatibilidade com OpenLineage.
- **Relações `sqlmesh_managed` somente leitura:** Relações marcadas como `sqlmesh_managed` são anexadas estritamente como entradas somente leitura (`source_table` / inlets) e nunca podem ser definidas como destino de saída de um modelo.
- **Pareamento com Airflow DAG Bundle (`#67`):** Definir `require_bundle_version=True` e `expected_bundle_version` impõe a correspondência dos metadados `bundle_version` durante o parsing da DAG, além de recarregar e reverificar o contrato a partir do `ActiveBundle` ativo no worker antes da execução da task.
- **Retentativas independentes por modelo:** Passar `operator_kwargs={'retries': 2}` (ou personalizar tasks individuais em `graph.tasks[model_name]`) dá a cada task de modelo SQL retentativas nativas do Airflow Task SDK, timeouts e isolamento de falhas sem reexecutar modelos upstream.

## Passo 3 — Guia Prático de Migração dbt → SQLMesh → AirSQL e Checklist de Paridade

Use a fixture em `tests/fixtures/sqlmesh_project/` como um modelo concreto para migrar modelos dbt por meio do SQLMesh para o AirSQL:

1. **Inventarie os modelos dbt (`dbt_origin/`):** Identifique modelos que usam `{{ config(materialized='table') }}`, `{{ source(...) }}`, `{{ ref(...) }}` e `{{ var(...) }}` (por exemplo, `dbt_origin/stg_orders.sql` e `dbt_origin/daily_customer_revenue.sql`).
2. **Converta para modelos `FULL` do SQLMesh (`models/`):**
   - Substitua `{{ source(...) }}` e `{{ ref(...) }}` por referências explícitas a tabelas (`raw.orders`, `analytics.stg_orders`).
   - Substitua `{{ var("start_ts") }}` / `{{ var("end_ts") }}` / `{{ var("start_ds") }}` / `{{ var("end_ds_inclusive") }}` por `@start_ts`, `@end_ts`, `@start_ds` e `@end_ds` do SQLMesh.
   - Defina `kind FULL`, `dialect`, `cron` e `start` no cabeçalho `MODEL (...)`.
3. **Classifique relações que permanecem no SQLMesh:** Quaisquer modelos upstream incrementais, SCD Type 2 ou Python que continuem materializados pelo SQLMesh (como `analytics.customer_segments`) são passados via `--readonly-managed` para que o AirSQL os trate estritamente como entradas `read_only`.
4. **Exporte e valide na CI (`exported/`):** Execute `python -m airsql.sqlmesh.exporter --migrated-from-dbt --dbt-project-name <name>` para gerar `sqlmesh_contract.json` e `rendered/*.sql` (convertendo as datas sentinela de volta para os parâmetros de intervalo verificados do AirSQL `{{ start_ts }}`, `{{ end_ts }}`, `{{ start_ds }}` e `{{ end_ds_inclusive }}`), e valide a paridade de saída contra fixtures golden como `exported/reference_expected_output.json`.
5. **Faça deploy no Airflow 3:** Conecte `build_sqlmesh_tasks` dentro da sua DAG com a fixação de bundle habilitada.

### Checklist de Paridade na Migração

| Componente / Capacidade | Permanece no SQLMesh | Migra para o AirSQL | Observações |
| --- | --- | --- | --- |
| Modelos SQL `FULL` (`SELECT` / `WITH`) | Exportados em tempo de build na CI | **Sim** (`SQLMeshModelOperator`) | Substituídos atomicamente via `SQLReplaceOperator` com verificação SHA-256. |
| Agendamento, retentativas, backfills, SLAs | **Não** | **Sim** (DAG do Airflow 3 + TaskGroup) | Controlados pelo intervalo semiaberto do Airflow `[data_interval_start, data_interval_end)`. |
| Modelos Incrementais / SCD Type 2 / Managed / Python | **Sim** | Expostos como `sqlmesh_managed` (`read_only`) | Nunca mutados pelo AirSQL; consumidos estritamente como entradas somente leitura. |
| Estado interno do SQLMesh (`sqlmesh.*`, `sqlmesh__*`) | **Sim** | **Estritamente proibido** | O AirSQL rejeita qualquer alvo ou instrução que toque tabelas de estado do SQLMesh. |
| Auditorias de modelo (`audits=[...]`) | **Não** | **Sim** (`@sql.check`) | Adicione tasks `@sql.check` downstream no AirSQL para gates de qualidade de dados. |
| `pre_statements` / `post_statements` | **Não** | **Sim** (`@sql.ddl` / tasks separadas) | O SQL do modelo deve ser uma única instrução `SELECT` ou `WITH` somente leitura. |

## Solução de Problemas para Erros Fail-Closed

| Classe de Erro | Causa | Correção Exata |
| --- | --- | --- |
| `SQLMeshExporterUnavailableError` | Executou `export_sqlmesh_project` em um ambiente sem o `sqlmesh` instalado. | Execute em um venv isolado de CI: `uv run --no-project --with "sqlmesh==0.237.0" python -m airsql.sqlmesh.exporter ...`. |
| `SQLMeshUnsupportedFeatureError` (`unsupported_model_kind`, `unsupported_language`, `unsupported_audit`, `unsupported_macro`, `unsupported_statement`, `unsupported_hook_statements`, `unsupported_python_env`, `unsupported_dialect`, `unsupported_interval_semantics`, `unsupported_ownership`) | O modelo exportado usa um tipo não suportado (`INCREMENTAL_*`, `SCD_TYPE_2*`, `VIEW`, `SEED`, etc.), linguagem Python, auditorias, macros Jinja/SQLMesh/dbt não renderizadas, DDL/DML, hooks pré/pós, `python_env`, dialeto não suportado, unidade/parâmetros de intervalo inválidos ou propriedade de agendamento/backfill no SQLMesh. | Verifique o prefixo `[feature_code]` e a dica `Remediation:` na mensagem da exceção; converta para um modelo SQL `FULL` puro ou mantenha no SQLMesh como uma relação `--readonly-managed`. |
| `SQLMeshOwnershipViolationError` | `allow_sqlmesh_state_mutation=True`, `publication != 'airsql_owned'`, `physical_naming='sqlmesh_versioned'`, alvo colide com `sqlmesh.*`, `sqlmesh__*` ou uma tabela `sqlmesh_managed`, ou houve desvio do alvo ao recarregar o bundle. | Garanta `allow_sqlmesh_state_mutation=false`, use alvos físicos `airsql_owned` não versionados e mantenha relações `sqlmesh_managed` somente leitura. |
| `SQLMeshBundleMismatchError` | `require_bundle_version=True` sem `bundle_version`, `ActiveBundle` ativo sem versão, ou versão do contrato/bundle ativo diferente de `expected_bundle_version`. | Reexporte o contrato com `--bundle-version` correspondendo à versão do Airflow DAG bundle implantada. |
| `SQLMeshStaleArtifactError` | `expires_at` do contrato já passou, a idade excede `max_age_seconds` / `max_artifact_age_seconds`, ou `generated_at` está mais de `300s` no futuro. | Execute novamente o exporter na CI para emitir um artefato de contrato atualizado ou ajuste `max_artifact_age_seconds` intencionalmente. |
| `SQLMeshIntervalBoundaryError` | `data_interval_start` ou `data_interval_end` ausente/ingênuo, `start >= end`, limites fora de `start_date`/`end_date` do modelo, ou timestamp desalinhado com a `unit` (`hour`/`day`/`month`). | Alinhe `schedule`, `start_date` e `end_date` da DAG do Airflow à unidade de intervalo UTC do modelo. |
| `SQLMeshContractError` | JSON de contrato malformado, divergência de SHA-256, divergência entre SQL inline e arquivo, dependências de modelo cíclicas/ausentes, conexão de gateway ausente ou chaves proibidas em `operator_kwargs`. | Reexporte sem editar manualmente `rendered/*.sql` ou os digests, forneça os `gateway_connections` ausentes e remova chaves reservadas (`sql`, `output_table`, `task_id`, `dag`, etc.) de `operator_kwargs`. |
| `BundlePathTraversalError` | `rendered_sql_path` ou `base_dir` usa `..`, caminho absoluto ou escapa da raiz do Airflow DAG bundle ativo. | Mantenha `rendered_sql_path` relativo dentro do diretório do bundle de contrato exportado. |

## Veja Também

- [Contrato de Interoperabilidade com o SQLMesh](../architecture/sqlmesh-interop.md) — Especificação do schema, matriz de propriedade, semântica de intervalos e tabela completa de paridade fail-closed
- [Exemplos](../examples/index.md) — Resumo da DAG do Airflow 3 com modelos compilados do SQLMesh
- [Matriz de Compatibilidade](../compatibility.md) — Versões suportadas de Python, Airflow e fronteiras de dependências
