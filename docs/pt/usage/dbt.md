---
icon: lucide/workflow
description: "Execute modelos table e view compilados do dbt como tasks nativas do AirSQL no Airflow 3 com verificação de bundle por DagRun, retentativas independentes e posicionamento cross-engine via planner."
---

# Modelos Compilados do dbt

`airsql.dbt` é um consumidor opcional de artefatos compilados que transforma modelos dbt compilados pelo CI (`target/manifest.json` e `target/compiled/**`) em operadores nativos do AirSQL para Apache Airflow 3 (`DbtTableModelOperator` e `DbtViewModelOperator`).

## Visão Geral e Instalação

O AirSQL integra com o dbt sem executar `dbt-core` ou `astronomer-cosmos` dentro do Airflow:

- **Zero dependência de `dbt` ou `cosmos` nos workers:** os workers do Airflow precisam apenas de `airsql` e do provider SQL de destino (`postgres`, `bigquery`, `duckdb` ou `trino`).
- **Zero I/O de warehouse ou subprocesso em parse-time:** `load_dbt_project` e `build_dbt_tasks` leem apenas arquivos JSON e `.sql` estáticos do disco e constroem `Table(..., db_type=dialect)` explicitamente, sem chamadas a `BaseHook.get_connection` nem subprocessos durante o parsing da DAG.
- **Escopo suportado:** versões `v10`, `v11` e `v12` do schema `manifest.json`; modelos SQL (`language == 'sql'`) materializados como `table` ou `view`; adapters `postgres` (`postgresql`), `bigquery`, `duckdb` e `trino`.

Modelos no mesmo motor funcionam com a instalação base do `airsql` (mais o extra do warehouse de destino, caso ainda não esteja instalado). O posicionamento cross-engine (`DbtCrossEngineModelConfig` / `plan_dbt_cross_engine_model`) usa o `airsql.planner`, que exige o extra opcional `analysis` (`sqlglot>=30.40.0`) carregado de forma preguiçosa em tempo de planejamento ou execução:

```bash
uv add "airsql[analysis]"
# ou
pip install "airsql[analysis]"
```

## Compilação no CI e Empacotamento de Bundle da DAG

Execute `dbt compile` uma única vez no CI e empacote os artefatos compilados dentro de um DAG bundle versionado do Airflow junto de um `bundle_manifest.json` opcional da `#67`:

```bash
dbt compile --project-dir dbt_project --profiles-dir ci/profiles
```

Inclua estes artefatos no diretório do bundle versionado:

```text
bundle/
├── bundle_manifest.json
└── target/
    ├── manifest.json
    └── compiled/
        └── airsql_shop/
            └── models/
                ├── staging/
                │   └── stg_orders.sql
                └── marts/
                    └── fct_customer_orders.sql
```

O `bundle_manifest.json` opcional da `#67` fixa a versão ativa do bundle e os digests SHA-256 por arquivo, seguindo exatamente o schema de `tests/fixtures/dbt_project/bundle_manifest.json`:

```json
{
  "bundle_name": "airsql_shop",
  "bundle_version": "v1.0.0",
  "artifacts": {
    "target/manifest.json": {
      "sha256": "5913f229bb1acc408e995f3f2093b24ebdd54c76ccdab291321b4f1e1a130884"
    },
    "target/compiled/airsql_shop/models/staging/stg_orders.sql": {
      "sha256": "08ff13343675ea60183b36fe385240210e142ebea9d6bfb7d0df73be642cc8cc"
    },
    "target/compiled/airsql_shop/models/marts/fct_customer_orders.sql": {
      "sha256": "7b619b1c4208835c496f674e4388658c8c6d55691c2c8c2aa4dc006de7aea667"
    }
  }
}
```

## Início Rápido: DAG de Dois Modelos no Mesmo Motor

O exemplo abaixo segue `examples/dbt_compiled_models_dag.py`: ele carrega um projeto dbt compilado (`stg_orders` como `view` a montante de `fct_customer_orders` como `table`), constrói um `DbtTaskGraph`, conecta `stg_orders >> fct_customer_orders` e expõe Assets canônicos do Airflow 3 (`airsql://database/<conn_id>/<fq_table>`):

```python
from datetime import UTC, datetime
from pathlib import Path

from airflow.sdk import DAG

from airsql.dbt import (
    DbtBuildConfig,
    DbtTaskGraph,
    build_dbt_tasks,
    load_dbt_project,
)

DBT_PROJECT_ROOT = Path('/opt/airflow/dags/bundles/airsql_shop')

# Carregamento explícito opcional quando você quiser inspecionar o grafo validado antes de criar tasks.
loaded_project = load_dbt_project(DBT_PROJECT_ROOT)

with DAG(
    dag_id='dbt_compiled_models_example',
    start_date=datetime(2026, 1, 1, tzinfo=UTC),
    schedule='@daily',
    catchup=False,
    tags=['airsql', 'dbt', 'example'],
) as dbt_compiled_models_dag:
    dbt_task_graph: DbtTaskGraph = build_dbt_tasks(
        loaded_project,
        config=DbtBuildConfig(
            conn_id='pg_analytics',
            verify_artifacts_at_runtime=True,
        ),
        dag=dbt_compiled_models_dag,
    )

# Inspecione IDs determinísticos, ordem topológica e Asset URIs canônicas:
# - task_id_strategy='unique_id' (padrão) -> 'model.airsql_shop.stg_orders', 'model.airsql_shop.fct_customer_orders'
# - stg_orders view >> fct_customer_orders table conectados em dbt_task_graph.edges
stg_task = dbt_task_graph.task('model.airsql_shop.stg_orders')
fct_task = dbt_task_graph.task('model.airsql_shop.fct_customer_orders')
assert stg_task.asset_uri == 'airsql://database/pg_analytics/analytics.stg_orders'
assert (
    fct_task.asset_uri == 'airsql://database/pg_analytics/analytics.fct_customer_orders'
)
assert stg_task.asset_uri in fct_task.inlet_uris
```

Você também pode passar `DBT_PROJECT_ROOT` diretamente como `str` ou `Path` para `build_dbt_tasks(..., load_options=...)` e, se preferir, usar `task_id_strategy='model_name'` (com `task_id_prefix` opcional) quando os nomes dos modelos forem únicos no grafo selecionado.

## Mapeamento de Materialização, Retry e Serialização

Os arquivos SQL compilados do dbt contêm consultas `SELECT` (ou `WITH` / `VALUES`). `build_dbt_tasks` mapeia cada materialização suportada diretamente para um operador nativo do AirSQL sem alterar a lógica da consulta original:

| `materialized` no dbt | Operador AirSQL Gerado | Classe Base e Modo | SQL Passado ao Operador |
| --- | --- | --- | --- |
| `table` | `DbtTableModelOperator` | `SQLReplaceOperator` com `modes.Replace` (ou `config.replace_mode`) | Texto `SELECT` compilado intacto (ou execução planejada cross-engine quando configurada) |
| `view` | `DbtViewModelOperator` | `SQLToTableOperator` com `modes.ExecuteDDL()` | `build_view_ddl(compiled_sql, target_table, dialect=dialect)` (`CREATE OR REPLACE VIEW <alvo_com_aspas> AS\n<compiled_sql>`) |

- **Retry independente por modelo:** cada modelo dbt vira uma task própria no Airflow (`DbtViewModelOperator` ou `DbtTableModelOperator`). Se `stg_orders` concluir com sucesso e `fct_customer_orders` falhar, retentar `fct_customer_orders` reverifica os artefatos daquela task e reexecuta apenas `fct_customer_orders`, sem rodar `stg_orders` novamente.
- **`DagSerialization` no Airflow 3:** tanto `DbtTableModelOperator` quanto `DbtViewModelOperator` sobrescrevem `get_serialized_fields()` retornando `super().get_serialized_fields() | _DBT_SERIALIZED_FIELDS`, preservando todos os 12 atributos `dbt_*` de integridade entre a serialização no scheduler e a desserialização no worker:
  - `dbt_unique_id`, `dbt_materialized`, `dbt_project_root`, `dbt_manifest_path`, `dbt_compiled_path`, `dbt_manifest_sha256`, `dbt_compiled_sha256`, `dbt_expected_bundle_version`, `dbt_bundle_manifest`, `dbt_require_bundle_manifest_version`, `dbt_max_artifact_age_seconds` e `dbt_verify_artifacts_at_runtime`.
  - Observe que `BaseSerialization._is_excluded` no Airflow 3 omite atributos fora do construtor cujo valor seja `None` (campos opcionais não definidos, como `dbt_expected_bundle_version=None`, são omitidos normalmente, enquanto todos os campos preenchidos e booleanos são preservados).

## Frescor, Integridade e Verificação de Bundle `#67`

Use `DbtArtifactLoadOptions` (no carregamento/parsing) e `DbtBuildConfig` (propagado nos metadados serializados do operador para o runtime da task) para exigir alinhamento de bundle, digests SHA-256 e frescor dos artefatos:

| Opção | Onde é Definida | Padrão | Comportamento |
| --- | --- | --- | --- |
| `bundle` | `DbtArtifactLoadOptions` | `None` | Objeto ou contexto de bundle ativo usado com `resolve_active_bundle` (`#67`). |
| `bundle_manifest_path` | `DbtArtifactLoadOptions`, `DbtBuildConfig` | `None` | Caminho (relativo à raiz do bundle ativo) para o `bundle_manifest.json` da `#67` com entradas SHA-256 por artefato. |
| `expected_bundle_version` | `DbtArtifactLoadOptions`, `DbtBuildConfig` | `None` | Fixa a versão esperada do bundle; falha em modo fechado se o bundle ativo, `bundle_manifest.json` ou manifesto dbt divergir (ou tiver versão `None`). |
| `require_bundle_manifest_version` | `DbtArtifactLoadOptions`, `DbtBuildConfig` | `False` | Exige que `bundle_manifest.json` declare uma `bundle_version` não vazia e correspondente. |
| `require_bundle_manifest_entries` | `DbtArtifactLoadOptions` | `False` | Exige que `target/manifest.json` e cada `compiled_path` constem em `bundle_manifest.json` com um `sha256` válido. |
| `expected_manifest_sha256` | `DbtArtifactLoadOptions` | `None` | Fixa o digest SHA-256 exato (64 caracteres hexadecimais) de `target/manifest.json`. |
| `expected_invocation_id` | `DbtArtifactLoadOptions` | `None` | Fixa `metadata.invocation_id` em `target/manifest.json` ao UUID de uma execução específica do CI. |
| `max_artifact_age_seconds` | `DbtArtifactLoadOptions`, `DbtBuildConfig` | `None` | Rejeita `metadata.generated_at` ausente/inválido, artefatos mais antigos que o limite e timestamps com mais de `60.0` segundos no futuro. |
| `verify_source_checksums` | `DbtArtifactLoadOptions` | `'if_present'` | `'if_present'` valida o SHA-256 de `original_file_path` quando metadado e `.sql` bruto existem; `'always'` exige ambos; `'never'` ignora checksums de origem. |
| `require_compiled_files` | `DbtArtifactLoadOptions` | `True` | Exige o arquivo `compiled_path` de cada modelo em disco e valida se o SQL normalizado é igual a `manifest.compiled_code`. |
| `verify_artifacts_at_runtime` | `DbtBuildConfig` | `True` | Quando `True`, `DbtTableModelOperator.execute` e `DbtViewModelOperator.execute` chamam `verify_dbt_runtime_artifacts` antes de `super().execute(context)`. |

Durante a execução da task, ambos os operadores executam `_verify_operator_artifacts(self, context)` -> `verify_dbt_runtime_artifacts(spec, context=context)` **antes** de chamar `super().execute(context)`. Se a versão do bundle ativo no worker, `bundle_manifest.json`, digest de `manifest.json`, digest do `.sql` compilado ou `max_artifact_age_seconds` divergir do parse-time, a task falha de forma fechada antes de rodar qualquer SQL.

## Posicionamento Cross-Engine via `airsql.planner`

Quando um modelo dbt `table` faz join entre fontes de conexões ou motores distintos, configure `DbtCrossEngineModelConfig` para que o `airsql.planner` planeje posicionamento e movimentação a partir da AST SQL — **nunca** por regex ou substituição de strings em `compiled_sql`.

Indexe `SOURCE_SCHEMAS` (e opcionalmente `source_stats`) pelos `unique_id`s de fonte do dbt; o `airsql.dbt` remapeia automaticamente cada `unique_id` para sua `sql_relation_key` sem aspas compatível com a AST do SQL compilado e falha em modo fechado se houver colisão de chaves:

```python
from pathlib import Path

from airsql import Table
from airsql.dbt import (
    DbtBuildConfig,
    DbtCrossEngineModelConfig,
    build_dbt_tasks,
    load_dbt_project,
    plan_dbt_cross_engine_model,
)
from airsql.planner import (
    ConnectorCapabilities,
    EngineKind,
    FederationMapping,
    FederationMechanism,
    FederationSourceType,
    MovementMode,
    PlannerPolicy,
    StagingRoute,
)

DBT_CROSS_ENGINE_ROOT = Path('/opt/airflow/dags/bundles/cross_engine')
CROSS_ENGINE_MODEL_ID = 'model.airsql_cross.fct_customer_revenue'

PG_CUSTOMERS = Table(
    conn_id='pg_crm', table_name='public.customers', db_type='postgres'
)
BQ_ORDERS = Table(
    conn_id='bq_analytics',
    table_name='analytics.orders',
    project='example-analytics',
    location='us-central1',
    db_type='bigquery',
)
BQ_CUSTOMER_REVENUE = Table(
    conn_id='bq_analytics',
    table_name='analytics.fct_customer_revenue',
    project='example-analytics',
    location='us-central1',
    db_type='bigquery',
)

PG_CAPS = ConnectorCapabilities(
    conn_id='pg_crm', engine=EngineKind.POSTGRES, region='us-central1'
)
BQ_CAPS = ConnectorCapabilities(
    conn_id='bq_analytics', engine=EngineKind.BIGQUERY, region='us-central1'
)

SOURCE_SCHEMAS = {
    'source.airsql_cross.crm.customers': {
        'customer_id': 'bigint',
        'segment': 'text',
        'country': 'text',
        'email': 'text',
        'phone': 'text',
        'internal_notes': 'text',
    },
    'source.airsql_cross.analytics.orders': {
        'order_id': 'INT64',
        'customer_id': 'INT64',
        'status': 'STRING',
        'amount_usd': 'NUMERIC',
        'shipping_address': 'STRING',
        'promo_code': 'STRING',
    },
}

# Opção 1 (#62): Movimentação com staging no GCS
STAGING_ROUTE = StagingRoute(
    bucket='example-airsql-staging',
    scheme='gs',
    region='us-central1',
    formats=('parquet',),
    conn_id='bq_analytics',
)
STAGED_POLICY = PlannerPolicy(
    movement=MovementMode.ALLOW,
    allow_federation=False,
    allow_staging=True,
    allow_cross_region=False,
    require_same_region_staging=True,
    max_staged_rows=500_000,
    max_staged_bytes=256 * 1024 * 1024,
)

# Opção 2 (#63): Federação Cloud SQL via EXTERNAL_QUERY (zero staging físico no GCS)
CLOUD_SQL_FEDERATION = FederationMapping(
    source_conn_id='pg_crm',
    target_conn_id='bq_analytics',
    federation_conn_id='projects/example-analytics/locations/us-central1/connections/cloudsql-crm',
    mechanism=FederationMechanism.BIGQUERY_EXTERNAL_QUERY,
    region='us-central1',
    approved=True,
    read_only=True,
    source_type=FederationSourceType.CLOUD_SQL_POSTGRES,
)
FEDERATED_POLICY = PlannerPolicy(
    movement=MovementMode.FEDERATED_ONLY,
    allow_federation=True,
    allow_staging=False,
    allow_cross_region=False,
)


def make_config(policy, *, staging_routes=(), federation_mappings=()):
    return DbtBuildConfig(
        conn_id='bq_analytics',
        project='example-analytics',
        location='us-central1',
        cross_engine_models={
            CROSS_ENGINE_MODEL_ID: DbtCrossEngineModelConfig(
                execution_engine=BQ_CAPS,
                source_bindings={
                    'source.airsql_cross.crm.customers': PG_CUSTOMERS,
                    'source.airsql_cross.analytics.orders': BQ_ORDERS,
                },
                destination=BQ_CUSTOMER_REVENUE,
                authored_dialect='bigquery',
                execution_dialect='bigquery',
                planner_policy=policy,
                source_schemas=SOURCE_SCHEMAS,
                endpoint_capabilities={'pg_crm': PG_CAPS, 'bq_analytics': BQ_CAPS},
                staging_routes=staging_routes,
                federation_mappings=federation_mappings,
            ),
        },
    )


loaded = load_dbt_project(DBT_CROSS_ENGINE_ROOT)
staged_cfg = make_config(STAGED_POLICY, staging_routes=(STAGING_ROUTE,))
federated_cfg = make_config(
    FEDERATED_POLICY, federation_mappings=(CLOUD_SQL_FEDERATION,)
)

# Inspeção offline de SQLExecutionPlan para os dois caminhos:
staged_plan = plan_dbt_cross_engine_model(
    loaded, CROSS_ENGINE_MODEL_ID, config=staged_cfg
)
federated_plan = plan_dbt_cross_engine_model(
    loaded, CROSS_ENGINE_MODEL_ID, config=federated_cfg
)

# Ou explique diretamente a partir do DbtTableModelOperator construído:
graph = build_dbt_tasks(loaded, config=staged_cfg)
op = graph.task(CROSS_ENGINE_MODEL_ID).operator
print(op.explain().explain())
print(federated_plan.explain())
```

> [!IMPORTANT]
> O suporte cross-engine vale estritamente para modelos `table`. Informar um modelo `view` em `cross_engine_models` ou omitir `DbtCrossEngineModelConfig` quando o `target_conn_id` de um modelo difere do `Table.conn_id` de algum upstream falha em modo fechado com `UnsupportedDbtFeatureError`.

## Validação Fail-Closed e Exceções

Todas as exceções de interoperabilidade com dbt herdam de `DbtInteropError`:

| Exceção | Herda de | Condição de Disparo |
| --- | --- | --- |
| `UnsupportedDbtArtifactVersionError` | `DbtInteropError`, `ValueError` | URI `metadata.dbt_schema_version` ausente, não string, malformada, `<v10` ou `>v12`. |
| `UnsupportedDbtFeatureError` | `DbtInteropError`, `ValueError` | Dialeto de adapter não suportado, materializações `incremental`/`ephemeral`/`materialized_view`/customizadas, modelos `seed`/`snapshot`/`analysis`/Python, hooks, macros proibidas ou não aprovadas, nós `test`/`operation` habilitados, contratos `enforced`, marcadores Jinja não compilados (`{{`, `{%`, `{#`), modelos `view` cross-engine ou `conn_id`s divergentes sem `DbtCrossEngineModelConfig`. |
| `StaleDbtArtifactError` | `DbtInteropError`, `ValueError` | Manifesto ou `.sql` compilado ausente, `compiled != True`, divergência entre SQL em disco e `manifest.compiled_code`, SQL vazio ou só com comentários, divergência de SHA-256 ou `invocation_id`, divergência de `bundle_version`, entradas ausentes em `bundle_manifest.json`, `max_artifact_age_seconds` expirado ou timestamps `> 60.0s` no futuro. |
| `DbtSecurityBoundaryError` | `DbtInteropError`, `ValueError` | Travessia de caminho (`..`) ou symlink escapando da raiz permitida, literais/comentários não terminados, SQL multi-instrução com `;`, instruções iniciais fora de leitura ou qualquer uma das 17 palavras-chave DDL/DML parentetizadas proibidas (`INSERT`, `UPDATE`, `DELETE`, `MERGE`, `CREATE`, `DROP`, `ALTER`, `TRUNCATE`, `GRANT`, `REVOKE`, `COPY`, `CALL`, `EXECUTE`, `VACUUM`, `ATTACH`, `DETACH`, `PRAGMA`). |
| `DbtManifestError` | `DbtInteropError`, `ValueError` | JSON malformado, campos obrigatórios de nó ausentes/inválidos, ciclos de dependência, modelos desconhecidos em `cross_engine_models`, colisões de `task_id` ou colisões de remapeamento em `source_schemas`/`source_stats`. |

### Opt-Ins Explícitos e Migração de Testes do dbt

- **`DbtParseOptions.allowed_macros`:** macros customizadas puras fora de `SAFE_BUILTIN_MATERIALIZATION_MACROS` falham em modo fechado, a menos que você as audite e inclua explicitamente em `allowed_macros`. Macros que consultam metadados ou causam efeitos colaterais (`is_incremental`, `should_full_refresh`, `this` dentro de Jinja, `run_query`, `statement(`, `adapter.*`, `load_relation`, `get_column_values`, `get_relations_by_prefix`, `get_relations_by_pattern`, `dbt_utils.star`, `run_started_at`, `invocation_id`) continuam bloqueadas mesmo se adicionadas a `allowed_macros`.
- **`DbtParseOptions.allow_project_operations`:** nós habilitados `on-run-start` / `on-run-end` (`operation`) falham em modo fechado por padrão, salvo se `allow_project_operations=True` for passado explicitamente.
- **`DbtParseOptions.ignore_dbt_tests`:** nós habilitados `test.*` ligados a modelos selecionados falham em modo fechado por padrão; passe `ignore_dbt_tests=True` para ignorá-los (registrando seus IDs em `DbtManifestGraph.skipped_tests`) e migre asserções de qualidade de dados para `@sql.check` / `SQLCheckOperator` ou validação em staging da `#88` (`staged_validation`).
- **`operator_kwargs` reservados:** `DbtBuildConfig.operator_kwargs` levanta `ValueError` se tentar sobrescrever chaves gerenciadas pelo builder, incluindo `task_id`, `sql`, `output_table`, `ddl_output_table`, `mode`, `source_conn`, `source_table`, `sources`, `dag`, `inlets`, `outlets`, `_airsql_auto_outlets`, `dbt_metadata`, chaves de planejamento/execução ou qualquer um dos 12 campos `_DBT_SERIALIZED_FIELDS`.

## Documentação Relacionada

- [Arquitetura de Interoperabilidade com dbt](../architecture/dbt-interop.md)
- [Verificações de Qualidade de Dados (`@sql.check`)](query/check.md)
- [Referência da API do Planejador](../reference/planner.md)
- [Exemplos](../examples/index.md)
