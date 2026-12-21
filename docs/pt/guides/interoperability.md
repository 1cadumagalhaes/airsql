---
icon: lucide/network
description: "Limites de interoperabilidade para dbt, SQLMesh, dlt, joins cross-engine, federação BigQuery EXTERNAL_QUERY e quando preferir operadores nativos do Airflow em vez do AirSQL."
---

# Guia de Interoperabilidade

O AirSQL foi projetado para compor com ferramentas externas através de **artefatos estáticos, tabelas e Assets do Airflow 3** — sem embutir runtimes pesados de terceiros nos workers do Airflow. Este guia resume os limites de compatibilidade para dbt, SQLMesh, `dlt` e joins cross-engine, e aponta quando operadores nativos do Airflow são a escolha melhor.

## Limites de Compatibilidade do dbt (`airsql.dbt`)

O AirSQL consome **artefatos dbt compilados na CI** (`target/manifest.json` e `target/compiled/**`) em vez de rodar `dbt-core` nos workers:

- **Artefatos e dialetos suportados:** versões de schema **`v10`, `v11` e `v12`** do `manifest.json` em `postgres`, `bigquery`, `duckdb` e `trino`.
- **Materializações suportadas:** apenas modelos compilados **`table`** (`SQLReplaceOperator`) e **`view`** (`SQLToTableOperator` com `modes.ExecuteDDL()`).
- **Zero dependências de runtime no worker:** nem `dbt-core` nem `astronomer-cosmos` são instalados nos workers do Airflow, e o AirSQL nunca roda `dbt compile` durante o parsing das DAGs.
- **Rejeições *fail-closed*:** modelos incrementais, `ephemeral` / `materialized_view` / materializações customizadas, `pre-hook`/`post-hook`, nodes `operation`, snapshots, seeds, modelos Python, macros com efeito colateral (`run_query`, `adapter.execute`, `is_incremental`, `this`, etc.), testes dbt (`test.*`) e qualquer marcador Jinja não compilado (`{{`, `{%`, `{#`) são rejeitados de forma *fail-closed*.
- **Integridade e frescor:** os artefatos são pareados com DagRun bundles (`airsql.bundles`) via verificação SHA-256 e revalidação em runtime dentro de `execute()`.

Veja a [Arquitetura de Interoperabilidade dbt](../architecture/dbt-interop.md) e o [Guia de Uso dbt](../usage/dbt.md).

## Limites do Contrato SQLMesh (`airsql.sqlmesh`)

O AirSQL integra com o SQLMesh por meio de um **contrato JSON versionado e sem dependências** (`airsql_sqlmesh_contract_v1`) exportado em um ambiente isolado de CI/build:

- **Por que o SQLMesh fica fora dos workers do Airflow:** o `sqlmesh 0.237.0` fixa `sqlglot~=30.8.0`, gerando conflito direto com o extra `[analysis]` do AirSQL (`sqlglot>=30.40.0`, verificado em `30.41.0`). Exportar um artefato JSON estático elimina esse conflito.
- **Tipos de modelo suportados:** apenas modelos SQL **`FULL`** (`language == 'sql'`, `ownership == 'airsql_owned'`), materializados por `SQLMeshModelOperator` (`SQLReplaceOperator`).
- **Propriedade e mutações proibidas:** relações gerenciadas pelo SQLMesh (`sqlmesh_managed`) são estritamente **`read_only`**. Mirar ou mutar tabelas internas (`sqlmesh._snapshots`, `sqlmesh._environments`, `sqlmesh._intervals`, `sqlmesh._versions`, `sqlmesh._auto_restatements`, `*.sqlmesh.*`) ou tabelas físicas versionadas (`sqlmesh__*`) levanta `SQLMeshOwnershipViolationError`.
- **Semântica de intervalos:** o Airflow usa intervalos semiabertos `[data_interval_start, data_interval_end)`, enquanto o `@end_ds` do SQLMesh é **inclusivo**. O SQL exportado troca datas sentinela por parâmetros Jinja canônicos incluindo `end_ds_inclusive = (end_utc - 1 microsecond).strftime('%Y-%m-%d')`.
- **Recursos não suportados falham fechado:** modelos incrementais, SCD Type 2, views, seeds, modelos Python, audits, `pre_statements`/`post_statements` e `python_env_keys` são rejeitados de forma *fail-closed*.

Veja o [Contrato de Interoperabilidade SQLMesh](../architecture/sqlmesh-interop.md) e o [Guia de Uso SQLMesh](../usage/sqlmesh.md).

## `dlt` `PipelineTasksGroup` → AirSQL via Tabelas e Assets

O AirSQL é uma camada de **transformação SQL e movimentação de dados**, não um framework de extração de APIs ou CDC. Combine `dlt` (extração e carga) com AirSQL (validação, merge e marts) usando tabelas no warehouse e `Asset` URIs canônicas do Airflow 3.

Padrão de referência: [`examples/dlt_to_airsql_dag.py`](https://github.com/1cadumagalhaes/airsql/blob/main/examples/dlt_to_airsql_dag.py).

### Por Que o `dlt` Não É Dependência do AirSQL

O `dlt` fica **fora do `pyproject.toml`** para manter o core e as imagens de worker do AirSQL enxutas e evitar acoplar atualizações do AirSQL às dependências de conectores do `dlt`. Importe `dlt` de forma ***lazy* dentro da função builder ou task**, nunca no topo do módulo da DAG.

### Padrão 1: Handoff na Mesma DAG (`TaskGroup` + Asset Outlet)

A função `build_dlt_pipeline_tasks_group` importa `dlt` e `dlt.helpers.airflow_helper.PipelineTasksGroup` de forma *lazy*, chama `tasks.add_run(pipeline, _load_crm_orders_source, decompose='serialize', table_name=table_name, write_disposition='merge')` e anexa o `Asset` canônico da tabela raw (`airsql://database/pg_warehouse/raw_crm.orders`) ao campo `outlets` do operador terminal. Quando `importlib.util.find_spec('dlt')` retorna `None` (como em CI ou schedulers sem `dlt`), você obtém um `TaskGroup` parseável offline com uma `@task` *lazy*, garantindo zero imports antecipados de `dlt`:

```python
import importlib.util
from datetime import UTC, datetime, timedelta
from typing import Any, Final

from airflow.sdk import DAG, TaskGroup, task

from airsql import Table, sql

RAW_CRM_ORDERS: Final[Table] = Table(
    conn_id='pg_warehouse',
    table_name='raw_crm.orders',
    db_type='postgres',
)
ORDERS_SILVER: Final[Table] = Table(
    conn_id='pg_warehouse',
    table_name='analytics.orders_silver',
    db_type='postgres',
)


def _load_crm_orders_source() -> list[dict[str, Any]]:
    """Retorna pedidos CRM de exemplo para ilustrar um resource do dlt."""
    return [
        {
            'order_id': 'ord-1001',
            'customer_id': 'cust-42',
            'amount_cents': 4900,
            'updated_at': '2026-01-01T00:00:00+00:00',
        }
    ]


def _attach_terminal_asset_outlet(
    created_tasks: list[Any],
    target_table: Table,
) -> None:
    if not created_tasks:
        raise ValueError('PipelineTasksGroup.add_run returned no operators.')
    terminal = created_tasks[-1]
    asset = target_table.as_asset()
    existing_outlets = list(terminal.outlets or ())
    if asset.uri not in {getattr(outlet, 'uri', None) for outlet in existing_outlets}:
        terminal.outlets = [*existing_outlets, asset]


def _build_offline_dlt_fallback_group(
    dag: DAG,
    *,
    target_table: Table,
    pipeline_name: str,
) -> TaskGroup:
    with TaskGroup(group_id=pipeline_name, dag=dag) as fallback_group:

        @task(outlets=[target_table.as_asset()])
        def run_dlt_crm_orders() -> str:
            """Executa o pipeline dlt de forma lazy no worker do Airflow."""
            import dlt

            schema_name, table_name = target_table.split_postgres_name()
            pipeline = dlt.pipeline(
                pipeline_name=pipeline_name,
                destination='postgres',
                dataset_name=schema_name,
            )
            load_info = pipeline.run(
                _load_crm_orders_source(),
                table_name=table_name,
                write_disposition='merge',
            )
            return str(load_info)

        run_dlt_crm_orders()
    return fallback_group


def build_dlt_pipeline_tasks_group(
    dag: DAG,
    *,
    target_table: Table = RAW_CRM_ORDERS,
    pipeline_name: str = 'crm_orders_ingest',
    dlt_module: Any | None = None,
    pipeline_tasks_group_cls: type[Any] | None = None,
    allow_offline_fallback: bool = True,
) -> TaskGroup:
    """Cria um PipelineTasksGroup do dlt de forma lazy e emite o Asset alvo."""
    has_injected = dlt_module is not None or pipeline_tasks_group_cls is not None
    has_dlt = has_injected or importlib.util.find_spec('dlt') is not None
    if not has_dlt:
        if not allow_offline_fallback:
            raise ModuleNotFoundError(
                "Optional package 'dlt' is not installed; install dlt on workers "
                'to build PipelineTasksGroup.'
            )
        return _build_offline_dlt_fallback_group(
            dag,
            target_table=target_table,
            pipeline_name=pipeline_name,
        )

    if dlt_module is None:
        import dlt

        dlt_mod: Any = dlt
    else:
        dlt_mod = dlt_module

    if pipeline_tasks_group_cls is None:
        from dlt.helpers.airflow_helper import PipelineTasksGroup

        group_cls: type[Any] = PipelineTasksGroup
    else:
        group_cls = pipeline_tasks_group_cls

    schema_name, table_name = target_table.split_postgres_name()
    pipeline = dlt_mod.pipeline(
        pipeline_name=pipeline_name,
        destination='postgres',
        dataset_name=schema_name,
    )
    with dag:
        tasks = group_cls(
            pipeline_name,
            use_data_folder=False,
            wipe_local_data=True,
        )
        created_tasks = tasks.add_run(
            pipeline,
            _load_crm_orders_source,
            decompose='serialize',
            table_name=table_name,
            write_disposition='merge',
        )
    _attach_terminal_asset_outlet(created_tasks, target_table)
    return tasks


with DAG(
    dag_id='dlt_to_airsql_same_dag_example',
    schedule='@daily',
    start_date=datetime(2026, 1, 1, tzinfo=UTC),
    catchup=False,
    tags=['airsql', 'dlt', 'example'],
) as same_dag:
    dlt_group = build_dlt_pipeline_tasks_group(
        same_dag,
        target_table=RAW_CRM_ORDERS,
    )

    @sql.check.not_null(
        table=RAW_CRM_ORDERS,
        columns=['order_id', 'customer_id'],
        allow_empty=False,
    )
    def check_raw_orders_not_null() -> None:
        """Verifica se as chaves dos pedidos ingeridos não contêm NULL."""

    @sql.merge(
        output_table=ORDERS_SILVER,
        source_table=RAW_CRM_ORDERS,
        conflict_columns=['order_id'],
    )
    def merge_orders_silver() -> str:
        """Faz merge dos pedidos CRM validados na tabela analítica silver."""
        return """
        SELECT
            order_id,
            customer_id,
            amount_cents,
            updated_at
        FROM raw_crm.orders
        """

    @sql.check.freshness(
        table=ORDERS_SILVER,
        timestamp_column='updated_at',
        max_age=timedelta(hours=2),
    )
    def check_orders_silver_freshness() -> None:
        """Verifica se a tabela silver de pedidos cumpre o SLA de frescor."""

    (
        dlt_group
        >> check_raw_orders_not_null()
        >> merge_orders_silver()
        >> check_orders_silver_freshness()
    )
```

### Padrão 2: Handoff Desacoplado Entre DAGs via Asset URI Canônica

Desacople times de ingestão dos times de analytics agendando a DAG downstream diretamente em `RAW_CRM_ORDERS.as_asset()` (URI canônica: `airsql://database/pg_warehouse/raw_crm.orders`):

```python
CUSTOMER_ORDERS_MART: Final[Table] = Table(
    conn_id='pg_warehouse',
    table_name='analytics.customer_orders_mart',
    db_type='postgres',
)

with DAG(
    dag_id='dlt_to_airsql_asset_consumer_example',
    schedule=[RAW_CRM_ORDERS.as_asset()],
    start_date=datetime(2026, 1, 1, tzinfo=UTC),
    catchup=False,
    tags=['airsql', 'dlt', 'assets', 'example'],
) as asset_consumer_dag:

    @sql.replace(
        output_table=CUSTOMER_ORDERS_MART,
        source_table=RAW_CRM_ORDERS,
    )
    def build_customer_orders_mart() -> str:
        """Reconstrói o mart de pedidos por cliente quando raw_crm.orders atualiza."""
        return """
        SELECT
            customer_id,
            COUNT(*) AS order_count,
            SUM(amount_cents) AS gross_revenue_cents,
            MAX(updated_at) AS last_order_at
        FROM raw_crm.orders
        GROUP BY customer_id
        """

    build_customer_orders_mart()
```

## Alternativas Nativas do Airflow: Quando NÃO Usar AirSQL

O AirSQL não pretende substituir todo operador do ecossistema Airflow. Prefira a alternativa nativa quando fizer mais sentido:

| Carga de Trabalho | Escolha Recomendada | Motivo |
| --- | --- | --- |
| Comando SQL simples e avulso (sem linhagem `Table`, contratos ou modos de escrita) | `SQLExecuteQueryOperator` | Menor abstração; já faz parte de `apache-airflow-providers-common-sql`. |
| Recursos específicos de provedor ou templates de job do warehouse | `BigQueryInsertJobOperator` / hooks do provedor diretamente | Acesso direto a opções especializadas fora da superfície portável do AirSQL. |
| Runtime completo do dbt (incrementais, hooks, macros, testes, snapshots) | **Astronomer Cosmos** ou `KubernetesPodOperator` | `airsql.dbt` é propositalmente limitado a modelos compilados `table` e `view`. |
| Runtime completo do SQLMesh (snapshots, ambientes virtuais, restatements) | **CLI/bot do SQLMesh na CI** ou `KubernetesPodOperator` | `airsql.sqlmesh` gerencia apenas modelos SQL `FULL` e proíbe mutação de tabelas de estado do SQLMesh. |
| Transformação Python pesada ou computação distribuída | `@task` / `SparkSubmitOperator` / Apache Beam / Dataflow | O AirSQL foca em execução SQL e transferências Arrow/arquivo limitadas, não em computação Python distribuída. |
| Extração de APIs e replicação CDC (EL) | `dlt`, Airbyte, Debezium, Fivetran | Conectores dedicados lidam com paginação, retries, drift de schema e captura de binlog; combine downstream com AirSQL via tabelas e Assets. |

## Passo a Passo de Join Cross-Engine (`cross_db_join_revenue_dag.py`)

[`examples/cross_db_join_revenue_dag.py`](https://github.com/1cadumagalhaes/airsql/blob/main/examples/cross_db_join_revenue_dag.py) demonstra três padrões de planejamento inspecionáveis offline (`airsql[analysis]` só é carregado de forma *lazy* ao chamar um helper de planejamento — zero I/O de banco ou rede no import da DAG):

- **Fontes:**
  - `PG_CUSTOMERS` (`conn_id='pg_crm'`, `public.customers`, `db_type='postgres'`)
  - `ALLOYDB_CUSTOMERS` (`conn_id='alloydb_crm'`, `public.customers`, `db_type='postgres'`)
  - `BQ_ORDERS` (`conn_id='bq_analytics'`, `analytics.orders`, `project='example-analytics'`, `location='us-central1'`, `db_type='bigquery'`)
- **Destinos:**
  - `BQ_CUSTOMER_REVENUE_STAGED` (`analytics.customer_revenue`)
  - `BQ_CUSTOMER_REVENUE_FEDERATED` (`analytics.customer_revenue_federated`)
- **Consulta compartilhada (`REVENUE_SQL`):** faz join entre `customers` e `orders` por `customer_id`, filtra `c.country = 'BR'` e `o.status = 'paid'`, e agrega `SUM(o.amount_usd)` e `COUNT(*)` por `(c.customer_id, c.segment)`.

### Padrão 1: Join Cross-DB com Staging (`MovementMode.ALLOW`)

`STAGED_POLICY` libera staging limitado em GCS na mesma região com poda de projeção e pushdown de predicados a partir de `SOURCE_SCHEMAS`:

```python
STAGED_ROUTE = StagingRoute(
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
```

Com `SOURCE_SCHEMAS` declarando 6 colunas em `customers` e 6 colunas em `orders`, o planner remove as colunas não usadas (`email`, `phone`, `internal_notes`, `order_id`, `shipping_address`, `promo_code`) e empurra `c.country = 'BR'` e `o.status = 'paid'` diretamente para cada leitura base antes de estagiar `pg_crm` em Parquet via `gs://example-airsql-staging`.

Na DAG, `staged_customer_revenue = SQLReplaceOperator(..., planner_policy=STAGED_POLICY, source_schemas=SOURCE_SCHEMAS, staging_routes=(STAGING_ROUTE,))` executa a rota planejada e limpa os objetos temporários.

### Padrão 2: Join Federado Cloud SQL (`MovementMode.FEDERATED_ONLY`)

`FEDERATED_POLICY` desativa o staging físico em GCS e exige um mapeamento `BIGQUERY_EXTERNAL_QUERY` aprovado e somente leitura:

```python
CLOUD_SQL_FEDERATION = FederationMapping(
    source_conn_id='pg_crm',
    target_conn_id='bq_analytics',
    federation_conn_id=(
        'projects/example-analytics/locations/us-central1/connections/cloudsql-crm'
    ),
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
```

A DAG configura esse fluxo com `@sql.replace(BQ_CUSTOMER_REVENUE_FEDERATED, ..., planner_policy=FEDERATED_POLICY, federation_mappings=(CLOUD_SQL_FEDERATION,))`, permitindo que o BigQuery consulte o Cloud SQL PostgreSQL diretamente via `EXTERNAL_QUERY` sem arquivos de staging no GCS.

### Padrão 3: Helper Federado para AlloyDB (`EngineKind.ALLOYDB`)

`build_federated_alloydb_revenue_plan()` combina `ConnectorCapabilities(conn_id='alloydb_crm', engine=EngineKind.ALLOYDB, region=region)` com `FederationSourceType.ALLOYDB_POSTGRES` e `FederationMechanism.BIGQUERY_EXTERNAL_QUERY`, gerando o mesmo plano federado sem staging para AlloyDB PostgreSQL.

### Inspeção Offline (`explain()` e CLI)

Inspecione cada plano offline antes de publicar a DAG:

```python
from examples.cross_db_join_revenue_dag import (
    build_federated_alloydb_revenue_plan,
    build_federated_cloudsql_revenue_plan,
    build_staged_revenue_plan,
    federated_customer_revenue_task,
    staged_customer_revenue,
)

staged_plan = build_staged_revenue_plan()
cloudsql_plan = build_federated_cloudsql_revenue_plan()
alloydb_plan = build_federated_alloydb_revenue_plan()

# Inspecione diretamente a partir das instâncias dos operadores
print(staged_customer_revenue.explain())
print(federated_customer_revenue_task.operator.explain())
```

Ou rode a [CLI offline](../usage/cli.md) na CI sem importar Python nem consultar o banco do Airflow:

```bash
airsql explain path/to/revenue.sql \
  --definition path/to/definition.json \
  --schema path/to/schemas.json \
  --execution-engine bigquery \
  --movement allow \
  --format json
```

## Páginas Relacionadas

- [Arquitetura de Interoperabilidade dbt](../architecture/dbt-interop.md) e [Guia de Uso dbt](../usage/dbt.md)
- [Contrato de Interoperabilidade SQLMesh](../architecture/sqlmesh-interop.md) e [Guia de Uso SQLMesh](../usage/sqlmesh.md)
- [CLI Offline](../usage/cli.md) — `airsql validate`, `airsql explain` e `airsql lineage`
- [Engines Locais de Execução](../architecture/local-engines.md) — comparação DuckDB vs DataFusion
- [Guia de Serialização via XCom e Armazenamento](xcom-storage.md) — movendo resultados com segurança entre tasks
