---
icon: lucide/lightbulb
description: "Tabelas, conexões, decorators e arquivos SQL — as quatro peças que compõem toda DAG do AirSQL."
---

# Conceitos Fundamentais

Entender os conceitos fundamentais do AirSQL é essencial para usá-lo com eficiência.

## Tabelas

A classe `Table` é central na abordagem do AirSQL para interações com bancos de dados. Diferente das abordagens tradicionais que usam apenas strings com nomes de tabelas, os objetos `Table` do AirSQL encapsulam tanto a referência da tabela quanto as informações de conexão.

### Uso Básico de `Table`

```python
from airsql import Table

# Referência simples de tabela
users_table = Table(conn_id='postgres_conn', table_name='public.users')

# Tabela do BigQuery com configuração avançada
analytics_table = Table(
    conn_id='bigquery_conn',
    table_name='analytics.user_events',
    project='my-gcp-project',
    partition_by='event_date',
    cluster_by=['user_id', 'event_type'],
    location='US',
)
```

### Propriedades da Tabela

Tabelas podem representar diversos objetos de banco de dados:

- Tabelas regulares
- Views
- Tabelas temporárias (`temporary=True`): por padrão no escopo de schema com `temporary_mode='schema'` (opcionalmente `temp_schema`), ou no escopo de conexão/sessão no PostgreSQL com `temporary_mode='session'` — veja [Tabelas Temporárias no PostgreSQL](#tabelas-temporarias-no-postgresql)
- Tabelas particionadas (BigQuery `partition_by`/`partition_type` e PostgreSQL `postgres_partition_by`/`postgres_partition_type`)
- Tabelas fragmentadas (*sharded tables*)

Toda `Table` também pode carregar opcionalmente um `schema_contract` aplicado antes da materialização — veja [Contratos de Schema](#contratos-de-schema).

### Referências Entre Bancos de Dados

Um recurso poderoso é a capacidade de referenciar tabelas de diferentes bancos de dados dentro do mesmo fluxo de trabalho:

```python
@sql.dataframe
def analyze_user_behavior(postgres_users, bigquery_events):
    return """
    SELECT 
        u.id,
        u.name,
        COUNT(e.event_id) as event_count
    FROM {{ postgres_users }} u
    LEFT JOIN {{ bigquery_events }} e ON u.id = e.user_id
    GROUP BY u.id, u.name
    """


# Uso na DAG
analysis = analyze_user_behavior(
    postgres_users=Table(conn_id='postgres_conn', table_name='public.users'),
    bigquery_events=Table(conn_id='bigquery_conn', table_name='analytics.user_events'),
)
```

### Tabelas Temporárias e Asset URIs

Para tabelas temporárias no PostgreSQL, `temporary=True` suporta `temporary_mode='schema'` (padrão, usando `temp_schema`) ou `temporary_mode='session'` (tabela temporária de sessão sem schema). Veja os detalhes, trade-offs e exemplos em [Tabelas Temporárias no PostgreSQL](#tabelas-temporarias-no-postgresql).

Toda `Table` também gera um Airflow `Asset` via `.as_asset()` / `.get_asset_uri()` no formato canônico `airsql://database/<conn_id>/<fq_table>`. Veja os detalhes completos de linhagem, métricas e dry-run em [Linhagem de Assets, Métricas de Escrita e Semântica de Dry-Run](#linhagem-de-assets-metricas-de-escrita-e-semantica-de-dry-run).

## Tabelas Temporárias no PostgreSQL

No PostgreSQL, `Table(temporary=True, ...)` tem dois modos de tabela temporária:

- `temporary_mode='schema'` (padrão): grava em um schema dedicado (`temp_schema`), criado automaticamente quando necessário.
- `temporary_mode='session'`: cria uma tabela `TEMP` real do PostgreSQL, restrita à conexão/sessão atual.

O caminho legado `Table(..., temporary=True)` sem `temp_schema` continua funcionando: o nome em `table_name` é usado como está (sem criar schema e sem reescrever o nome), e `str(table)` devolve o próprio `table_name`. Os dois modos acima são opt-in e permitem evoluir esse uso com segurança.

### Modo `schema` (`temporary_mode='schema'`)

Ao informar `temp_schema`, o AirSQL executa `CREATE SCHEMA IF NOT EXISTS <temp_schema>` antes de criar a tabela. A tabela resultante é uma tabela comum dentro desse schema:

- O nome efetivo é `<temp_schema>.<table>`, onde `<table>` é o último segmento de `table_name` (um prefixo de schema em `table_name` é descartado).
- `str(table)` retorna `<temp_schema>.<table>`; use esse valor em templates Jinja/SQL.
- `effective_postgres_name()` retorna `(temp_schema, <table>)`.
- É visível entre conexões e sessões que tenham acesso ao schema (sujeito a privilégios), então funciona em fluxos com várias tasks, desde que o schema/tabela sejam gerenciados de forma coordenada.
- Os operadores e decorators do AirSQL removem automaticamente a tabela temporária de escopo de schema ao final da task que a criou, apenas quando ela não existia previamente. Tabelas preexistentes são preservadas, e o schema em si nunca é removido pelos operadores. Use `backend.drop_table(table)` para removê-la manualmente e `DROP SCHEMA IF EXISTS <temp_schema> CASCADE` quando quiser remover o schema.
- O validador de `temp_schema` rejeita valores vazios ou só com espaços (`temp_schema must not be empty or whitespace-only`), espaços nas pontas (`temp_schema must not have leading or trailing whitespace`) e pontos (`temp_schema must not contain dots`) — ele precisa ser um único identificador de schema, não um nome qualificado.

```python
from airsql import Table, modes
from airsql.backends.postgres import PostgresBackend

tmp = Table(
    conn_id='postgres_conn',
    table_name='public.stage_orders',
    temporary=True,
    temp_schema='tmp_etl',
    temporary_mode='schema',
)

print(str(tmp))  # tmp_etl.stage_orders

backend = PostgresBackend('postgres_conn')
backend.execute_sql_to_table(
    "SELECT 1 AS id, 'alpha' AS label",
    tmp,
    modes.Append(),
)
# Em outra task/conexão: SELECT * FROM tmp_etl.stage_orders

backend.truncate_table(tmp)
backend.drop_table(tmp)
# A tabela tmp_etl.stage_orders sumiu; o schema tmp_etl continua lá.
backend.execute_ddl('DROP SCHEMA IF EXISTS tmp_etl CASCADE')
```

Como a tabela é visível entre conexões, uma tabela temporária de escopo de schema pode ser compartilhada por várias tasks de uma DAG. Como os decorators e operadores do AirSQL removem ao fim da task produtora as tabelas temporárias que eles próprios criam, para um ciclo de vida entre várias tasks gerencie a tabela diretamente pelo backend e remova-a explicitamente em uma task final:

```python
from airflow.decorators import task
from airsql import Table, modes
from airsql.backends.postgres import PostgresBackend

stage = Table(
    conn_id='postgres_conn',
    table_name='public.stage_orders',
    temporary=True,
    temporary_mode='schema',
    temp_schema='tmp_etl',
)
final = Table(conn_id='postgres_conn', table_name='reports.orders_today')


@task
def build_stage():
    PostgresBackend('postgres_conn').execute_sql_to_table(
        'SELECT id, amount FROM raw.orders WHERE processed = false',
        stage,
        modes.Replace(truncate=True),
    )


@task
def publish_stage():
    PostgresBackend('postgres_conn').execute_sql_to_table(
        f'SELECT id, amount FROM {stage} WHERE amount > 0',
        final,
        modes.Replace(truncate=True),
    )


@task
def drop_stage():
    PostgresBackend('postgres_conn').drop_table(stage)


build_stage() >> publish_stage() >> drop_stage()
```

### Modo `session` (`temporary_mode='session'`)

Nesse modo o AirSQL gera `CREATE TEMP TABLE <table>` (e `CREATE TEMP TABLE ... AS ...` para SQL). O PostgreSQL coloca a tabela no schema temporário da conexão (`pg_temp_*`), resolvido via `pg_my_temp_schema()`:

- `str(table)` retorna apenas `<table>`, sem schema (o prefixo de `table_name` é descartado).
- `effective_postgres_name()` retorna `(None, <table>)`.
- A tabela tem afinidade com uma única conexão. Para encadear várias operações na mesma conexão e transação, use `with PostgresBackend(...).session():`. A propriedade `backend.in_session` indica se há uma sessão ativa; ao sair do bloco, a sessão faz commit (ou rollback em caso de exceção) e libera a conexão. Chamadas aninhadas de `backend.session()` reutilizam a conexão já fixada.
- A limpeza é automática pelo PostgreSQL ao encerrar a sessão/conexão (a tabela TEMP é criada com `ON COMMIT PRESERVE ROWS` por padrão; com `session()` ativo ela sobrevive às operações dentro do bloco e desaparece quando a conexão é liberada).
- Operações destrutivas em tabelas de sessão são seguras contra nomes permanentes homônimos: `drop_table`, `truncate_table`, `Replace`, `DeleteInsert` e `Merge` procuram a tabela apenas no schema temporário da sessão (`pg_temp_*`), nunca em `public` ou em outro schema. Se a tabela temporária não existir, `drop_table` não faz nada, `truncate_table` e `Merge` levantam `ValueError` (`Session temporary table ... does not exist`), e `Replace(truncate=False)` não toca em uma tabela permanente de mesmo nome.
- Se você escrever em uma tabela de sessão fora de `backend.session()`, o AirSQL emite um warning (`Writing to PostgreSQL session-scoped TEMP table ... outside backend.session(); session TEMP tables require backend.session() to stay visible across operations.`). Sem uma sessão fixa, cada operação pode usar uma conexão diferente e a tabela temporária não estará visível na próxima operação.
- Uma instância de `PostgresBackend` com `backend.session()` ativo guarda a conexão fixada em `self`; não compartilhe essa instância entre threads simultâneas durante a sessão. Use uma instância por thread/task (ou mantenha o acesso dentro do mesmo bloco de sessão).
- `backend.truncate_table(tbl)` funciona em tabelas de sessão (trunca apenas a tabela temporária existente; por padrão `restart_identity=True`).

```python
from airsql import Table, modes
from airsql.backends.postgres import PostgresBackend

sess = Table(
    conn_id='postgres_conn',
    table_name='stage_events',
    temporary=True,
    temporary_mode='session',
)

print(str(sess))  # stage_events

backend = PostgresBackend('postgres_conn')
assert backend.in_session is False
with backend.session():
    assert backend.in_session is True
    backend.execute_sql_to_table(
        "SELECT 1 AS id, 'alpha' AS label",
        sess,
        modes.Append(),
    )
    backend.execute_sql_to_table(
        "SELECT 2 AS id, 'beta' AS label",
        sess,
        modes.Replace(truncate=True),
    )
    backend.truncate_table(sess)
    assert backend.read_scalar('SELECT count(*) FROM stage_events') == 0

# Fora do bloco a conexão foi liberada e o PostgreSQL removeu a tabela TEMP.
assert backend.in_session is False
```

Se você chamar uma escrita em tabela de sessão sem `backend.session()`, verá o warning e a tabela será criada em uma conexão temporária:

```python
backend = PostgresBackend('postgres_conn')
backend.execute_sql_to_table(
    "SELECT 1 AS id, 'alpha' AS label",
    sess,
    modes.Append(),
)
# WARNING ... outside backend.session(); ...
# A tabela some junto com a conexão efêmera usada por esta chamada.
```

### Comparativo de trade-offs

| Aspecto | `temporary_mode='schema'` | `temporary_mode='session'` |
|---|---|---|
| SQL gerado | `CREATE SCHEMA IF NOT EXISTS <temp_schema>` + `CREATE TABLE <temp_schema>.<table> ...` | `CREATE TEMP TABLE <table> ...` |
| `str(table)` | `<temp_schema>.<table>` | `<table>` |
| Criação de schema | Automática pelo AirSQL com `CREATE SCHEMA IF NOT EXISTS` | Não cria schema; o PostgreSQL usa o schema `pg_temp_*` da conexão |
| Afinidade de sessão | Não exige; usa a conexão normal do hook/pool | Exige a mesma conexão; use `with backend.session():` e consulte `backend.in_session` |
| Visibilidade entre conexões | Sim (tabela regular no schema, sujeita a privilégios) | Não (visível somente na conexão/sessão que a criou) |
| Limpeza | Drop automático pelos operadores/decorators do AirSQL ao fim da task quando a tabela foi criada por ela (além de `backend.drop_table` manual); o schema permanece até `DROP SCHEMA ... CASCADE` | Automática pelo PostgreSQL ao encerrar a sessão/conexão; o AirSQL pula o DROP do operador |
| Fluxos com múltiplas tasks | Funciona entre tasks/conexões com schema e nome estáveis; coordene a limpeza | Não atravessa tasks/conexões diferentes; use dentro de uma mesma task/sessão |
| Nome permanente homônimo | Resolve para `<temp_schema>.<table>`, separado de `public.<table>` | Resolução restrita a `pg_temp_*`; nunca derruba/trunca a tabela permanente de mesmo nome |

### Migração passo a passo

**Passo 1 — `temporary=True` legado.**

```python
legacy = Table(
    conn_id='postgres_conn',
    table_name='public.stage_orders',
    temporary=True,
)
# str(legacy) == 'public.stage_orders'; nenhum CREATE SCHEMA é feito.
```

Mantém exatamente o comportamento anterior (os operadores removem ao fim da task apenas tabelas que criaram, preservando tabelas preexistentes); útil enquanto você ainda não definiu um schema dedicado.

**Passo 2 — migre para `temporary=True, temp_schema='tmp_etl'`.**

```python
schema_tmp = Table(
    conn_id='postgres_conn',
    table_name='public.stage_orders',
    temporary=True,
    temp_schema='tmp_etl',
    temporary_mode='schema',
)
# str(schema_tmp) == 'tmp_etl.stage_orders'
```

O AirSQL passa a criar o schema automaticamente e a apontar a tabela para `tmp_etl.stage_orders`. Atualize referências manuais para esse nome (ou use `str(table)` em templates e no SQL). Os operadores continuam removendo ao fim da task as tabelas que criaram; para uso entre várias tasks via backend direto, garanta uma task de limpeza (`backend.drop_table(...)` e, se for o caso, `DROP SCHEMA ... CASCADE`) e evite colisões de nome entre tasks concorrentes.

**Passo 3 — migre para `temporary=True, temporary_mode='session'`.**

```python
session_tmp = Table(
    conn_id='postgres_conn',
    table_name='stage_orders',
    temporary=True,
    temporary_mode='session',
)
# str(session_tmp) == 'stage_orders'
```

Nesse passo a tabela passa a viver em `pg_temp_*`, é limpa automaticamente no fim da sessão e não exige schema dedicado. Em troca, todas as operações sobre ela precisam acontecer na mesma conexão/sessão (normalmente dentro da mesma task, com `with backend.session():`). Se o seu fluxo hoje compartilha a tabela temporária entre tasks ou conexões diferentes, permaneça no modo `schema` do Passo 2.

## Linhagem de Assets, Métricas de Escrita e Semântica de Dry-Run

O AirSQL integra-se nativamente ao modelo de `Asset` do Airflow e opcionalmente ao OpenLineage, com geração determinística de URIs, publicação segura de métricas medidas e supressão automática em execuções sem escrita real.

### Contrato canônico de Asset URI

`Table.get_asset_uri()`, `Table.as_asset()`, `build_asset_uri()` e todos os operadores de transferência emitem o formato canônico:

```text
airsql://database/<conn_id>/<fq_table>
```

Esse contrato é determinístico e independente de contexto: funciona de forma idêntica durante o parsing da DAG, em testes unitários e em tempo de execução, sem chamar `BaseHook.get_connection()` e sem inferir dialeto por substrings do `conn_id`.

- **Normalização de `project` no BigQuery:** quando `project` é informado em uma tabela não PostgreSQL (como BigQuery), `build_asset_uri()` normaliza `<fq_table>` para `<project>.<dataset>.<table>` (substituindo o prefixo se `table_name` tiver três partes ou prefixando se tiver duas). No PostgreSQL (`dialect='postgres'`), `project` é ignorado.
- **Isolamento por conexão:** o `<conn_id>` faz parte da URI, portanto tabelas com o mesmo `table_name` em conexões distintas produzem `Asset`s separados (por exemplo, `airsql://database/pg_staging/analytics.orders` vs `airsql://database/pg_prod/analytics.orders`).

!!! note "Migração de URIs legadas"
    Versões anteriores podiam emitir URIs com prefixo de dialeto (`airsql://postgres/...` ou `airsql://bigquery/...`). DAGs consumidoras agendadas por URI literal devem migrar para `Table(...).as_asset()` ou para o formato canônico `airsql://database/<conn_id>/<fq_table>`. O parser OpenLineage (`_parse_asset_uri`) mantém retrocompatibilidade ao interpretar URIs legadas prefixadas por dialeto.

### Métricas de escrita em `outlet_events`

Ao concluir uma escrita real com sucesso, os operadores do AirSQL anexam metadados medidos na entrada correspondente de `outlet_events[asset].extra`:

- `operation`: nome da operação executada (por exemplo, modo de escrita ou transferência).
- `rows`: contagem de linhas medida — usando `rows_extracted` em operadores de exportação (como `PostgresToGCSOperator`) e `rows_loaded` em cargas e escritas em tabela.
- `duration`: duração medida em segundos, arredondada para 4 casas decimais.
- `bytes`: volume em bytes quando disponível via `bytes_processed` ou `file_size_mb`.

Texto SQL, credenciais e segredos (redigidos) nunca são gravados em `extra`. Valores padrão fabricados ou não medidos também são omitidos — por exemplo, operações DDL (`ExecuteDDL`) ou cópias sem contagem medida não incluem `rows`.

### Dry-run, no-op, zero linhas, falha, skip e `outlets` explícitos

| Cenário | Comportamento de Assets e `outlet_events` |
|---|---|
| `dry_run=True` ou `BigQueryLoadRecordsOperator(records=[])` | Suprime auto-outlets gerenciados pelo AirSQL antes de retornar, garantindo **zero** eventos de asset emitidos pelo AirSQL e **não** disparando DAGs consumidoras agendadas por `Asset` (inclusive quando o destino usa templates Jinja). |
| Task com falha ou ignorada (`AirflowSkipException`) | Emite zero eventos de asset; o Airflow só materializa `outlet_events` quando a task termina com sucesso (ressalva: em execuções com sucesso parcial que concluem sem erro, apenas outlets não suprimidos são emitidos). |
| Escrita real (`dry_run=False`) afetando 0 linhas | A operação foi executada de fato, portanto **emite** `AssetEvent` normalmente com `rows: 0` em `extra`. |
| `outlets=[...]` explícitos do usuário | Sempre preservados (nunca removidos em `dry_run=True`), sem anexar métricas fabricadas do AirSQL durante dry-run. |

### OpenLineage opcional e *lazy* (`airsql[openlineage]`)

O suporte a OpenLineage é estritamente opcional e importado sob demanda (*lazy*): o pacote `openlineage` nunca é importado durante o parsing da DAG. Quando `airsql[openlineage]` está instalado, os operadores SQL, de DataFrame e de transferência emitem `Dataset` e `SchemaDatasetFacet` com base nos esquemas disponíveis, filtrando incondicionalmente URIs transitórias de staging (`_airsql_xstg_*` e `_airsql_xjoin_*`).

### Chaves Lógicas de Partição em Assets

Os 13 decorators de escrita `@sql.*` (`@sql.query`, `@sql.append`, `@sql.replace`, `@sql.truncate`, `@sql.merge`, `@sql.delete_insert`, `@sql.ddl`, `@sql.load_dataframe`, `@sql.merge_dataframe`, `@sql.extract_and_load`, `@sql.extract_and_merge`, `@sql.export` e `@sql.load`), os operadores SQL/DataFrame/export/load (`SQLToTableOperator` e subclasses, `DataFrameToTableOperator`, `_SQLExportOperator`, `_SQLLoadOperator`) e os operadores de transferência aceitam o parâmetro opt-in `asset_partition_key`:

- `None` (padrão): comportamento tradicional sem partição (inalterado e compatível com Apache Airflow `>= 3.3.1`).
- `str`: uma chave literal (por exemplo `'2026-01-15'`) ou template Jinja (por exemplo `'{{ ds }}'`). Chaves concretas devem ser não vazias, sem caracteres de controle e com no máximo 250 caracteres (`MAX_PARTITION_KEY_LENGTH`).
- `Sequence[str]`: sequência não vazia de chaves (ou templates Jinja) para backfills seletivos de múltiplas partições (por exemplo `['2026-01-15', '2026-01-16']`).
- `Callable[[Mapping[str, Any]], str | Sequence[str] | None]`: callable de 1 argumento invocado com o `context` da task (como `extract_partition_key` de `airsql.partitions`). Retornar `None` não emite chave de partição.

!!! warning "Requisito de versão do Apache Airflow"
    Chaves lógicas de partição em assets e alinhamento de múltiplas fontes exigem **Apache Airflow >= 3.4.0** (`apache-airflow-task-sdk >= 1.4.0`, verificado no Airflow 3.4.1 via `OutletEventAccessor.add_partitions`). Quando solicitado em versões mais antigas sem suporte nativo a partições, o AirSQL falha de forma explícita com `UnsupportedAirflowPartitioningError` (também importável de `airsql.partitions`). O comportamento padrão sem partição (`asset_partition_key=None`) permanece inalterado e compatível com Airflow `>= 3.3.1`.

#### Separação em relação ao particionamento físico de tabelas

`asset_partition_key` é estritamente uma **chave lógica de evento de asset no Airflow**. O AirSQL **nunca** infere sobrescrita de partição física (`partition_by`, `partition_type`, `partition_column`, `postgres_partition_by`, decorators `$YYYYMMDD` ou alteração do modo de escrita) a partir dela, e as URIs de `Asset` permanecem no formato canônico `airsql://database/<conn_id>/<fq_table>`.

#### Semântica em dry-run, falha, skip, retry, backfill e roteamento

- **Dry-run e no-ops vazios:** `dry_run=True` (e `BigQueryLoadRecordsOperator(records=[])`) suprime auto-outlets, emite **zero** eventos de partição e **nunca invoca** callables de `asset_partition_key`.
- **Falhas e skips:** tasks com falha e tasks puladas (`AirflowSkipException`) emitem zero eventos de partição.
- **Retries:** eventos de partição são emitidos apenas na tentativa bem-sucedida (e, em tasks BigQuery deferrable, apenas em `execute_complete()`).
- **Backfills seletivos:** passar uma chave ou `Sequence[str]` publica somente as chaves solicitadas (deduplicadas preservando a ordem).
- **Roteamento no Airflow 3.4:** eventos particionados (`partition_key != None`) enfileiram consumidoras configuradas com `PartitionedAssetTimetable` via `AssetPartitionDagRun` (APDR), enquanto eventos sem partição (`partition_key=None`) enfileiram consumidoras tradicionais via `AssetDagRunQueue`.

### Alinhamento de Partições de Múltiplas Fontes

`airsql.partitions` encapsula timetables e mappers nativos do Airflow 3.4+ para que DAGs downstream só disparem quando todas as fontes upstream exigidas publicarem a mesma janela de partição:

| Helper | Finalidade |
|--------|------------|
| `align_daily_assets(sources, *, input_format='...', output_format='...', timezone='UTC', identity=False)` | Alinha uma ou mais fontes em partições diárias. Ao passar um dicionário `input_format` por fonte, use `table.as_asset()` como chave, pois `Table` não é hashable. |
| `align_hourly_to_daily_rollup(*, hourly_sources, daily_sources=(), hourly_input_format='...', daily_input_format='...', output_format='...', timezone='UTC', wait_policy=None, min_hours=None, max_missing_hours=None)` | Agrega partições horárias em janelas diárias (`DayWindow`) e opcionalmente as alinha com fontes diárias correspondentes. |
| `align_partitioned_assets(sources, *, mappers=None, default_mapper=None, batch_asset_events=True)` | Construtor base que retorna um `PartitionedAssetTimetable` validado sobre `AssetAll` (use `table.as_asset()` como chave de `mappers`, pois `Table` não é hashable). |
| `daily_partition_mapper(*, input_format=..., output_format=..., timezone='UTC', max_downstream_keys=None)` | Envolve `StartOfDayMapper` com formatos e fuso horário validados (`DAILY_PARTITION_KEY_FORMAT = '%Y-%m-%d'`). |
| `hourly_to_daily_rollup_mapper(*, input_format=..., output_format=..., timezone='UTC', wait_policy=None, min_hours=None, max_missing_hours=None, max_downstream_keys=None)` | Envolve `RollupMapper` + `DayWindow` sobre `StartOfDayMapper` (`HOURLY_PARTITION_KEY_FORMAT = '%Y-%m-%dT%H:%M:%S'`, `COMPACT_HOURLY_PARTITION_KEY_FORMAT = '%Y-%m-%dT%H'`). |
| `identity_partition_mapper(*, max_downstream_keys=None)` | Envolve `IdentityMapper` para repassar chaves sem transformação. |
| `daily_partition_schedule(...)` / `hourly_partition_schedule(...)` | Envolvem `CronPartitionTimetable` para agendar produtoras particionadas em cadência diária (`'0 0 * * *'`) ou horária (`'0 * * * *'`). |
| `extract_partition_key(context, *, required=False)` | Extrai e valida `partition_key` do contexto da task ou de `dag_run`. |
| `supports_asset_partition_keys()` / `require_asset_partition_keys()` | Verifica ou exige suporte a `OutletEventAccessor.add_partitions`. |
| `supports_partition_alignment()` / `require_partition_alignment()` | Verifica ou exige os símbolos do SDK de alinhamento de partições do Airflow 3.4+. |

```python
from datetime import UTC, datetime

from airflow.sdk import DAG

from airsql import Table
from airsql.decorators import sql
from airsql.partitions import (
    align_daily_assets,
    align_hourly_to_daily_rollup,
    extract_partition_key,
)

DAILY_ORDERS = Table(
    conn_id='pg_analytics', table_name='analytics.daily_orders', db_type='postgres'
)
DAILY_PAYMENTS = Table(
    conn_id='pg_analytics', table_name='analytics.daily_payments', db_type='postgres'
)
DAILY_RECONCILIATION = Table(
    conn_id='pg_analytics',
    table_name='analytics.daily_reconciliation',
    db_type='postgres',
)
HOURLY_EVENTS = Table(
    conn_id='bq_analytics',
    table_name='analytics.hourly_events',
    project='example-analytics',
    location='US',
    db_type='bigquery',
)
DAILY_EVENTS_ROLLUP = Table(
    conn_id='bq_analytics',
    table_name='analytics.daily_events_rollup',
    project='example-analytics',
    location='US',
    db_type='bigquery',
)

# 1. Fontes diárias alinhadas (nunca mistura o dia D com o dia D+1)
with DAG(
    dag_id='daily_reconciliation',
    start_date=datetime(2026, 1, 1, tzinfo=UTC),
    schedule=align_daily_assets([DAILY_ORDERS, DAILY_PAYMENTS]),
    catchup=False,
) as daily_dag:

    @sql.replace(
        DAILY_RECONCILIATION,
        source_table=[DAILY_ORDERS, DAILY_PAYMENTS],
        asset_partition_key=extract_partition_key,
    )
    def reconcile() -> str:
        return """
        SELECT o.order_date, COUNT(*) AS order_count
        FROM analytics.daily_orders AS o
        LEFT JOIN analytics.daily_payments AS p
            ON o.order_id = p.order_id
           AND p.payment_date = CAST('{{ partition_key }}' AS DATE)
        WHERE o.order_date = CAST('{{ partition_key }}' AS DATE)
        GROUP BY o.order_date
        """

    reconcile()

# 2. Rollup horário-para-diário alinhado com uma fonte diária
with DAG(
    dag_id='daily_events_rollup',
    start_date=datetime(2026, 1, 1, tzinfo=UTC),
    schedule=align_hourly_to_daily_rollup(
        hourly_sources=[HOURLY_EVENTS],
        daily_sources=[DAILY_ORDERS],
        # Tolerância opcional: max_missing_hours=1 ou min_hours=22 (padrão WaitForAll)
    ),
    catchup=False,
) as rollup_dag:

    @sql.replace(
        DAILY_EVENTS_ROLLUP,
        source_table=[HOURLY_EVENTS, DAILY_ORDERS],
        asset_partition_key=extract_partition_key,
    )
    def rollup() -> str:
        return """
        SELECT DATE('{{ partition_key }}') AS event_date, COUNT(*) AS event_count
        FROM `example-analytics.analytics.hourly_events`
        WHERE DATE(event_hour) = DATE('{{ partition_key }}')
        GROUP BY event_date
        """

    rollup()
```

Veja `examples/partition_alignment_dag.py` para uma referência completa importável offline contendo produtoras (`daily_partition_schedule`, `hourly_partition_schedule`) e consumidoras alinhadas.

#### Eventos Atrasados, Ausentes e Duplicados

| Condição do evento | Comportamento em runtime |
|--------------------|--------------------------|
| **Eventos atrasados** (*late* / fora de ordem) | Um evento de uma partição anterior entra ou cria o `AssetPartitionDagRun` (APDR) pendente daquela chave específica de forma independente de dias mais novos, sem travar nem contaminar outras janelas. Se a partição já tiver disparado (por exemplo, com `MinimumCount`), a chegada tardia abre um novo APDR pendente sem mutar o `DagRun` já criado. |
| **Eventos ausentes** (*missing*) | Com `AssetAll` (`&`) e a política padrão `WaitForAll()`, qualquer fonte ou hora ausente mantém o APDR pendente (`created_dag_run_id IS NULL`), garantindo que janelas incompletas ou desalinhadas **nunca** disparem ou publiquem resultado downstream. Para tolerar faltas limitadas em rollups horários-para-diários, configure `MinimumCount` via `max_missing_hours` (ex.: `max_missing_hours=1` tolera até 1 hora ausente) ou `min_hours` (ex.: `min_hours=22`). |
| **Eventos duplicados** (*duplicate*) | Enquanto um APDR está pendente, o Airflow deduplica as chaves de origem registradas por asset usando um conjunto de chaves distintas — portanto, emitir a mesma hora duas vezes nunca satisfaz uma janela de 24 horas quando outra hora está faltando. Reemitir uma chave de partição *após* o consumo do APDR cria um novo APDR pendente, permitindo backfills pontuais e reprocessamentos intencionais. |

## Contratos de Schema

Um contrato de schema compara o schema de origem (resultado de uma consulta SQL, DataFrame ou arquivos do GCS) com o schema da tabela de destino antes da escrita e decide, de acordo com políticas explícitas, se a operação é compatível, precisa evoluir o destino, deve gerar apenas avisos ou deve falhar com `SchemaContractError`. Funciona em PostgreSQL, BigQuery e no carregamento GCS → PostgreSQL.

Por padrão, `schema_contract=None` preserva o comportamento existente (nenhuma validação de contrato é aplicada; a escrita se comporta como antes). Isso torna a adoção retrocompatível: você opta por um contrato por tabela ou por chamada.

### Onde configurar

- Na própria `Table`, via `Table(..., schema_contract=SchemaContract.strict())`.
- Por chamada, passando `schema_contract=...` diretamente para `PostgresBackend.execute_sql_to_table` / `PostgresBackend.write_dataframe`, `BigQueryBackend.execute_sql_to_table` / `BigQueryBackend.write_dataframe` e `load_gcs_to_postgres`.
- No BigQuery, também é possível informar o contrato em `BigQuerySubmitOptions(schema_contract=...)` para os fluxos de submissão durável (`submit_sql_to_table` e `submit_load_dataframe`).

Quando os dois lugares informam um contrato, o argumento explícito da chamada/submissão tem precedência sobre `Table.schema_contract`. Os contratos são avaliados quando a tabela de destino já existe; criar uma tabela nova segue sem diff de destino.

```python
from airsql import Table
from airsql.schema import SchemaContract

target = Table(
    conn_id='postgres_conn',
    table_name='analytics.orders',
    schema_contract=SchemaContract.compatible(),
)
```

### Políticas do `SchemaContract`

| Campo | Valores | Comportamento |
|---|---|---|
| `new_columns` | `fail`, `ignore`, `evolve` | Coluna na origem que não existe no destino: `fail` gera erro (`NEW_COLUMN`); `ignore` gera warning e ignora a coluna na escrita; `evolve` adiciona a coluna ao destino (`ALTER TABLE ... ADD COLUMN` no PostgreSQL / atualização de schema no BigQuery) e registra info. Se o DDL do destino for proibido (por exemplo, em `LoadReaderSafeReplace`), `evolve` vira erro. |
| `missing_columns` | `fail`, `allow_defaulted`, `allow_nullable`, `ignore` | Coluna do destino ausente na origem: `fail` gera erro para qualquer coluna ausente; `allow_defaulted` aceita apenas colunas com default/geradas como omissão informativa (`OMITTED_DEFAULTED_COLUMN`) e falha nas demais; `allow_nullable` aceita coluna anulável com warning (`MISSING_NULLABLE_COLUMN`), mantém defaulted como info e falha em coluna obrigatória; `ignore` rebaixa erros para warning. |
| `changed_columns` | `fail`, `safe_cast` | Tipo compatível por cast seguro: `safe_cast` aceita o cast lossless (info `TYPE_SAFE_CAST`) e projeta o valor para o tipo do destino; `fail` transforma até casts seguros em erro. Tipos incompatíveis sempre geram erro (`TYPE_INCOMPATIBLE`). |
| `nullability` | `strict`, `allow_widening`, `ignore` | `strict`: alargar `NOT NULL` → `NULLABLE` e estreitar `NULLABLE` → `NOT NULL` geram erro; `allow_widening`: alargar é info (`NULLABILITY_WIDENED`) e estreitar é erro (`NULLABILITY_NARROWED`); `ignore`: alargar é info e estreitar é warning. |
| `precision` | `strict`, `allow_widening`, `ignore` | `strict`: qualquer mudança de precisão/escala/comprimento gera erro; `allow_widening`: alargar é info (`PRECISION_WIDENED`) e reduzir é erro (`PRECISION_NARROWED`); `ignore`: alargar é info e reduzir é warning. |

Campos adicionais:

- `allow_column_reordering` (padrão `True`): se a ordem das colunas comuns diferir do destino, emite info `COLUMN_REORDERED`; com `False`, emite erro. A escrita projeta colunas por nome para tolerar reordenação.
- `type_overrides: dict[str, str]`: aplica um tipo declarado por coluna ao schema de origem antes de comparar (e ao criar colunas). É útil para arquivos CSV sem tipos explícitos ou para alinhar tipos entre dialetos, por exemplo `{'amount': 'NUMERIC(18,4)', 'updated_at': 'TIMESTAMPTZ'}`.
- `safe_casts: tuple[tuple[str, str], ...]`: pares `(origem, destino)` aceitos explicitamente como cast seguro além da lista embutida quando `changed_columns='safe_cast'`. Cada token compara com o nome/valor canônico, o tipo bruto ou o tipo parseado no dialeto correspondente — por exemplo `safe_casts=(('timestamptz', 'timestamp'),)`.
- Presets:
  - `SchemaContract.compatible()`: padrão compatível — `new_columns='ignore'`, `missing_columns='allow_defaulted'`, `changed_columns='safe_cast'`, `nullability='allow_widening'`, `precision='allow_widening'`, `allow_column_reordering=True`.
  - `SchemaContract.strict()`: `new_columns='fail'`, `missing_columns='allow_defaulted'`, `changed_columns='fail'`, `nullability='strict'`, `precision='strict'`. Atenção: por padrão o preset estrito ainda aceita colunas omitidas com default como info; para rejeitá-las use `SchemaContract.strict(missing_columns='fail')`.
  - `SchemaContract.evolve()`: `new_columns='evolve'` com os demais padrões compatíveis.
  - Todos os presets aceitam sobrescritas via kwargs, por exemplo `SchemaContract.evolve(changed_columns='fail')`.

Casts seguros embutidos (entre tipos canônicos, aplicáveis nos dois dialetos): `INT16` → `INT32`/`INT64`/`FLOAT32`/`FLOAT64`/`DECIMAL`/`BIGDECIMAL`; `INT32` → `INT64`/`FLOAT64`/`DECIMAL`/`BIGDECIMAL`; `INT64` → `DECIMAL`/`BIGDECIMAL`; `FLOAT32` → `FLOAT64`; `DECIMAL` → `BIGDECIMAL`; `DATE` → `TIMESTAMP`; `JSON` → `STRING`. Qualquer outro par exige `safe_casts` explícito ou `type_overrides`.

### Colunas omitidas com default vs. drift destrutivo

O contrato distingue dois casos diferentes quando uma coluna do destino não aparece na origem:

- **`OMITTED_DEFAULTED_COLUMN`** — a coluna do destino tem default (`DEFAULT`), é `BIGSERIAL`/`serial` (com `nextval`), é `GENERATED ... AS IDENTITY` ou é uma coluna gerada. A origem pode omiti-la sem perda: o destino preenche o valor default/gerado, e o `SchemaDiff` registra a coluna em `omitted_defaulted_columns` com severidade info (ou erro se `missing_columns='fail'`). No PostgreSQL, essa detecção vem de `pg_attribute.atthasdef`, `attidentity` e `attgenerated`.
- **`MISSING_NULLABLE_COLUMN`** — a coluna do destino é anulável, mas não tem default e está ausente na origem. Não há valor default; dependendo da política vira erro/warning.
- **`MISSING_REQUIRED_COLUMN`** — a coluna do destino é `NOT NULL` sem default e está ausente na origem. Isso é drift destrutivo (perderia dados obrigatórios) e é erro por padrão em todas as políticas, exceto `ignore` (onde vira warning).

### Precisão, escala e fuso horário

Para `DECIMAL`/`BIGDECIMAL`, o contrato compara separadamente os dígitos inteiros (`precision - scale`) e a escala. Exemplos com `NUMERIC`:

- `NUMERIC(10,2)` → `NUMERIC(18,4)`: widening (8 dígitos inteiros/2 decimais → 14/4). Em `precision='allow_widening'` gera info `PRECISION_WIDENED`; em `strict` gera erro.
- `NUMERIC(10,2)` → `NUMERIC(10,4)`: narrowing (os dígitos inteiros caem de 8 para 6, com risco de overflow na parte inteira), gera `PRECISION_NARROWED` — erro em `strict`/`allow_widening`, warning em `ignore`.
- `NUMERIC(18,4)` → `NUMERIC(10,2)`: narrowing (14/4 → 8/2), gera `PRECISION_NARROWED`.

A mesma lógica de relação (`equal`/`widened`/`narrowed`) vale para `VARCHAR`/`CHAR` (`max_length`): por exemplo `VARCHAR(50)` → `VARCHAR(100)` é widening e `VARCHAR(100)` → `VARCHAR(50)` é narrowing. Inteiros convertidos para `DECIMAL` também são verificados: `INT32` → `NUMERIC(10,2)` não cabe (8 dígitos inteiros < 10 necessários) e vira erro de precisão.

Sobre fuso horário, o contrato mantém tipos com e sem fuso como canônicos distintos:

- PostgreSQL `TIMESTAMP`/`TIMESTAMP WITHOUT TIME ZONE` → `CanonicalType.TIMESTAMP` (sem fuso); `TIMESTAMPTZ`/`TIMESTAMP WITH TIME ZONE` → `CanonicalType.TIMESTAMPTZ` (com fuso).
- BigQuery `DATETIME` → `CanonicalType.TIMESTAMP` (sem fuso); BigQuery `TIMESTAMP` → `CanonicalType.TIMESTAMPTZ` (instante UTC com fuso).

Assim, PostgreSQL `TIMESTAMP` ↔ BigQuery `DATETIME` e PostgreSQL `TIMESTAMPTZ` ↔ BigQuery `TIMESTAMP` são compatíveis entre si; trocar entre sem fuso e com fuso é `TYPE_INCOMPATIBLE`, a menos que você defina `changed_columns='safe_cast'` e declare explicitamente `safe_casts=(('timestamptz', 'timestamp'),)` no PostgreSQL ou `safe_casts=(('TIMESTAMP', 'DATETIME'),)` no BigQuery (ou use `type_overrides`). Nesse caso a conversão é responsabilidade sua; o AirSQL não inventa uma regra de fuso. Pares explícitos em `safe_casts` só têm efeito com `changed_columns='safe_cast'` (com `changed_columns='fail'` continuam sendo erro), e casts embutidos sensíveis a precisão (`INT` → `DECIMAL` e `DECIMAL` → `BIGDECIMAL`) continuam verificando limites a menos que `precision='ignore'`.

`DATE` → `TIMESTAMP` é um cast seguro embutido (info `TYPE_SAFE_CAST` em `changed_columns='safe_cast'`) e a escrita projeta `CAST` para o tipo do destino.

### BigQuery: evolução por modo de escrita

Com `new_columns='evolve'` no BigQuery, a forma de aplicar novas colunas depende do modo:

- `Append`: usa `schema_update_options=[ALLOW_FIELD_ADDITION]` nos jobs de carga/consulta para permitir que o novo campo seja adicionado ao schema do destino durante o append.
- `Replace(truncate=True)`: usa `WRITE_TRUNCATE`, que substitui o schema do destino pelo schema da nova origem/carga — não usa `ALLOW_FIELD_ADDITION`.
- `Merge` e `DeleteInsert`: quando compatíveis e com evolução, adicionam as novas colunas via `update_table` no cliente BigQuery, com campos anuláveis (`for_evolution=True` → modo `NULLABLE`). Se o cliente não expuser `update_table`, a evolução falha com `RuntimeError`.

Em todos os casos, cast seguro é aplicado projetando a coluna com `CAST` para o tipo do destino antes da escrita.

### Restrição sem DDL em `LoadReaderSafeReplace`

O carregamento GCS → PostgreSQL com `LoadReaderSafeReplace` (ou `replace_mode='reader_safe'` no operador) é um fluxo sem DDL no destino: `create_if_missing`, `create_if_empty` e `evolve_schema` são rejeitados de antemão. Com contrato de schema, a avaliação roda com `allow_target_ddl=False`: se `new_columns='evolve'` encontrar uma coluna nova na origem, o resultado é erro `NEW_COLUMN` ("requires adding to target, but target DDL is forbidden") — inclusive em `dry_run=True`, antes de qualquer escrita ou troca de snapshot. Ou seja, a requisição é rejeitada com segurança antes de tocar o destino.

### Dry-run e relatório de diff

Com `dry_run=True` e um contrato, você inspeciona o diff sem mutações:

- PostgreSQL SQL: executa em transação somente leitura (`SET LOCAL TRANSACTION READ ONLY`; ou savepoint revertido quando a tabela é de sessão e `backend.in_session` está ativo), usando `EXPLAIN` e sondagem de schema; DataFrame: infere o schema da entrada aplicando `timestamp_column` automático e `type_overrides`, sem criar/alterar tabela.
- BigQuery: usa job de consulta em modo dry-run (ou inferência do DataFrame) aplicando `timestamp_column` automático; não executa DDL nem escrita.
- `load_gcs_to_postgres`: abre transação somente leitura, verifica a existência do destino e compara o schema dos arquivos com o destino.

O retorno é um `OperationSummary` com `dry_run=True`, `validation_errors` e `validation_warnings` preenchidos a partir de `SchemaDiff.errors` e `SchemaDiff.warnings` (os warnings incluem mensagens de severidade `warning` e `info`, formatadas como `coluna: mensagem`). Nenhuma mutação, criação de coluna ou escrita acontece no dry-run.

Em uma escrita real (`dry_run=False`), se o diff tiver erros (`not diff.is_compatible`), a operação lança `SchemaContractError` (subclasse de `ValueError`) com os atributos `.diff` (`SchemaDiff`) e `.target` e a lista de erros na mensagem. A validação acontece antes de qualquer mutação destrutiva — truncar, deletar, substituir tabela ou adicionar colunas — e a transação é revertida em erro; assim, o destino permanece intacto em `Append`, `Replace(truncate=True)`, `Replace(truncate=False)`, `DeleteInsert`, `Merge` e nas estratégias do loader `LoadReplace`, `LoadReaderSafeReplace`, `LoadUpsert` e `LoadDeleteInsert`.

`SchemaDiff` expõe `changes`, `errors`, `warnings`, `is_compatible`, `format_report()`, `to_dict()`, `matched_columns`, `columns_to_add`, `ignored_source_columns`, `omitted_defaulted_columns`, `cast_columns` e `reordered`.

> **Nota (PostgreSQL + DataFrame + `Replace(truncate=False)`):** nesse caminho a tabela existente é removida e recriada a partir dos dtypes do pandas (bool → `BOOLEAN`, inteiro → `BIGINT`, float → `DOUBLE PRECISION`, datetime com fuso → `TIMESTAMPTZ` sem fuso → `TIMESTAMP`, demais → `TEXT`) mais `type_overrides` do contrato. Isso difere do caminho SQL, no qual a tabela existente mantém seu DDL e a escrita projeta `CAST` das colunas para o tipo do destino.

### Exemplos

**PostgreSQL — contrato estrito e override por chamada:**

```python
from airsql import Table, modes
from airsql.backends.postgres import PostgresBackend
from airsql.schema import SchemaContract, SchemaContractError

target = Table(
    conn_id='postgres_conn',
    table_name='analytics.orders',
    schema_contract=SchemaContract.strict(),
)
backend = PostgresBackend('postgres_conn')

try:
    backend.execute_sql_to_table(
        'SELECT id, amount, created_at FROM staging.orders',
        target,
        modes.Append(),
    )
except SchemaContractError as exc:
    print(exc.target)
    print(exc.diff.format_report())

# Override do contrato apenas nesta chamada:
backend.execute_sql_to_table(
    'SELECT id, amount, created_at, source FROM staging.orders',
    target,
    modes.Append(),
    schema_contract=SchemaContract.compatible(),
)
```

**PostgreSQL — dry-run com `validation_errors`/`validation_warnings` e `evolve`:**

```python
summary = backend.execute_sql_to_table(
    'SELECT id, amount, event_ts FROM staging.orders',
    target,
    modes.Append(),
    dry_run=True,
    schema_contract=SchemaContract.evolve(precision='strict'),
)

assert summary.dry_run is True
print(summary.validation_errors)
print(summary.validation_warnings)
# Nada foi criado, alterado ou escrito neste bloco.
```

**PostgreSQL — DataFrame com `timestamp_column` automático:**

```python
summary = backend.write_dataframe(
    df,
    target,
    modes.Append(),
    dry_run=True,
    timestamp_column='updated_at',
    schema_contract=SchemaContract.evolve(),
)
print(summary.validation_errors, summary.validation_warnings)
```

**BigQuery — evolve no Append, contrato estrito e dry-run:**

```python
from airsql import Table, modes
from airsql.backends.bigquery import BigQueryBackend, BigQuerySubmitOptions
from airsql.schema import SchemaContract

bq_target = Table(
    conn_id='bigquery_conn',
    table_name='analytics.orders',
    project='my-gcp-project',
    location='US',
    schema_contract=SchemaContract.evolve(),
)
bq = BigQueryBackend('bigquery_conn', location='US')

# Append com new_columns='evolve' usa ALLOW_FIELD_ADDITION nos jobs.
bq.execute_sql_to_table(
    'SELECT id, amount, event_ts FROM staging.orders',
    bq_target,
    modes.Append(),
)

# Fluxo durável com contrato explícito nas opções:
handle, job = bq.submit_sql_to_table(
    'SELECT id, amount, event_ts FROM staging.orders',
    bq_target,
    modes.Append(),
    options=BigQuerySubmitOptions(schema_contract=SchemaContract.strict()),
)

# Dry-run de DataFrame com timestamp automático:
summary = bq.write_dataframe(
    df,
    bq_target,
    modes.Append(),
    dry_run=True,
    timestamp_column='loaded_at',
    schema_contract=SchemaContract.strict(),
)
print(summary.validation_errors, summary.validation_warnings)
```

**GCS → PostgreSQL (`load_gcs_to_postgres`) — strict/evolve e inspeção dry-run:**

```python
from airsql import modes
from airsql.schema import SchemaContract, SchemaContractError
from airsql.transfers.gcs_postgres import load_gcs_to_postgres

# Carga strict: exibe avisos de validação em caso de sucesso ou lança
# SchemaContractError antes do COPY em caso de drift.
strict_summary = load_gcs_to_postgres(
    'postgres_conn',
    'google_cloud_default',
    'analytics.orders',
    'my-bucket',
    'orders/*.parquet',
    modes.LoadAppend(),
    modes.RequireExisting(),
    schema_contract=SchemaContract.strict(),
)
print(strict_summary.validation_warnings)

# Inspeção sem mutações: o summary informa erros/avisos do contrato.
summary = load_gcs_to_postgres(
    'postgres_conn',
    'google_cloud_default',
    'analytics.orders',
    'my-bucket',
    'orders/*.parquet',
    modes.LoadAppend(),
    modes.RequireExisting(),
    dry_run=True,
    schema_contract=SchemaContract.strict(),
)
print(summary.validation_errors, summary.validation_warnings)

# Evolução de schema em carga normal:
load_gcs_to_postgres(
    'postgres_conn',
    'google_cloud_default',
    'analytics.orders',
    'my-bucket',
    'orders/*.parquet',
    modes.LoadAppend(),
    modes.RequireExisting(),
    schema_contract=SchemaContract.evolve(),
)

# LoadReaderSafeReplace: DDL é proibido no destino, então evolve é rejeitado
# antes de tocar a tabela (inclusive no dry_run).
try:
    load_gcs_to_postgres(
        'postgres_conn',
        'google_cloud_default',
        'analytics.orders',
        'my-bucket',
        'orders/*.parquet',
        modes.LoadReaderSafeReplace(),
        modes.RequireExisting(),
        schema_contract=SchemaContract.evolve(),
    )
except SchemaContractError as exc:
    print(exc.diff.errors)
```

## Validação em Staging Antes da Publicação

Em operações de substituição (`SQLReplaceOperator`, `SQLToTableOperator` com `modes.Replace` e `@sql.replace`), você pode habilitar a validação em staging para materializar o novo snapshot em uma tabela candidata isolada por tentativa, executar portões de qualidade antes de tocar a tabela viva e promover somente se tudo passar.

### Mapeamento Virtual-para-Físico

Checks de pré-publicação que referenciam a tabela lógica de destino têm suas referências redirecionadas automaticamente para a tabela candidata antes da execução:

- **Reescrita AST com `sqlglot` (primária):** quando `sqlglot` está disponível, `bind_check_sql_to_candidate` reescreve as referências via AST preservando aliases implícitos, usando `pg_temp` explícito para tabelas temporárias de sessão no PostgreSQL e sem forçar `'public'` quando o alvo não é qualificado ou pertence a outro schema.
- **Fallback lexer *core-safe*:** quando `sqlglot` não está presente, um tokenizador consciente da sintaxe SQL reescreve referências em `FROM`/`JOIN` preservando CTEs (`WITH`), literais de string, *dollar-quoting* (`$$...$$` / `$tag$...$tag$`), comentários (`--`, `/* ... */`, `#` no BigQuery) e aliases implícitos.
- **Variáveis e arquivos SQL:** em `render_staged_check_sql`, as variáveis `{{ table }}`, `{{ source_table }}`, `{{ candidate }}`, `{{ candidate_table }}`, `{{ target }}` e `{{ target_table }}` (além de variáveis `Table` em `File`, `sql_file` e `template_vars`) são vinculadas à candidata na fase `pre_publish` e ao destino vivo na fase `post_publish`.

### Separação Explícita entre `pre_publish` e `post_publish_checks`

- As fases `pre_publish` (`checks`) e `post_publish` (`post_publish_checks`, *opt-in*) são estritamente separadas; passar um check marcado com `post_publish_check` em `checks` ou `pre_publish_check` em `post_publish_checks` falha imediatamente com `ValueError`.
- `post_publish_checks` executam somente após a promoção, diretamente sobre a tabela viva de destino.
- Se um check pós-publicação falhar (`StagedCheckFailedError`), estourar o prazo (`StagedCheckTimeoutError`) ou levantar qualquer erro (`StagedValidationError`), a exceção preserva `promoted=True` e anexa o `publish_result` completo (também gravado em `op.last_staged_result`), mantendo auto-outlets suprimidos para não sinalizar sucesso a consumidores downstream.

### Isolamento por Tentativa e Limpeza Garantida

- Cada execução gera um `AttemptStagingIdentity` a partir de `(dag_id, run_id, task_id, map_index, try_number)` somado a um nonce aleatório, produzindo um token SHA-256 de 16 caracteres.
- `build_candidate_table` nomeia a candidata como `_airsql_stg_<slug>_<token>`, respeitando o limite de `<= 63` bytes para identificadores no PostgreSQL (`_PG_SLUG_MAX = 28`).
- A limpeza da tabela candidata ocorre em bloco `finally` tanto no sucesso quanto em erro, timeout, aprovação obsoleta ou conflito concorrente (com `cleanup_on_failure=True` por padrão), e todas as mensagens de erro, resultados serializados e logs de limpeza passam por `redact_secret_text` para redatar segredos.

### Identidade Estável no PostgreSQL vs. Promoção Atômica no BigQuery

| Aspecto | PostgreSQL | BigQuery |
|---|---|---|
| Estratégia padrão (`'auto'` / `'in_place'` / `reader_safe`) | Preserva OID, views dependentes, *foreign keys*, grants e índices com `DELETE`/`TRUNCATE` + `INSERT` transacional sob advisory lock; mutação concorrente ou mudança de OID lança `ConcurrentSnapshotReplaceError`. | Materializa a candidata em `staging_dataset` (ou no dataset de destino) preservando `partition_by`, `partition_type`, `cluster_by`, `location` e `schema_fields`. |
| Estratégia `'swap'` (*opt-in*) | Permitida apenas para `Replace(truncate=False, reader_safe=False)` (rejeita `reader_safe=True` ou `truncate=True` com `ValueError`); materializa o schema completo (`project_to_target=False`) e descarta o backup via `DROP TABLE` sem `CASCADE`. | Não aplicável como swap de rename; o BigQuery utiliza `bigquery_atomic` por cópia. |
| Contrato de schema e promoção | Valida o contrato antes de promover (com projeção alinhada no caminho `in_place`). | Avalia `SchemaContract` com `allow_target_ddl=False`, captura `exists`, `etag`, `modified` e `created` antes da validação, verifica conflitos na promoção (`ConcurrentSnapshotReplaceError`) e promove atomicamente por cópia com `WRITE_TRUNCATE`. |

### Integração `#86` com `ApprovalToken` e `ExecutionPlanFingerprint`

Quando `approval_token` é configurado, `verify_staged_approval` verifica a integridade do token (checksum sem chave por padrão, ou assinatura HMAC-SHA256 opcional quando `approval_secret_key` é fornecido), a validade/vínculo de execução e a correspondência com o `ExecutionPlanFingerprint` (`#86`) **após** a conclusão dos checks pré-publicação e **antes** de modificar o alvo ativo. Qualquer falha de verificação, divergência de plano ou expiração levanta `StaleApprovalError` sem tocar na tabela de destino.

### Contrato de `Asset` Lógico e Zero Falso Update

O `Asset` lógico canônico (`airsql://database/<conn_id>/<fq_table>`) e as métricas de `outlet_events` obedecem à regra de zero falso update:

- Tabelas candidatas de staging (`_airsql_stg_*`) **nunca** são emitidas como `Asset`s.
- Auto-outlets são suprimidos antes de iniciar o staging e permanecem suprimidos em falhas de check, timeout, erro de contrato, aprovação obsoleta, conflito concorrente ou falha em `post_publish_checks`.
- Apenas a conclusão integral com sucesso (materialização + `pre_publish` + aprovação + promoção + `post_publish_checks`) publica o evento do `Asset` lógico de destino.

## Cursores Incrementais Duráveis e Lookback

O AirSQL oferece cursores incrementais duráveis com *fencing* em `airsql.cursors` ao lado de helpers de predicados *stateless* em `lookback_where` (`airsql.transfers`). Ambos integram-se diretamente ao `SQLToTableOperator` e aos 8 decorators de escrita `@sql.*` sem adicionar nenhum decorator novo (o inventário de `@sql.*` permanece em **17**).

### 1. Regra *Stateless-First*

Prefira `lookback_where` baseado em intervalos sem estado sempre que os dados de origem estiverem alinhados aos intervalos do Airflow e não houver necessidade de manter estado de watermark entre execuções:

```python
from airsql.transfers import lookback_where

where_sql = lookback_where(
    'updated_at',
    start_date='{{ data_interval_start }}',
    end_date='{{ data_interval_end }}',
    dialect='postgres',
)
# Ou janela deslizante: lookback_where('event_date', lookback_days=3, dialect='bigquery')
```

Use `CursorSpec` / `IncrementalCursor` duráveis somente quando as execuções precisarem lembrar o último watermark confirmado entre execuções (por exemplo, IDs monotonicamente crescentes, cadências de chegada irregulares, critérios compostos de desempate ou tabelas *append-only* sem intervalos de agendamento confiáveis).

!!! note "Por que XCom e `task_state_store` não são cursores incrementais compartilhados"
    Os XComs do Airflow e o `task_state_store` do Airflow 3 (`airsql._recovery.TaskStateCheckpointStore`) têm escopo restrito a uma única instância de task / `DagRun` `(dag_id, run_id, task_id, map_index)` para repasse intra-execução e recuperação de jobs externos. Nenhum dos dois fornece um watermark compartilhado entre `DagRun`s sequenciais, com escopo de proprietário e proteção monotônica por *fencing*.

### 2. Propriedade Explícita e Contrato de Schema

- **`CursorOwnership` e `CursorSpec`:** todo `CursorSpec(name=..., column=..., owner=...)` vincula o cursor a um proprietário explícito (`str` ou `CursorOwnership(dag_id=..., task_id=..., target=..., owner_id=...)`, também construído via `CursorOwnership.for_task(...)` ou `CursorOwnership.from_context(...)`). `CursorOwnership.canonical()` gera uma string JSON canônica determinística (`json.dumps(..., sort_keys=True, separators=(',', ':'))`) para que DAGs, tasks ou destinos distintos não compartilhem nem sobrescrevam um cursor silenciosamente; divergências de propriedade levantam `CursorOwnershipError`.
- **Contrato de tipo de valor (`value_type`):** cursores suportam `'timestamp'` (normalizado para strings ISO-8601 em UTC), `'date'` (`YYYY-MM-DD`), `'int'` (inteiros não booleanos) e `'string'` (strings seguras não vazias; `lookback` e `max_lateness` não são suportados para `'string'`).
- **Inicialização (`initial_value`):** quando ainda não existe valor persistido, `initial_value` define um limite inferior inclusivo (`>=`) na primeira execução.
- **Rejeição de drift de schema:** registros persistidos `CursorRecord` armazenam `(column, value_type)`. Qualquer incompatibilidade em relação ao `CursorSpec` levanta `CursorConfigurationError` em vez de ler ou avançar sob um schema incompatível.

### 3. Sobreposição de Lookback, Tratamento de Empates e Políticas de Chegada Tardia

| Política / Campo | Comportamento |
|------------------|---------------|
| **`lookback`** | Sobreposição opcional subtraída do watermark armazenado (`timedelta` para `'timestamp'`, `timedelta` não negativo de dias inteiros ou `int` em dias para `'date'`, `int` não negativo para `'int'`). Limites inferiores são fixados no mínimo em `initial_value`, e watermarks persistidos avançam monotonicamente sem regredir. |
| **`tie_policy='inclusive'`** | Padrão (`>=`). Relê empates na fronteira com segurança quando combinado a modos idempotentes (`Merge`, `DeleteInsert` ou `Replace`). (Combinar `lookback` não nulo ou `'inclusive'` com `Append` registra um aviso.) |
| **`tie_policy='strict'`** | Usa `>` estrito em `column`. Rejeita `lookback` diferente de zero com `CursorConfigurationError`. |
| **`tie_policy='composite'`** | Exige `tie_column` (distinta de `column`) e emite `(col > v OR (col = v AND tie_col > tv))` para PostgreSQL e BigQuery. Aplicada **somente** a execuções progressivas em regime contínuo quando `previous_tie_value` está presente — nunca vaza para janelas `is_backfill`, `lookback_applied`, `is_initial` ou `is_duplicate_retry`. |
| **`late_arrival_policy` + `max_lateness`** | Avalia `observation.min_value` contra `current_value - max_lateness` (com `max_lateness` usando `lookback` por padrão): `'reprocess_window'` (padrão) e `'warn'` registram um aviso; `'ignore'` é silenciosa; `'fail'` aborta o lease sem avançar e levanta `LateArrivalError`. |
| **`advance_on_empty`** | O padrão é `False`, mantendo o watermark armazenado e `last_run_id`/`last_window_*` inalterados quando uma execução carrega 0 linhas ou não observa `max_value`. Definir `advance_on_empty=True` avança para `window.upper_bound` apenas quando um `upper_bound` explícito é informado. |

### 4. Avanço Somente Após Publicação Confirmada, Proteção Contra Concorrência e Fencing CAS

- **Somente após publicação confirmada:** cursores progressivos avançam **apenas** após o sucesso da escrita (ou após `execute_complete()` finalizar um job BigQuery deferrable). Cursores nunca avançam em `dry_run=True`, falhas de escrita, falhas de validação em staging (inclusive em `post_publish_checks`) ou `AirflowSkipException` — em vez disso, leases ativos são abortados de forma limpa.
- **Leases e tokens de fencing:** `CursorManager.begin_run()` adquire um `CursorLease` com prazo limitado (`lease_ttl`, padrão de 1 hora) e incrementa tanto `version` quanto um `fencing_token` monotônico. Execuções concorrentes enquanto um lease não expirado estiver retido levantam `CursorConcurrencyError`; divergências de versão ou *fencing* em *compare-and-swap* (CAS) levantam `CursorConflictError` (impedindo que escritores zumbis confirmem após perda de lease ou reset). Um retry do **mesmo** `run_id` e proprietário com `try_number` maior pode retomar o lease da tentativa anterior após uma queda de worker.
- **Stores (`CursorStore`):** `InMemoryCursorStore` oferece um store em memória *thread-safe* para testes e execuções em processo único. `AirflowVariableCursorStore` persiste registros JSON canônicos em Airflow Variables usando um lock local de processo e verificação de leitura após escrita (*read-after-write*). Como o RPC de `Variable` do Airflow 3 Task SDK não expõe *compare-and-swap* atômico no servidor entre processos de worker independentes, `AirflowVariableCursorStore` fornece **CAS *best-effort***; configure `max_active_runs=1` na DAG ou forneça um `CursorStore` respaldado por banco de dados quando linearizabilidade distribuída entre múltiplos escritores for exigida.
- **Políticas de retry duplicado (`duplicate_retry_policy`):** quando `record.last_run_id` corresponde ao `run_id` de entrada: `'replay_window'` (padrão) adquire um lease e reprocessa `last_window_lower..last_window_upper`; `'noop'` ignora a escrita duplicada, suprime auto-outlets do AirSQL e conclui sem avançar; `'fail'` levanta `DuplicateCursorRunError`.

```python
from datetime import timedelta

from airflow.sdk import DAG

from airsql import Table, sql
from airsql.cursors import CursorOwnership, CursorSpec, IncrementalCursor

orders_spec = CursorSpec(
    name='orders_pg_to_bq',
    column='updated_at',
    owner=CursorOwnership.for_task(
        dag_id='orders_sync',
        task_id='merge_orders',
        target='analytics.orders',
    ),
    value_type='timestamp',
    initial_value='2026-01-01T00:00:00Z',
    lookback=timedelta(minutes=15),
    tie_policy='composite',
    tie_column='order_id',
)

orders_cursor = IncrementalCursor(
    spec=orders_spec,
    upper_bound='{{ data_interval_end }}',
)


@sql.merge(
    output_table=Table(conn_id='postgres_conn', table_name='analytics.orders'),
    conflict_columns=['order_id'],
    source_conn='postgres_conn',
    cursor=orders_cursor,
)
def merge_orders():
    return """
    SELECT order_id, updated_at, total_amount
    FROM raw.orders
    WHERE {{ cursor_where }}
    """
```

### 5. Backfills Isolados e Reset Explícito

- **Isolamento de backfill (`BackfillRange` e `detect_backfill_range`):** passar `IncrementalCursor(..., backfill=BackfillRange(...))` ou executar um backfill do Airflow (`run_type == 'backfill'` ou `run_id` começando com `'backfill__'` quando `detect_airflow_backfill=True`) resolve uma `CursorWindow(is_backfill=True)` isolada sem adquirir lease progressivo (`fencing_token=0`), sem conflitar com execuções progressivas ativas e sem modificar o watermark progressivo armazenado. `detect_backfill_range()` falha de forma fechada com `CursorConfigurationError` se `data_interval_start` ou `data_interval_end` estiver ausente ou se `value_type` for `'int'` ou `'string'` (passe um `BackfillRange` explícito nesses casos).
- **Reset explícito (`reset_cursor` / `CursorManager.reset`):** retroceder ou limpar um cursor exige um `reason` não vazio, verifica a propriedade e garante que nenhum lease não expirado esteja ativo (a menos que `force=True`), limpa `last_run_id` / `last_window_*` / `active_lease`, incrementa `reset_count` e eleva tanto `version` quanto `fencing_token` para *fencing* anti-ABA contra zumbis.

### 6. Guia de Recuperação para Destinos Não Atômicos

Como escritas no warehouse e confirmações no `CursorStore` vivem em sistemas separados sem commit em duas fases (2PC), duas janelas de falha podem ocorrer:

1. **Queda antes do commit do cursor (escrita parcial ou total no destino, cursor não avançado):** o lease permanece ativo até `lease_ttl` expirar (ou é retomado pelo próximo `try_number` do mesmo `run_id`). No retry, o cursor reprocessa a janela não avançada — seguro e *at-least-once* com `Merge`, `DeleteInsert` ou `Replace`. Para `Append` não idempotente, deduplicar no destino ou excluir a janela parcial antes de reexecutar.
2. **Queda após o commit do cursor (escrita no destino e commit do cursor bem-sucedidos, worker morreu antes de o Airflow marcar a task como `SUCCESS`):** detectada porque `record.last_run_id == run_id`. Escolha `duplicate_retry_policy` de acordo com o destino: `'replay_window'` para `Merge`/`DeleteInsert`/`Replace` idempotentes, `'noop'` para ignorar a escrita duplicada em `Append` (suprimindo auto-outlets duplicados) ou `'fail'` (`DuplicateCursorRunError`) para exigir reconciliação manual.

**Checklist de reconciliação para operadores:**

1. Inspecione o estado persistido via `record = store.get(cursor_name)` (`value`, `last_run_id`, `last_window_lower`, `last_window_upper`, `last_rows_loaded`, `active_lease`, `version`, `fencing_token`).
2. Compare `last_window_lower`..`last_window_upper` com a tabela de destino (deduplique ou exclua linhas duplicadas/parciais em destinos `Append`).
3. Execute um `BackfillRange(start=..., end=...)` isolado para reparar fatias históricas ausentes sem tocar no cursor progressivo, ou chame `reset_cursor(spec, store=store, to_value=..., reason='...')` para mover o watermark progressivo explicitamente (aguarde `active_lease.expires_at` ou passe `force=True` somente após confirmar que o worker anterior encerrou).

## Arquivos e Templates

O AirSQL usa objetos `File` para gerenciar arquivos SQL com suporte a templates Jinja.

### Localização dos Arquivos

Arquivos SQL podem ficar em vários lugares:

- Caminhos absolutos
- Relativos ao diretório da DAG que faz a chamada
- Nos caminhos de busca configurados (`dags/git_sql`, `sql/`, `dags/sql`)

### Variáveis de Template

Os templates podem usar variáveis de:

- Argumentos da função
- Variáveis de template fornecidas explicitamente
- Contexto de execução (*runtime context*)

```python
@sql.query(
    output_table=Table(conn_id='postgres_conn', table_name='reports.daily_summary'),
    source_conn='postgres_conn',
    sql_file='queries/daily_report.sql',
    region='us-west',  # Disponível no template como {{ region }}
    environment='production',
)
def daily_report(date_param):  # Disponível no template como {{ date_param }}
    # Variáveis passadas para o template:
    # - date_param (do argumento da função)
    # - region (do decorator)
    # - environment (do decorator)
    pass
```

### Resolução por Versão de DAG Bundle

No Airflow 3, o AirSQL resolve arquivos SQL, templates Jinja, manifestos JSON e artefatos compilados em relação à raiz e à `bundle_version` do `DagRun` ativo, preservando o isolamento entre deploys sem exigir imports diretos de provedores específicos:

- **Superfície Task SDK nos workers:** `resolve_active_bundle()` extrai o objeto de bundle do argumento explícito `bundle` ou do contexto de execução na ordem `context['bundle']`, `context['bundle_instance']`, `context['ti'].bundle_instance` (ou `context['task_instance'].bundle_instance`) e `context['dag_run'].bundle_instance`.
- **Superfície servidor/manager:** quando nenhuma instância está anexada diretamente ao contexto, `dag.bundle_name` (ou `dag_run.bundle_name` / `context['bundle_name']`) e `dag_run.bundle_version` (ou `context['bundle_version']` / `dag.bundle_version`) são resolvidos de forma *lazy* via `DagBundlesManager.get_bundle(name=..., version=...)`.
- **Inferência por `dag.fileloc` / `dag.relative_fileloc`:** usada apenas como fallback quando o bundle não está configurado no `DagBundlesManager` (`ValueError`) e nenhuma versão foi fixada — **nunca** quando `bundle_version` está fixada.

#### Bundles Git versionados vs. backends não versionados

O pacote `airflow.providers.git` é opcional: o AirSQL interage exclusivamente com o contrato público `BaseDagBundle` / `BundleVersion` / `DagBundlesManager` do Airflow 3 (suportando qualquer subclasse compatível de `BaseDagBundle`).

| Aspecto | `GitDagBundle` / `BaseDagBundle` versionado | `LocalDagBundle` / backend não versionado |
|---|---|---|
| `supports_versioning` | `True` | `False` |
| Fixação de versão (`dag_run.bundle_version`) | Fixada e validada contra `declared_version`, `current_version` e manifesto | Rejeitada com `BundleVersionMismatchError` |
| Isolamento `Run A -> deploy B -> retomada de A` | Cada `DagRun` resolve na raiz da sua própria `bundle_version`, isolada de deploys posteriores | Lê sempre a raiz atual sem versionamento |
| Arquivos ausentes (sem manifesto) | `resolve_sql_path` falha fechado com `BundleResourceNotFoundError`, sem vazar para `CWD` ou `caller_dir` externo | `resolve_sql_path` faz fallback limpo para `caller_dir`, `extra_search_dirs` absolutos e diretórios padrão (`dags/git_sql`, `sql`, `dags/sql`) |
| Versão fixada solicitada | Deve coincidir com a versão ativa e o manifesto | Rejeita imediatamente com `BundleVersionMismatchError` |

#### Preservação de caminhos explícitos e confinamento

- `resolve_sql_path(..., context=..., bundle=...)` chama `resolve_bundle_path(..., allow_external_absolute=True)` para preservar `file_path` absoluto explícito e `base_path` absoluto explícito fornecidos por você, mantendo buscas relativas sem `base_path` isoladas dentro de bundles versionados.
- `resolve_bundle_path()` e `ActiveBundle.resolve_path()` usam `allow_external_absolute=False` por padrão, impondo confinamento estrito dentro de `bundle.root` tanto para o recurso alvo quanto para `base_path`.
- Escapes por symlink e traversal `..` em arquivos SQL, `manifest_path` ou `compiled_path` sempre levantam `BundlePathTraversalError`.

#### Pareamento e validação de SQL + manifestos/artefatos compilados

Os operadores SQL (`BaseSQLOperator` e subclasses, `SQLCheckOperator`, `_SQLExportOperator`) e os decorators `@sql.*` SQL aceitam `bundle_manifest`, `require_manifest_version` e `prefer_compiled_sql` (mantendo o total de 17 decorators `@sql.*`), enquanto `File` aceita `manifest_path`, `require_manifest_version` e `prefer_compiled`.

O manifesto é um arquivo JSON UTF-8 no mesmo bundle, com cabeçalho opcional (`bundle_name`, `bundle_version`, `metadata`) e um mapa `artifacts` indexado pelo caminho POSIX relativo à raiz do bundle:

```json
{
  "bundle_name": "analytics",
  "bundle_version": "2026.01.15+abc123",
  "artifacts": {
    "sql/daily_orders.sql": {
      "sha256": "<64 hex chars>",
      "compiled_path": "compiled/daily_orders.sql",
      "compiled_sha256": "<64 hex chars>",
      "metadata": { "dialect": "postgres" }
    }
  }
}
```

A validação aplica regras estritas:

- `sha256` e `compiled_sha256` devem ser digests hexadecimais de 64 caracteres (valores vazios, malformados ou divergentes levantam `BundleArtifactMismatchError`).
- `compiled_sha256` órfão sem `compiled_path` é rejeitado com `BundleArtifactMismatchError`.
- Campos `metadata` nas entradas de `artifacts` que não sejam um objeto JSON são rejeitados com `BundleArtifactMismatchError`.
- Metadados `version_data` conflitantes (entre `get_current_version()` e `version_data`, ou em desacordo com `bundle_version` / `bundle_name`) são rejeitados antes do merge (`BundleVersionMismatchError` / `BundleArtifactMismatchError`).
- Passar `File.manifest_path` e `bundle_manifest` com valores diferentes após normalização via `Path` levanta `ValueError`.

| Exceção | Herança | Quando é levantada |
|---|---|---|
| `BundleResolutionError` | `RuntimeError` | Erro base quando o bundle não pode ser resolvido ou o objeto de bundle não é suportado. |
| `BundleVersionMismatchError` | `BundleResolutionError`, `ValueError` | Conflito entre versões ativa, fixada, declarada ou do manifesto, ou versão fixada em backend não versionado. |
| `BundleArtifactMismatchError` | `BundleResolutionError`, `ValueError` | JSON inválido, conflito de `bundle_name`, entrada ausente exigida, `metadata` inválido ou digest SHA-256 inválido/divergente. |
| `BundlePathTraversalError` | `BundleResolutionError`, `ValueError` | Traversal `..` ou symlink que escapa da raiz do bundle (ou `base_path` permitido). |
| `BundleResourceNotFoundError` | `BundleResolutionError`, `FileNotFoundError` | Raiz do bundle, arquivo SQL, manifesto ou artefato compilado inexistente. |

#### Zero consultas a bancos/warehouses e zero I/O em parse time

- `BaseHook.get_connection()`, hooks de warehouse e `DagBundlesManager` nunca são chamados durante o parsing da DAG; arquivos SQL, manifestos e artefatos compilados são lidos de forma *lazy* apenas em tempo de renderização/execução da task.
- `last_active_bundle` e `last_bundle_artifact` permanecem `None` no parse time e são limpos (`None`) ao alternar para SQL inline (em SQL inline com `bundle_manifest`, `last_active_bundle` registra o bundle validado e `last_bundle_artifact` permanece `None`).
- `SQLTransformationDefinition.to_dict()` omite `manifest_path` quando `None`, preservando serialização byte-idêntica para definições sem manifesto.

#### Exemplos

```python
from airsql import File, Table, sql
from airsql.bundles import BundleLookupOptions, render_bundle_template

orders_out = Table(conn_id='postgres_conn', table_name='reports.daily_orders')


@sql.query(
    output_table=orders_out,
    source_conn='postgres_conn',
    sql_file='sql/daily_orders.sql',
    bundle_manifest='manifest.json',
    require_manifest_version=True,
    prefer_compiled_sql=True,
)
def daily_orders(ds: str):
    pass


@sql.query(output_table=orders_out, source_conn='postgres_conn')
def daily_orders_file():
    return File(
        'sql/daily_orders.sql',
        variables={'region': 'br'},
        manifest_path='manifest.json',
        require_manifest_version=True,
        prefer_compiled=True,
    )


def render_in_custom_task(context):
    return render_bundle_template(
        'sql/daily_orders.sql',
        variables={'ds': '2026-01-15'},
        context=context,
        manifest_path='manifest.json',
        options=BundleLookupOptions(
            require_manifest_version=True,
            prefer_compiled=True,
        ),
    )
```

## Conexões

O AirSQL aproveita o sistema de gerenciamento de conexões do Airflow. Defina conexões na interface do Airflow ou nos arquivos de configuração.

### Bancos de Dados Suportados

Backends de banco de dados suportados atualmente:

- PostgreSQL
- BigQuery
- Google Cloud Storage (para transferências)

### Configuração de Conexões

As conexões devem ser configuradas com as credenciais apropriadas para cada tipo de banco de dados. O AirSQL detecta automaticamente o tipo de conexão com base no campo `conn_type`.

## Definições Lógicas de Transformação

Tanto os decorators `@sql.*` quanto os operadores diretos compartilham um modelo lógico imutável de `airsql.definition`. `op.definition` (ou `get_sql_definition(target)` para operadores, `XComArg`s e stubs de decorator) retorna um `SQLTransformationDefinition` congelado (*frozen*) que descreve:

- `operation` (`write`, `ddl`, `dataframe`, `records`, `scalar` ou `check`)
- `provider`: `StaticSQL` (SQL inline), `SQLFileSource` (arquivo SQL preguiçoso) ou `CallableSQL` (callable avaliado em tempo de execução)
- `source_conn`, `inputs` deduplicados (entradas `TableInput`) e `output`
- `write_mode` (`Append`, `Replace`, `Merge` etc.), `policy` (`ExecutionPolicy`), `timestamp_column` e `as_dict`
- `parameter_names` ordenados (apenas nomes, nunca os valores dos parâmetros)

`to_dict()` é seguro para JSON e exclui kwargs de operadores do Airflow, valores secretos/de parâmetros, caminhos de resolução do host (`caller_dir`/`search_dirs`) e consultas a conexões. `inspect_static()` (ou `inspect_static(target)`) retorna um `StaticSQLInspection` sem ler arquivos nem conectar: SQL inline reporta `sql_status='static'` com `is_resolved=True` (e `has_templates`), enquanto arquivos SQL reportam `sql_status='file'` e callables dinâmicos reportam `sql_status='unresolved'`; ambos permanecem com `is_resolved=False` e incluem um `unresolved_reason`.

```python
from airsql.definition import get_sql_definition, inspect_static
from airsql.operators import SQLQueryOperator

op = SQLQueryOperator(task_id='load', sql='SELECT 1', source_conn='postgres_conn')
get_sql_definition(op) is op.definition  # True
inspect_static(op).sql_status  # 'static'
```

## Planejamento Cross-Engine, Guarda de Dialeto e Pushdown

O AirSQL constrói um plano de execução cross-engine offline sobre a definição lógica quando você vincula fontes nomeadas com `sources={...}` e informa explicitamente `execution_engine` (além dos opcionais `authored_dialect` e `execution_dialect`):

- **Guarda de tradução de dialeto:** Quando `authored_dialect` e `execution_dialect` são iguais, o SQL é preservado literalmente sem importar `sqlglot`. Traduções entre dialetos operam em modo *fail-closed* e são recusadas se a equivalência não for comprovada nas 7 categorias de divergência semântica (`integer_division`, `decimal_precision`, `timezone`, `null_ordering`, `text_comparison`, `cast` e `json`), além de `dialect_syntax` e `unproven_construct` para recursos estruturais ou não suportados.
- **Poda de projeção e pushdown seguro de predicados:** Com schemas conhecidos, as colunas obrigatórias são mantidas em todas as cláusulas referenciadas, enquanto predicados nunca são empurrados para o lado anulável de outer joins nem através de barreiras de cláusula (como `GROUP BY`, `HAVING`, `LIMIT`, `DISTINCT`, `QUALIFY`, agregações, janelas ou operações de conjunto).
- **Explain offline e padrões *fail-closed*:** `.operator.explain(sql=...)` e `plan_execution(...)` não fazem I/O de rede nem consultam conexões do Airflow, mantêm `allow_callable=False` por padrão para nunca executar callables do usuário e aplicam `default_cross_engine_policy()` (*fail-closed*, sem fallback implícito para pandas ou execução local). Todo plano carrega um `ExecutionPlanFingerprint` (`#86`), e `to_dict()`/`explain()` redatam segredos via `redact_secrets`.
- **Estimativa remota de custo opcional:** O planejamento offline nunca executa dry runs remotos (`remote_cost_estimated=False`). Anexe estimativas de provedor separadamente com `estimate_plan_cost` e uma implementação de `RemoteCostEstimator`.

```python
from airsql import Table, sql

orders = Table(conn_id='pg_default', table_name='raw.orders', db_type='postgres')
out = Table(
    conn_id='bq_default',
    table_name='ds.summary',
    project='my-project',
    location='us-central1',
    db_type='bigquery',
)


@sql.query(
    output_table=out,
    source_conn='pg_default',
    sources={'orders': orders},
    execution_engine='bigquery',
    authored_dialect='postgres',
    execution_dialect='bigquery',
)
def build_summary():
    return 'SELECT order_id, amount FROM orders'


plan = build_summary().operator.explain(
    sql="SELECT order_id, amount FROM orders WHERE status = 'paid'"
)
assert (
    plan.is_allowed is False
)  # política padrão fail-closed nega movimentação não aprovada
```

Veja a [Referência da API do Planejador](reference/planner.md) para a API completa, opções de política e regras de pushdown.

## Decorators vs Operadores Diretos

O AirSQL oferece duas formas de criar operadores:

1. **Decorators** - Abordagem de mais alto nível e mais pythônica
2. **Operadores Diretos** - Abordagem de mais baixo nível com instanciação explícita de classe

### Abordagem com Decorators

```python
@sql.query(
    output_table=Table(conn_id='postgres_conn', table_name='reports.summary'),
    source_conn='postgres_conn',
)
def create_summary():
    return 'SELECT COUNT(*) as total FROM orders'
```

### Abordagem com Operadores Diretos

```python
from airsql.operators import SQLQueryOperator
from airsql import Table

summary_task = SQLQueryOperator(
    task_id='create_summary',
    sql='SELECT COUNT(*) as total FROM orders',
    output_table=Table(conn_id='postgres_conn', table_name='reports.summary'),
    source_conn='postgres_conn',
)
```

A abordagem com decorators é recomendada para a maioria dos casos de uso, pois oferece uma sintaxe mais limpa e trata vários padrões comuns automaticamente.

Todos os 13 decorators SQL (`@sql.query`, `@sql.append`, `@sql.replace`, `@sql.truncate`, `@sql.merge`, `@sql.delete_insert`, `@sql.ddl`, `@sql.dataframe`, `@sql.records`, `@sql.scalar`, `@sql.check`, `@sql.extract_and_load` e `@sql.extract_and_merge`) executam o callable uma vez por tentativa da task em tempo de execução, nunca durante o parsing da DAG. Eles renderizam Jinja em uma única passagem e suportam nativamente `.expand(...)`, `.partial(...).expand(...)`, `.override(...)` e entradas `XComArg`. Chamar uma função decorada retorna um `XComArg` do Airflow encapsulando o operador do AirSQL; use `.operator` quando precisar do operador subjacente.

Operadores diretos compartilham a mesma definição lógica (`op.definition` / `op.inspect_static()`) e suportam `sql_file` e `File` de forma preguiçosa (*lazy*) em tempo de execução.

## Dynamic Task Mapping

Todos os decorators SQL `@sql.*` são baseados em TaskFlow e suportam `.expand(...)`, `.partial(...).expand(...)`, `.override(...)` e entradas `XComArg` diretamente. Operadores diretos (como `SQLQueryOperator`) suportam `.partial(...).expand(...)` além de `dynamic_params`:

```python
@sql.dataframe(source_conn='postgres_conn')
def regional_summary(region):
    return f"SELECT COUNT(*) as total FROM orders WHERE region = '{region}'"


# Mapeamento dinâmico
regions = ['us-east', 'us-west', 'eu-central']
tasks = regional_summary.expand(region=regions)
```

Cada instância mapeada de task avalia seu callable decorado em tempo de execução, criando múltiplas instâncias de tasks dinamicamente com base nos dados de entrada.

## Notas de Migração

Se você está atualizando de uma versão em que os decorators retornavam operadores de forma imediata, revise estas mudanças de comportamento.

### 1. Decorators retornam `XComArg`

`@sql.query`, `@sql.append`, `@sql.replace`, `@sql.truncate`, `@sql.merge`, `@sql.delete_insert`, `@sql.ddl` e `@sql.check` agora retornam um `XComArg` do Airflow (alinhados com `@sql.dataframe`, `@sql.records`, `@sql.scalar`, `@sql.extract_and_load` e `@sql.extract_and_merge`). Use `.operator` no valor retornado para inspecionar o operador encapsulado quando precisar. `@sql.load_dataframe` e `@sql.merge_dataframe` continuam retornando `DataFrameLoadOperator` e `DataFrameMergeOperator`, com execução preguiçosa (*lazy*) de `dataframe_callable`.

### 2. SQL executa no tempo da tentativa da task

Callables que produzem SQL e leituras de `sql_file` executam em tempo de execução da tentativa da task (uma vez por tentativa), nunca durante o parsing da DAG. Efeitos colaterais ou erros de validação dentro de funções decoradas agora rodam no tempo de execução da task (e novamente em retries).

### 3. Configure atributos do operador por argumentos

Passe kwargs do Airflow (`retries`, `retry_delay`, `task_id`, `pool` etc.) diretamente para `@sql.*(...)` ou via `.override(...)`, em vez de mutar atributos no objeto retornado.

### 4. Nomes reservados do contexto do Airflow

Conforme o `DecoratedOperator` do Airflow, parâmetros com nomes de chaves de contexto do Airflow (por exemplo, `ds`, `ti`, `params`) não podem declarar defaults diferentes de `None` nas funções decoradas.

## Segurança e Modelo de Execução

### Limite de Confiança SQL

Predicados SQL brutos (`where`, `delete_where`, `update_where`) são fragmentos SQL confiáveis definidos pelo autor da DAG, não entradas de usuário final. Em contrapartida, `lookback_where` restringe macros de data e timestamp em templates a uma lista explícita de permissão (`ds`, `prev_ds`, `next_ds`, `yesterday_ds`, `tomorrow_ds`, `ds_nodash`, `prev_ds_nodash`, `next_ds_nodash`, `ts`, `ts_nodash`, `logical_date`, `data_interval_start`, `data_interval_end` e `macros.ds_add(ds, <offset>)`), e `lookback_where` com suporte a cursor aplica a mesma validação estrita de identificadores de coluna enquanto rejeita sintaxe de injeção SQL (`'`, `"`, `` ` ``, `;`, `--`, `/*`) e caracteres de controle em literais de cursor do tipo string.

### Uso de Memória Entre Bancos de Dados

Decorators `@sql.*` entre bancos de dados diferentes (como `@sql.extract_and_load` e `@sql.extract_and_merge`) materializam resultados intermediários como DataFrames do pandas na memória do worker. Para grandes volumes de dados, dê preferência aos operadores de transferência com staging no GCS (`BigQueryToPostgresOperator` e `PostgresToBigQueryOperator`).

### I/O Assíncrono Limitado para Metadados

Para consultas independentes e curtas de metadados (introspecção de schema, checagem de existência de tabelas e resolução de catálogo), `airsql.async_metadata` sobrepõe o I/O com limites por conexão (`max_concurrency_per_conn`, padrão `4`) e limite global opcional (`max_total_concurrency`) adquiridos na ordem estrita `conn_sem` → `global_sem`, evitando *head-of-line starvation*. Hooks síncronos são enviados para um `ThreadPoolExecutor` limitado para não bloquear o event loop, e mensagens de erro passam por `redact_secret_text()`. Essa camada nunca substitui triggers deferrable do Airflow (`BigQueryInsertJobTrigger`, `PostgresSqlSensorTrigger` ou watcher triggers) para jobs remotos de longa duração. Veja [I/O Assíncrono Limitado para Metadados](architecture/async-metadata.md).
