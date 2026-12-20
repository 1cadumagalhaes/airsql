---
icon: lucide/play
description: "Instale o AirSQL com uv ou pip e escreva sua primeira task de consulta decorada para PostgreSQL ou BigQuery."
---

# Primeiros Passos com o AirSQL

O AirSQL requer **Apache Airflow 3** (`>= 3.3.1`, com `apache-airflow-task-sdk >= 1.3.1`) e **Python ≥ 3.12**. O Airflow 2.x não é suportado. Todas as versões verificadas e as incompatibilidades documentadas estão na [Matriz de Compatibilidade](compatibility.md).

## Instalação

Instale o AirSQL usando `uv`:

```bash
uv add airsql
```

Ou com `pip`:

```bash
pip install airsql
```

### Extras combináveis

O AirSQL separa as integrações de provedores, DataFrames e linhagem em extras combináveis declarados no `pyproject.toml`:

| Extra | Restrições declaradas | Finalidade |
| --- | --- | --- |
| `postgres` | `apache-airflow-providers-postgres>=6.5.4`, `psycopg[binary,pool]>=3.3.0`, `sqlalchemy>=2.0.0` | Suporte ao backend, sensor e SQL de transferências do PostgreSQL (`sqlalchemy` é mantido para `PostgresHook.get_sqlalchemy_engine()` e ferramentas de integração). |
| `bigquery` (alias: `google`) | `apache-airflow-providers-google>=19.5.0`, `db-dtypes>=1.4.4` | Backend, sensores e transferências do BigQuery/GCS (`db-dtypes` é necessário para `BigQueryBackend.read_dataframe()` junto com o extra `dataframe`). |
| `dataframe` (alias: `pandas`) | `pandas>=3.0.1`, `pyarrow>=23.0.1` | Operadores de DataFrame (`@sql.dataframe`, `DataFrameLoadOperator`, `DataFrameMergeOperator`), normalização de dtypes Arrow e staging em Arrow/Parquet/CSV nas transferências. |
| `openlineage` | `apache-airflow-providers-openlineage>=2.10.0` | Emissão opcional de facetas do OpenLineage (`get_openlineage_facets_on_start` / `get_openlineage_facets_on_complete`). |
| `analysis` | `sqlglot>=30.40.0` | Análise SQL opcional com escopo, reescrita de tabelas físicas e linhagem de colunas (`airsql.analysis`). Carregado de forma preguiçosa para que `import airsql` nunca importe `sqlglot`. |
| `all` | União sem duplicatas de `postgres`, `bigquery`, `dataframe`, `openlineage` e `analysis` | Ambientes com todos os recursos. |

Instale apenas o que suas DAGs precisam:

```bash
# Um único provedor
uv add "airsql[postgres]"
uv add "airsql[bigquery]"

# Extras combinados
uv add "airsql[postgres,dataframe]"
uv add "airsql[postgres,bigquery,dataframe]"

# Emissão de facetas do OpenLineage
uv add "airsql[openlineage]"

# Análise SQL com escopo (adaptador SQLGlot)
uv add "airsql[analysis]"

# Pacote completo
uv add "airsql[all]"
```

Ou com `pip`:

```bash
# Um único provedor
pip install "airsql[postgres]"
pip install "airsql[bigquery]"

# Extras combinados
pip install "airsql[postgres,dataframe]"
pip install "airsql[postgres,bigquery,dataframe]"

# Emissão de facetas do OpenLineage
pip install "airsql[openlineage]"

# Análise SQL com escopo (adaptador SQLGlot)
pip install "airsql[analysis]"

# Pacote completo
pip install "airsql[all]"
```

### Período de compatibilidade `0.20.x` e fronteira de migração para `1.0.0`

- **Durante `0.20.x`**, `pip install airsql` / `uv add airsql` sem extras mantém todas as dependências padrão atuais instaladas para que DAGs existentes não quebrem em uma versão menor.
- **A partir de `1.0.0`**, `airsql` sem extras instalará apenas o core mínimo: `apache-airflow-providers-common-sql>=1.31.0`, `pydantic>=2.12.5` e `minijinja>=3.1.0`. As integrações de provedores, DataFrames, OpenLineage e análise SQL passam a ser extras estritamente opcionais.

Prepare seu projeto para a `1.0.0` declarando os extras que suas DAGs usam:

```bash
# uv: substitua a dependência simples pelos extras explícitos
uv remove airsql
uv add "airsql[postgres,dataframe]"

# pip
pip uninstall airsql
pip install "airsql[postgres,dataframe]"
```

O AirSQL usa imports preguiçosos em todo o core. Se um extra não instalado for usado em tempo de execução, o AirSQL levanta um `MissingExtraError` acionável (uma subclasse de `ImportError`) informando o pacote ausente, o extra e os comandos de instalação exatos. O parsing de DAGs, `op.definition.to_dict()` e `op.inspect_static()` não importam provedores opcionais nem bibliotecas de DataFrame.

### Fronteira para engines locais e ferramentas opcionais

Futuros engines SQL locais (por exemplo, DuckDB planejado para a `0.24`) e ferramentas externas ou opcionais seguirão a mesma convenção de extras opcionais, sem inflar o core mínimo. O AirSQL não declara extras de espaço reservado para funcionalidades não implementadas.

## Conceitos Básicos

O AirSQL oferece uma abordagem baseada em decorators para operações SQL no Airflow. Os componentes principais são:

1. **Tabelas (`Table`)** - Referências a tabelas de banco de dados com informações de conexão
2. **Decorators** - Decorators Python que criam operadores do Airflow
3. **Arquivos (`File`)** - Manipulação de arquivos SQL com suporte a templates Jinja

## Primeiro Exemplo

Aqui está um exemplo simples para começar:

```python
from airsql import sql, Table


@sql.dataframe(source_conn='postgres_conn')
def get_active_users():
    return 'SELECT * FROM users WHERE active = true'


# Uso na DAG
df_task = get_active_users()
```

## Referências a Tabelas

Tabelas são a forma principal de referenciar tabelas de banco de dados no AirSQL:

```python
from airsql import Table

# Referência simples de tabela
table = Table(conn_id='postgres_conn', table_name='users.active_users')

# Tabela do BigQuery com opções avançadas
bq_table = Table(
    conn_id='bigquery_conn',
    table_name='analytics.user_events',
    project='my-project',
    partition_by='event_date',
    cluster_by=['user_id', 'event_type'],
)
```

## Próximos Passos

- Aprenda sobre [operações de consulta](usage/query/index.md)
- Explore o [uso de sensors](usage/sensors/index.md)
- Entenda as [opções de transferência de dados](usage/transfers/index.md)
- Confira os [exemplos completos](examples/index.md)
- Confirme suas versões na [Matriz de Compatibilidade](compatibility.md)
