---
icon: lucide/play
description: "Instale o AirSQL com uv ou pip e escreva sua primeira task de consulta decorada para PostgreSQL ou BigQuery."
---

# Primeiros Passos com o AirSQL

## Instalação

Instale o AirSQL usando `uv`:

```bash
uv add airsql
```

Ou com `pip`:

```bash
pip install airsql
```

Para habilitar a emissão de facetas do OpenLineage, instale o extra opcional `openlineage`:

```bash
uv add "airsql[openlineage]"
# ou: pip install "airsql[openlineage]"
```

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
