---
icon: lucide/terminal
description: "Referência da CLI offline do AirSQL (validate, explain e lineage) com contrato estático, códigos de saída, formatos suportados, saída JSON e exemplo de CI."
---

# CLI Offline (`airsql`)

A CLI do AirSQL permite validar consultas SQL, inspecionar planos de execução
cross-engine e extrair linhagem de colunas sem executar DAGs, importar arquivos
Python ou abrir conexões com bancos de dados. Ela reutiliza diretamente os
módulos [Análise SQL](../reference/analysis.md) (`airsql.analysis`) e
[Planejador](../reference/planner.md) (`airsql.planner`).

## Instalação

O comando de versão funciona sem o extra opcional `analysis`, pois os módulos
pesados (`sqlglot`, `airsql.analysis`, `airsql.planner.*` e `yaml`) são
carregados apenas quando necessários (importação preguiçosa):

```bash
airsql --version
# ou
airsql -V
```

Para executar `validate`, `explain` e `lineage`, instale o extra `analysis`:

```bash
uv add "airsql[analysis]"
# ou
pip install "airsql[analysis]"
```

Arquivos JSON e TOML são lidos com a biblioteca padrão do Python (`json` e
`tomllib`). Para carregar arquivos `.yaml` ou `.yml`, instale também o
`PyYAML` — se ele não estiver disponível, a CLI retorna código de saída `5`
(`missing_yaml_dependency`).

## Contrato Offline e Garantias de Segurança

Por padrão, todos os comandos operam em modo estritamente estático e offline:

- **Zero execução implícita de DAG:** nenhuma task, operator ou função do
  Airflow é carregada ou disparada.
- **Zero importação ou execução de Python:** arquivos `.py`, `.pyc` e `.pyo`
  são rejeitados antes mesmo de serem abertos, com erro
  `python_execution_forbidden` (código de saída `2`).
- **Zero consultas ao banco ou conexões do Airflow:** nenhum hook, pool ou
  driver de banco é aberto durante a análise padrão.
- **Zero credenciais ou compilação remota por padrão:** não há dry-run remoto,
  autenticação em nuvem nem leitura de metadados ao vivo.
- **Reúso único da biblioteca:** a CLI delega parsing, vinculação, linhagem,
  guarda de dialeto e planejamento diretamente a `airsql.analysis` e
  `airsql.planner`, evitando lógica duplicada.
- **Redação recursiva de segredos:** tanto na saída JSON quanto na saída em
  texto (stdout e stderr), todas as strings, chaves de mapeamentos, listas,
  tuplas, diagnósticos e mensagens de erro passam por `redact_secrets` (por
  meio de `redact_payload`).
- **Erros de parse sanitizados:** falhas em JSON, TOML ou YAML retornam
  `parse_error` (código de saída `2`) com linha e coluna quando disponíveis,
  sem expor tracebacks crus ou conteúdo sensível.
- **Rejeição de fatos remotos declarados em arquivos estáticos:** especificações
  com `remote_facts_resolved: true` em `endpoint_capabilities` ou
  `execution_engine` são recusadas com erro `remote_facts_forbidden` (código de
  saída `2`).

### Fatos de Runtime (`runtime_facts`)

O que não pode ser observado offline é reportado explicitamente como `"unknown"`
para que a ausência de informação nunca seja confundida com verificação
negativa. Todas as 9 chaves emitidas por `offline_runtime_facts()` são:

| Chave | Valor offline padrão | Observação |
| --- | --- | --- |
| `table_existence` | `"unknown"` | Não verifica se tabelas existem no banco. |
| `remote_row_counts` | `"unknown"` | Usa apenas `stats` estáticos quando fornecidos. |
| `remote_table_bytes` | `"unknown"` | Usa apenas `stats` estáticos quando fornecidos. |
| `permissions` | `"unknown"` | Não valida IAM, grants ou ACLs. |
| `connection_credentials` | `"unknown"` | Não lê segredos nem conexões do Airflow. |
| `live_schema_drift` | `"unknown"` | Não compara snapshot com o catálogo real. |
| `remote_compilation` | `"unknown"` | Não compila SQL no engine remoto. |
| `remote_cost` | `"unknown"` | Muda para `"estimated"` apenas com estimativa online opt-in executada via estimador explícito. |
| `sql_template_values` | `"unknown"` ou `"not_applicable"` | `"not_applicable"` quando não há templates (`{{` ou `{%`); `"unknown"` caso contrário. |

Quando nenhum texto SQL está disponível (por exemplo, definição com provider
`callable` sem override), o payload também inclui `"sql_text": "unknown"`.

### Estimativa de Custo Online (Opt-In)

O modo padrão offline **nunca** chama `estimate_plan_cost`. A estimativa de
custo remota é estritamente opcional e só é acionada em `airsql explain` com
`--estimate-cost` (que define `offline: false` quando concluído).

Regras de validação desse fluxo:

- Passar `--cost-estimator` sem `--estimate-cost` **sempre** falha com código
  `2` (`invalid_cost_options`).
- Quando um hook `remote_cost_estimator` é injetado programaticamente via
  `airsql.cli.main(..., remote_cost_estimator=...)`, `--estimate-cost`
  sozinho basta e o hook é executado diretamente (sem exigir
  `--cost-estimator`, extras opcionais ou `execution_conn_id`).
- Sem um hook programático injetado (estimadores selecionados via CLI),
  `--cost-estimator {bigquery-dry-run,postgres-explain}` é obrigatório; um
  valor ausente ou não suportado falha com código `2`
  (`invalid_cost_estimator`).
- Nesse caminho via CLI, `bigquery-dry-run` exige o extra `bigquery`
  (`google.cloud.bigquery`); `postgres-explain` exige o extra `postgres`
  (`psycopg`). Na ausência do extra, a CLI retorna código `5`
  (`missing_extra`).
- Ainda sem hook injetado, se o plano não tiver `execution_conn_id`, retorna
  código `2` (`missing_execution_conn_id`).
- Por fim, pela linha de comando sem `remote_cost_estimator` injetado em
  runtime, a CLI retorna erro explícito de uso (`online_estimator_unavailable`,
  código `2`) em vez de fabricar estimativas.

## Comandos

| Comando | Função |
| --- | --- |
| `airsql -V` / `airsql --version` | Exibe `airsql <versão>` e sai com código `0`. |
| `airsql validate [input]` | Valida sintaxe SQL, cobertura de schema, diagnósticos e política/guarda de dialeto cross-engine quando aplicável. |
| `airsql explain [input]` | Gera um plano de execução cross-engine offline com resumo de linhagem, otimizações e `cost_estimation`. |
| `airsql lineage [input]` | Extrai fontes lógicas, CTEs, colunas de saída e arestas de linhagem de coluna de forma determinística (flags compartilhadas + `--staging-map`), rastreando colunas de staging e bindings de volta às fontes originais. |

### Flags Globais

| Flag | Valores | Padrão | Descrição |
| --- | --- | --- | --- |
| `-V`, `--version` | booleano | `false` | Mostra a versão do AirSQL e encerra. |
| `--format` | `text` ou `json` | `text` | Formato de saída (também aceito após o subcomando). |

### Argumento Posicional e Flags Compartilhadas (`validate`, `explain`, `lineage`)

| Argumento / Flag | Padrão | Descrição |
| --- | --- | --- |
| `input` | `None` | Arquivo estático `.sql`, `-` para ler SQL via stdin ou definição `.json`/`.toml`/`.yaml`/`.yml`. Um `.sql` ou `-` posicional conflita com `--sql`/`--sql-file`; uma definição posicional conflita com `--definition` e pode ser combinada com `--sql` ou `--sql-file`. |
| `--sql <text>` | `None` | Texto SQL informado diretamente na linha de comando. Sobrescreve o SQL de uma definição. |
| `--sql-file <path>` | `None` | Caminho para arquivo `.sql` estático, ou `-` para stdin. Mutuamente exclusivo com `--sql`. |
| `--definition <path>` | `None` | Definição exportada ou spec cross-engine em `.json`, `.toml`, `.yaml` ou `.yml`. |
| `--schema <path>` | `[]` | Snapshot estático de schema (`.json`, `.toml`, `.yaml`, `.yml`). Repetível; snapshots posteriores sobrescrevem chaves anteriores. |
| `--dialect <name>` | `None` | Dialeto SQL (`postgres`/`postgresql` ou `bigquery`). Recai para `postgres` quando nem a CLI nem os arquivos de entrada especificam um. |
| `--default-catalog <name>` | `None` | Catálogo/projeto padrão para tabelas não qualificadas. |
| `--default-schema <name>` | `None` | Schema/dataset padrão para tabelas não qualificadas. |
| `--format {text,json}` | `text` | Formato de saída. |
| `--strict` | `false` | Habilita `--strict-columns` e `--strict-stars` simultaneamente. |
| `--strict-columns` | `false` | Trata colunas não resolvidas ou ambíguas como erro. |
| `--strict-stars` | `false` | Trata expansões `SELECT *` não resolvidas como erro. |

Um `input` posicional `.sql` ou `-` não pode ser combinado com `--sql` ou
`--sql-file` (`conflicting_sql_inputs`), e um `input` posicional de definição
(`.json`, `.toml`, `.yaml` ou `.yml`) não pode ser combinado com `--definition`
(`conflicting_definition_inputs`). Um arquivo de definição posicional (ou via
`--definition`) **pode** ser combinado com `--sql` ou `--sql-file` para
sobrescrever o SQL interno da definição (útil para providers `callable`).

### Flags de Planejamento (`validate` e `explain`)

| Flag | Padrão | Descrição |
| --- | --- | --- |
| `--execution-engine <name>` | `None` | Engine de execução alvo (ex.: `postgres`, `bigquery`). Também reconhece `alloydb` ao inferir dialeto como `postgres`. |
| `--authored-dialect <name>` | `None` | Dialeto no qual o SQL foi escrito. |
| `--execution-dialect <name>` | `None` | Dialeto no qual o SQL será executado. |
| `--write-mode <mode>` | `None` | Modo de escrita no destino (ex.: `append`, `replace`, `merge`). |
| `--movement {deny,federated_only,allow}` | `None` | Política de movimentação de dados entre engines. |
| `--allow-cross-region` / `--no-allow-cross-region` | `None` | Permite ou proíbe execução entre regiões. |
| `--pushdown` / `--no-pushdown` | `None` | Ativa ou desativa predicate pushdown. |
| `--pruning` / `--no-pruning` | `None` | Ativa ou desativa projection pruning. |
| `--dry-run` / `--no-dry-run` | `None` | Alterna o modo dry-run do planejamento. |
| `--strict-dialect` / `--no-strict-dialect` | `None` | Alterna o modo estrito do guarda de tradução de dialeto. |

Nas flags de planejamento, `None` indica ausência de override na CLI: quando
uma definição/spec é carregada, o valor é herdado dela (ou do padrão do
planejador).

### Flags Exclusivas de `explain`

| Flag | Padrão | Descrição |
| --- | --- | --- |
| `--estimate-cost` | `false` | Habilita estimativa de custo online (opt-in) quando um hook explícito estiver configurado. |
| `--cost-estimator <name>` | `None` | Nome do estimador online (`bigquery-dry-run` ou `postgres-explain`). Obrigatório quando nenhum hook `remote_cost_estimator` programático é passado; sempre exige `--estimate-cost`. |

### Flags Exclusivas de `lineage`

| Flag | Padrão | Descrição |
| --- | --- | --- |
| `--staging-map <path>` | `[]` | Mapeamento estático de tabelas de staging para fontes lógicas em `.json`, `.toml`, `.yaml` ou `.yml` (repetível; arquivos posteriores estendem ou sobrescrevem entradas anteriores). Rejeita arquivos `.py`, `.pyc` e `.pyo` (`python_execution_forbidden`, código de saída `2`). |

## Formatos de Entrada Estática

### SQL (`.sql` ou stdin `-`)

```bash
airsql validate query.sql --dialect postgres --schema schema_pg.json
cat query.sql | airsql lineage - --dialect postgres --format json
airsql validate --sql "SELECT id FROM public.orders" --dialect postgres
```

### Snapshots de Schema (JSON, TOML ou YAML)

Dois formatos são aceitos em `--schema` (pode ser repetido; arquivos posteriores
sobrescrevem chaves de arquivos anteriores):

**1. Formato com envelope (`snapshot_version: 1`)**

Suporta `dialect`, `default_catalog`, `default_schema`, `tables` (mapeamento
ou lista de itens com `table`/`name`, `columns` e `stats` opcional) e `stats`
com `row_count`, `total_bytes` e `column_bytes`:

```json
{
  "snapshot_version": 1,
  "dialect": "postgres",
  "tables": {
    "public.orders": {
      "id": "INTEGER",
      "user_id": "INTEGER",
      "status": "TEXT",
      "amount": "NUMERIC",
      "created_at": "TIMESTAMP",
      "notes": "TEXT"
    },
    "public.users": {
      "id": "INTEGER",
      "country": "TEXT",
      "email": "TEXT"
    }
  },
  "stats": {
    "public.orders": {
      "row_count": 1000,
      "total_bytes": 64000,
      "column_bytes": {
        "id": 8000,
        "user_id": 8000,
        "status": 12000,
        "amount": 16000,
        "created_at": 8000,
        "notes": 12000
      }
    }
  }
}
```

**2. Formato direto (sem chave `tables`)**

Mapeamento de tabelas até 3 níveis de profundidade (`tabela`, `schema.tabela`
ou `catalogo.schema.tabela`), aceitando colunas como dicionário
`{"coluna": "TIPO"}`, wrapper `{"columns": ..., "stats": ...}` ou lista de
strings/objetos `{"name": "col", "type": "TIPO"}` (também aceita `raw_type`).

### Definições Exportadas (`SQLTransformationDefinition.to_dict()`)

Detectadas pela presença simultânea das chaves `operation` e `provider`:

```json
{
  "operation": "query",
  "provider": {
    "kind": "static",
    "sql": "SELECT o.id, o.amount FROM public.orders AS o WHERE o.status = 'paid'"
  },
  "source_conn": "pg",
  "inputs": [
    {
      "name": "public.orders",
      "table": {
        "conn_id": "pg",
        "table_name": "public.orders",
        "project": null,
        "location": null,
        "db_type": "postgres",
        "temporary": false,
        "temp_schema": null,
        "temporary_mode": "schema"
      }
    }
  ],
  "output": {
    "conn_id": "pg",
    "table_name": "public.orders_summary",
    "project": null,
    "location": null,
    "db_type": "postgres",
    "temporary": false,
    "temp_schema": null,
    "temporary_mode": "schema"
  },
  "write_mode": {
    "type": "Append"
  },
  "policy": {
    "dry_run": false,
    "require_freshness": false
  },
  "timestamp_column": null,
  "as_dict": true,
  "parameter_names": [],
  "execution_engine": "postgres",
  "authored_dialect": "postgres",
  "execution_dialect": "postgres"
}
```

Tipos de `provider.kind` suportados:

- `static`: lê o SQL diretamente de `provider.sql`.
- `file`: lê o arquivo indicado por `provider.file_path` (com `base_path`
  opcional), resolvendo caminhos relativos em relação ao diretório da definição.
- `callable`: **não** executa a função Python offline. Sem override, retorna
  diagnóstico `unresolved_dynamic_sql` e código de saída `3`. Passe `--sql` ou
  `--sql-file` para fornecer o SQL estático correspondente.

### Especificações Cross-Engine

Arquivos JSON, TOML ou YAML sem o par `operation` + `provider` são tratados
como especificações cross-engine estáticas. Aceitam `sql` ou `sql_file`
(mutuamente exclusivos), `sources`, `destination` (ou `output`),
`execution_engine`, `authored_dialect`, `execution_dialect`, `write_mode`,
`endpoint_capabilities`, `staging_routes`, `staging_mappings` (ou `staged_sources`), `federation_mappings`,
`planner_policy`, `dialect_policy`, `pushdown_options`, `schemas` (ou
`source_schemas`), `source_stats` (ou `stats`), `dry_run`, `strict_dialect`,
`definition_digest`, `default_catalog` e `default_schema`:

```json
{
  "sql": "SELECT o.id, o.amount, u.country FROM pg_orders AS o INNER JOIN bq_users AS u ON o.user_id = u.id WHERE o.amount > 0",
  "sources": {
    "pg_orders": {
      "conn_id": "pg",
      "table_name": "public.orders",
      "db_type": "postgres"
    },
    "bq_users": {
      "conn_id": "bq",
      "table_name": "ds.users",
      "project": "proj",
      "location": "us-central1",
      "db_type": "bigquery"
    }
  },
  "execution_engine": "bigquery",
  "authored_dialect": "postgres",
  "execution_dialect": "bigquery",
  "destination": {
    "conn_id": "bq",
    "table_name": "ds.out",
    "project": "proj",
    "location": "us-central1",
    "db_type": "bigquery"
  },
  "write_mode": "append",
  "endpoint_capabilities": {
    "pg": {
      "conn_id": "pg",
      "engine": "postgres",
      "region": "us-central1"
    },
    "bq": {
      "conn_id": "bq",
      "engine": "bigquery",
      "region": "us-central1"
    }
  },
  "staging_routes": [
    {
      "bucket": "shared-bucket",
      "scheme": "gs",
      "region": "us-central1",
      "formats": ["parquet", "csv", "jsonl"]
    }
  ],
  "planner_policy": {
    "movement": "allow",
    "allow_cross_region": false,
    "allow_staging": true
  },
  "schemas": {
    "pg_orders": {
      "id": "INTEGER",
      "user_id": "INTEGER",
      "amount": "NUMERIC",
      "notes": "TEXT"
    },
    "bq_users": {
      "id": "INT64",
      "country": "STRING",
      "email": "STRING"
    }
  }
}
```

Definir `remote_facts_resolved: true` em qualquer entrada de
`endpoint_capabilities` (ou em `execution_engine`) é rejeitado com erro
`remote_facts_forbidden` (código `2`).

### Mapas de Staging (`--staging-map`)

Você pode passar um ou mais arquivos via `--staging-map <path>` para
`airsql lineage` (ou embutir `staging_mappings` / `staged_sources` diretamente
em uma spec cross-engine ou definição exportada) para resolver tabelas
transitórias de staging (`_airsql_xjoin_*`, `_airsql_xstg_*`) de volta às
fontes lógicas originais. Os arquivos devem estar em UTF-8 (JSON, TOML ou
YAML); caminhos `.py`, `.pyc` e `.pyo` são rejeitados
(`python_execution_forbidden`, código `2`).

Dois formatos são aceitos:

1. **Formato com envelope (`staging_mappings` ou `staged_sources`):**
   - `{"staging_mappings": [...]}` aceita entradas com chaves estritas:
     `staging_table` e `source_table` obrigatórias (string de tabela ou
     mapeamento de `Table`), além das opcionais `binding_name`,
     `source_dialect`, `extract_sql`, `projected_columns`, `column_mapping` e
     `mode` (`"staged"`, `"federated"` ou `"native"`; padrão `"staged"`).
   - `{"staged_sources": [...]}` aceita as mesmas chaves e também entradas
     exportadas de `CrossEngineExecutionResult.to_dict()['staged_sources']`,
     ignorando estatísticas de execução em runtime (`execution_dialect`,
     `pushed_predicates`, `pushed_at_extract`, `selected_route`,
     `selected_strategy`, `staging_route`, `rows_staged`, `bytes_staged`).
   - Informar `staging_mappings` e `staged_sources` no mesmo documento falha
     com `conflicting_staging_mappings` (código de saída `2`).
2. **Formato de mapeamento direto:** mapeia cada chave de tabela de staging
   diretamente para o nome da tabela lógica ou para um mapeamento com as opções
   (mesmas chaves acima, exceto `staging_table`):
   - Forma curta em string: `{"ds._airsql_xjoin_orders_abc": "public.orders"}`
   - Forma em mapeamento: `{"ds._airsql_xjoin_orders_abc": {"source_table": {...}, "extract_sql": "...", "mode": "staged"}}`

```json
{
  "staging_mappings": [
    {
      "staging_table": "ds._airsql_xjoin_orders_abc",
      "source_table": {
        "conn_id": "pg",
        "table_name": "public.orders",
        "db_type": "postgres"
      },
      "binding_name": "pg_orders",
      "source_dialect": "postgres",
      "projected_columns": ["id", "user_id", "amount"],
      "mode": "staged"
    }
  ]
}
```

```bash
airsql lineage staged_query.sql \
  --dialect bigquery \
  --schema schemas/staging.json \
  --staging-map staging_map.json \
  --format json
```

## Códigos de Saída

| Código | Nome em `ExitCode` | Significado |
| --- | --- | --- |
| `0` | `OK` | Comando concluído com sucesso e plano permitido (quando aplicável). |
| `1` | `INTERNAL_ERROR` | Erro inesperado interno da CLI. |
| `2` | `USAGE_ERROR` | Argumentos inválidos, conflito de flags, arquivo não suportado, erro de parse, tentativa de ler Python, `remote_facts_resolved: true` ou uso inválido de `--cost-estimator`. |
| `3` | `VALIDATION_ERROR` | Erro de sintaxe/análise SQL, relação ausente ou ambígua no snapshot, SQL ausente/`callable` sem override, ou diagnóstico bloqueado por `--strict*`. |
| `4` | `PLAN_DENIED` | Plano cross-engine negado pela política ou tradução de dialeto não comprovada sob modo estrito. |
| `5` | `MISSING_EXTRA` | Dependência opcional ausente (ex.: extra `analysis`, `bigquery`, `postgres` ou `PyYAML`). |

## Exemplos de Saída JSON Estável

Com `--format json`, todas as respostas usam `schema_version: 1`, chaves
ordenadas de forma determinística (`sort_keys=True`) e redação recursiva de
segredos.

### `airsql validate --format json`

```json
{
  "authored_dialect": "postgres",
  "command": "validate",
  "ctes": [],
  "diagnostics": [],
  "dialect": "postgres",
  "dialect_guard": {
    "authored_dialect": "postgres",
    "checked_categories": [
      "integer_division",
      "decimal_precision",
      "timezone",
      "null_ordering",
      "text_comparison",
      "cast",
      "json"
    ],
    "divergences": [],
    "execution_dialect": "postgres",
    "original_sql": "SELECT o.id, o.amount FROM public.orders AS o WHERE o.status = 'paid'",
    "preserved_verbatim": true,
    "reason": "authored and execution dialects match; SQL preserved verbatim",
    "sql": "SELECT o.id, o.amount FROM public.orders AS o WHERE o.status = 'paid'",
    "status": "preserved_native"
  },
  "error": null,
  "execution_dialect": "postgres",
  "exit_code": 0,
  "offline": true,
  "ok": true,
  "output_columns": [
    {
      "expression_sql": "\"o\".\"id\" AS \"id\"",
      "is_computed": false,
      "is_star": false,
      "lineage_complete": true,
      "lineage_status": "complete",
      "name": "id",
      "ordinal": 0,
      "source_columns": [
        {
          "binding_name": "public.orders",
          "column": "id",
          "source": {
            "catalog": null,
            "name": "orders",
            "quoted_catalog": false,
            "quoted_name": true,
            "quoted_schema": true,
            "schema": "public"
          },
          "source_alias": "o"
        }
      ]
    }
  ],
  "parameters": [],
  "plan_allowed": true,
  "plan_fingerprint": {
    "algorithm": "sha256",
    "component_digests": {
      "artifacts": "e6c8b1f1...",
      "bindings": "65c09f63...",
      "engine": "3b6f44d0...",
      "policy": "49c8d460...",
      "schema": "2b6e331c...",
      "sql": "791ca5b4...",
      "write_mode": "42b83e87..."
    },
    "definition_digest": "f9c4c72d...",
    "digest": "c54af967...",
    "fingerprint_version": 1,
    "schema": "airsql.execution_plan_fingerprint.v1"
  },
  "runtime_facts": {
    "connection_credentials": "unknown",
    "live_schema_drift": "unknown",
    "permissions": "unknown",
    "remote_compilation": "unknown",
    "remote_cost": "unknown",
    "remote_row_counts": "unknown",
    "remote_table_bytes": "unknown",
    "sql_template_values": "not_applicable",
    "table_existence": "unknown"
  },
  "schema_version": 1,
  "sources": [],
  "status": "valid",
  "valid": true
}
```

### `airsql explain --format json`

```json
{
  "command": "explain",
  "cost_estimation": {
    "estimate": null,
    "mode": "offline",
    "remote_cost": "unknown",
    "remote_cost_estimated": false
  },
  "diagnostics": [],
  "error": null,
  "exit_code": 0,
  "lineage": {
    "cte_count": 0,
    "ctes": [],
    "edge_count": 3,
    "edges": [],
    "output_column_count": 3,
    "output_columns": [],
    "source_count": 2,
    "sources": []
  },
  "offline": true,
  "ok": true,
  "plan": {
    "authored_dialect": "postgres",
    "dependencies": [],
    "destination": {},
    "dialect_guard": {
      "authored_dialect": "postgres",
      "execution_dialect": "bigquery",
      "preserved_verbatim": false,
      "status": "proven_equivalent"
    },
    "executable_sql": "...",
    "execution_conn_id": "bq",
    "execution_dialect": "bigquery",
    "execution_engine": "bigquery",
    "fingerprint": {
      "algorithm": "sha256",
      "component_digests": {},
      "definition_digest": null,
      "digest": "4d39efa3...",
      "fingerprint_version": 1,
      "schema": "airsql.execution_plan_fingerprint.v1"
    },
    "is_allowed": true,
    "moved_sources": [],
    "optimization": {
      "dialect": "bigquery",
      "metrics": {
        "estimated_bytes_after": 44000,
        "estimated_bytes_avoided": 52000,
        "estimated_bytes_before": 96000,
        "predicates_evaluated": 1,
        "predicates_pushed": 1,
        "predicates_retained": 0,
        "total_available_columns": 7,
        "total_pruned_columns": 2,
        "total_required_columns": 5
      },
      "modified": true,
      "optimized_sql": "SELECT o.id, o.amount, u.country FROM (SELECT id, user_id, amount FROM pg_orders WHERE amount > 0) AS o INNER JOIN (SELECT id, country FROM bq_users) AS u ON o.user_id = u.id",
      "original_sql": "SELECT o.id, o.amount, u.country FROM pg_orders AS o INNER JOIN bq_users AS u ON o.user_id = u.id WHERE o.amount > 0",
      "predicate_decisions": [],
      "sources": []
    },
    "original_sql": "SELECT o.id, o.amount, u.country FROM pg_orders AS o INNER JOIN bq_users AS u ON o.user_id = u.id WHERE o.amount > 0",
    "reasons": [],
    "remote_cost_estimated": false,
    "remote_facts_used": false,
    "requires_movement": true,
    "source_bindings": [],
    "sql_status": "static",
    "static_cost": {},
    "warnings": []
  },
  "runtime_facts": {
    "connection_credentials": "unknown",
    "live_schema_drift": "unknown",
    "permissions": "unknown",
    "remote_compilation": "unknown",
    "remote_cost": "unknown",
    "remote_row_counts": "unknown",
    "remote_table_bytes": "unknown",
    "sql_template_values": "not_applicable",
    "table_existence": "unknown"
  },
  "schema_version": 1,
  "status": "allowed"
}
```

### `airsql lineage --format json`

```json
{
  "command": "lineage",
  "ctes": [],
  "destination": {
    "asset_uri": "airsql://database/bq/proj.ds.out",
    "conn_id": "bq",
    "engine": "bigquery",
    "identifier": {
      "catalog": "proj",
      "name": "out",
      "quoted_catalog": false,
      "quoted_name": false,
      "quoted_schema": false,
      "schema": "ds"
    },
    "staged": false,
    "via_staging_tables": []
  },
  "diagnostics": [],
  "dialect": "bigquery",
  "edges": [
    {
      "binding_name": "pg_orders",
      "output_column": "amount",
      "source": {
        "catalog": null,
        "name": "orders",
        "quoted_catalog": false,
        "quoted_name": false,
        "quoted_schema": false,
        "schema": "public"
      },
      "source_alias": "o",
      "source_column": "amount",
      "source_conn_id": "pg",
      "source_uri": "airsql://database/pg/public.orders",
      "staged": true,
      "transformation": "direct",
      "via_ctes": [],
      "via_staging_tables": ["ds._airsql_xjoin_orders_abc"]
    }
  ],
  "error": null,
  "exit_code": 0,
  "lineage_level": "column",
  "lineage_status": "complete",
  "logical_sources": [
    {
      "asset_uri": "airsql://database/pg/public.orders",
      "binding_name": "pg_orders",
      "conn_id": "pg",
      "engine": "postgres",
      "identifier": {
        "catalog": null,
        "name": "orders",
        "quoted_catalog": false,
        "quoted_name": false,
        "quoted_schema": false,
        "schema": "public"
      },
      "staged": true,
      "via_staging_tables": ["ds._airsql_xjoin_orders_abc"]
    }
  ],
  "offline": true,
  "ok": true,
  "output_columns": [
    {
      "is_computed": false,
      "is_star": false,
      "lineage_complete": true,
      "lineage_status": "complete",
      "name": "amount",
      "ordinal": 0,
      "source_columns": [
        {
          "binding_name": "pg_orders",
          "column": "amount",
          "source": {
            "catalog": null,
            "name": "orders",
            "quoted_catalog": false,
            "quoted_name": false,
            "quoted_schema": false,
            "schema": "public"
          },
          "source_alias": "o"
        }
      ],
      "via_staging_tables": ["ds._airsql_xjoin_orders_abc"]
    }
  ],
  "plan_mode": "staged",
  "runtime_facts": {
    "connection_credentials": "unknown",
    "live_schema_drift": "unknown",
    "permissions": "unknown",
    "remote_compilation": "unknown",
    "remote_cost": "unknown",
    "remote_row_counts": "unknown",
    "remote_table_bytes": "unknown",
    "sql_template_values": "not_applicable",
    "table_existence": "unknown"
  },
  "schema_version": 1,
  "sources": [],
  "staging_steps": [
    {
      "binding_name": "pg_orders",
      "logical_source": "public.orders",
      "logical_source_uri": "airsql://database/pg/public.orders",
      "mode": "staged",
      "resolved": true,
      "staging_table": "ds._airsql_xjoin_orders_abc"
    }
  ],
  "status": "complete",
  "unique_sources": []
}
```

Campos e garantias da saída consciente de staging (tanto em `--format json` quanto em `--format text`):

- **`lineage_level` e `plan_mode`:** `lineage_level` informa `"column"`, `"partial_column"` ou `"dataset_only"`; `plan_mode` informa `"native"`, `"staged"`, `"mixed"` ou `"unknown"`.
- **`logical_sources` e URIs canônicas:** Lista deduplicada de datasets de origem não transitórios (`identifier`, `conn_id`, `asset_uri`, `binding_name`, `engine`, `staged`, `via_staging_tables`). Aliases vinculados (como `pg_orders` em uma spec cross-engine) e tabelas transitórias de staging mapeadas (`_airsql_xjoin_*`, `_airsql_xstg_*`) são resolvidos de volta às tabelas lógicas originais e às URIs canônicas `airsql://database/<conn_id>/<fq_table>`.
- **`staging_steps` e `edges` enriquecidas:** `staging_steps` registra etapas resolvidas e não resolvidas (`staging_table`, `logical_source`, `logical_source_uri`, `binding_name`, `resolved`, `mode`). Cada aresta em `edges` inclui `source_uri`, `source_conn_id`, `staged` e `via_staging_tables`.
- **Tabelas transitórias não mapeadas:** Tabelas `_airsql_xjoin_*` ou `_airsql_xstg_*` sem mapeamento nunca geram arestas fabricadas; elas emitem um aviso `partial_lineage`, degradam `lineage_status` e `lineage_level`, registram a etapa com `resolved: false` (`mode: "unmapped_transient"`) e preservam as fontes em `logical_sources` no nível de dataset.
- **Não divulgação e redação:** Nem `staging_steps`, `logical_sources`, `output_columns` nem `edges` expõem `extract_sql`, expressões SQL brutas ou segredos; todas as saídas em JSON e texto permanecem recursivamente redatadas.

### Envelope de Erro JSON

Quando um erro ocorre fora do resultado estruturado do comando (por exemplo,
argumentos inválidos, erro de parse ou extra ausente) e `--format json` foi
solicitado, a CLI grava em stdout:

```json
{
  "command": "validate",
  "error": {
    "code": "python_execution_forbidden",
    "details": null,
    "hint": "Export static SQL (.sql) or static JSON/TOML/YAML definitions instead of Python DAG files.",
    "message": "Refusing to read Python file offline: dag.py"
  },
  "exit_code": 2,
  "ok": false,
  "schema_version": 1
}
```

Em modo `--format text`, o erro é escrito em stderr como:

```text
Error [python_execution_forbidden]: Refusing to read Python file offline: dag.py
Hint: Export static SQL (.sql) or static JSON/TOML/YAML definitions instead of Python DAG files.
```

## Exemplo de CI (GitHub Actions)

O fluxo abaixo valida uma definição estática, verifica o plano cross-engine e
salva a linhagem em JSON sem credenciais de banco ou nuvem:

```yaml
name: SQL Offline Checks

on:
  pull_request:

jobs:
  airsql-offline:
    runs-on: ubuntu-latest
    steps:
      - uses: actions/checkout@v4

      - uses: astral-sh/setup-uv@v5

      - name: Instalar AirSQL com extra analysis
        run: uv sync --extra analysis

      - name: Validar SQL estático em modo estrito
        run: |
          uv run airsql validate specs/orders_summary.json \
            --schema schemas/postgres.json \
            --strict \
            --format json > validate.json

      - name: Verificar plano cross-engine offline
        run: |
          uv run airsql explain specs/cross_engine_orders.json \
            --strict \
            --format json > explain.json

      - name: Extrair linhagem de colunas
        run: |
          uv run airsql lineage specs/orders_summary.json \
            --schema schemas/postgres.json \
            --strict \
            --format json > lineage.json
```

## Referências Relacionadas

- [Referência da API de Análise SQL](../reference/analysis.md)
- [Referência da API do Planejador](../reference/planner.md)
