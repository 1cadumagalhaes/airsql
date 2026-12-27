---
icon: lucide/clipboard-check
description: "Checklist executável de release AirSQL 1.0.0rc1 para 1.0.0 GA cobrindo congelamento da API, qualificação (#74), CI de compatibilidade, corte para núcleo mínimo, evidências de upgrade/rollback e aprovação final."
---

# Checklist de Release 1.0 (`1.0.0rc1` → `1.0.0`)

Este checklist acompanha todos os gates obrigatórios entre o AirSQL `0.26.0`, a release candidate `1.0.0rc1` e a versão `1.0.0` GA. Não promova a `1.0.0` até que todos os itens estejam marcados e sustentados por evidência registrada.

## 1. Gate de Congelamento da API (`#75`)

- [ ] `uv run python scripts/audit_public_api.py --format summary` termina com exit `0` e contagens esperadas (`19` exportações top-level + `airsql.main`, `17` decorators, `3` regras de check, `25` módulos, `12` extras, `86` exceções, `8` entradas de retry, `0` arquivos com `DeprecationWarning` ativo, `[]` imports opcionais *eager*).
- [ ] `uv run pytest tests/test_public_api_contract.py -q` termina com exit `0` e zero falhas.
- [ ] Publicar [Congelamento da API Pública (1.0.0)](reference/public-api-freeze.md) e sua versão em inglês correspondendo exatamente à saída da auditoria, sem quebras não documentadas.
- [ ] Confirmar que [Migrando do AirSQL 0.x para 1.0](migrations/airsql-0x-to-1x.md), [Guia de Interoperabilidade](guides/interoperability.md) e [Guia de XCom e Armazenamento](guides/xcom-storage.md) compilam e estão vinculados no `zensical.toml`.

## 2. Gate de Qualificação End-to-End e Benchmarks (`#74`)

Acompanhado externamente na issue do GitHub **`#74`**: <https://github.com/1cadumagalhaes/airsql/issues/74> e documentado em [Qualificação de Release (1.0)](architecture/release-qualification.md).

- [x] Suíte de contratos offline e relatório de qualificação e benchmarks em PostgreSQL 16 da `#74` integrados e verdes na `main` (PR `#137` / commit `7458fd3`: `25` testes de contrato offline + `15` testes de integração em PG16 real, além do benchmark isolado em PostgreSQL `16.16` `benchmarks/results/release_qualification.json`, SHA-256 `9bf15d02772990fe0845a8c6918325753b4933c132eb5f3497c897d65ec3e14c`).
- [ ] Gate de verificação em nuvem ao vivo (`UNVERIFIED_LIVE_CLOUD`) executado contra credenciais/recursos reais (ou explicitamente dispensado por *waiver* do release manager na aprovação GA) para `BigQuery`, `GCS`, `BigQuery EXTERNAL_QUERY`, `AlloyDB FDW`, `BigQuery External/BigLake tables`, `BigQuery Storage Read API` e `Trino`.
- [ ] Zero regressões `P0` / `P1` abertas confirmadas para GA em contratos offline, PostgreSQL 16 e matriz *live-cloud* restante (`BigQuery`, `GCS`, transferências cross-engine, publish/replace com staging, SCD2, aprovações HITL, interoperabilidade dbt/SQLMesh e I/O assíncrono limitado de metadados).
- [ ] URL do artefato de qualificação ou SHA de commit registrado na thread da issue `#74` e referenciado nas notas de release da `1.0.0` (`7458fd3` / `benchmarks/results/release_qualification.json` registrados localmente; vínculo final nas notas de release pendente da tag `1.0.0`).

## 3. Gate de Matriz de Compatibilidade e DAGs de Exemplo na CI

- [ ] `.github/workflows/compatibility.yml` aprova todas as **15 células da matriz** (`minimum-py312`, `minimum-py313`, `current-all-py312`, `current-all-py313` e as 11 células de extras modulares: `core`, `postgres`, `bigquery`, `dataframe`, `openlineage`, `analysis`, `trino`, `duckdb`, `datafusion`, `polars`, `default`).
- [ ] `uv run pytest tests/test_example_dags.py -q` passa para todos os **7 arquivos de exemplo / 13 DAG IDs** com zero imports opcionais *eager*.
- [ ] Smoke test do wheel limpo sem dependências de desenvolvimento concluído com sucesso:

```bash
uv build --wheel --out-dir dist
uv venv --python 3.12 dist-smoke-venv
WHEEL=$(ls dist/*.whl)
uv pip install --python dist-smoke-venv/bin/python "${WHEEL}[all]" "apache-airflow>=3.3.1"
dist-smoke-venv/bin/python scripts/check_compatibility.py --profile current --label rc1-wheel-smoke
rm -rf dist-smoke-venv
```

- [ ] `uv run ruff format --check .` termina com exit `0`.
- [ ] `uv run zensical build --clean` termina com exit `0`, zero links quebrados e zero erros de build.

## 4. Corte de Empacotamento para Núcleo Mínimo (`1.0.0`)

Antes de criar a tag `1.0.0` GA, remova os padrões de compatibilidade `0.20.x` de `[project.dependencies]` no `pyproject.toml`:

- [ ] `[project.dependencies]` contém **apenas** o núcleo mínimo:
  - `apache-airflow-providers-common-sql>=1.31.0`
  - `pydantic>=2.12.5`
  - `minijinja>=3.1.0`
- [ ] Confirmar em um venv limpo que o `airsql` puro não instala mais `apache-airflow-providers-postgres`, `apache-airflow-providers-google`, `pandas`, `pyarrow`, `sqlalchemy`, `psycopg` ou `db-dtypes`.
- [ ] Confirmar que invocações sem extra necessário levantam `MissingExtraError` acionável informando pacote, extra e comando exato de instalação.
- [ ] Atualizar as expectativas de `scripts/check_compatibility.py` e da [Matriz de Compatibilidade](compatibility.md) caso alguma asserção dos perfis `extra-core` / `default` mude no corte GA.

## 5. Checklist de Evidências de Upgrade (`0.26.0` → `1.0.0rc1` → `1.0.0`)

Registre evidências concretas de verificação antes de promover de staging para produção:

| Verificação | Comando / Ação | Resultado esperado | Link de artefato / run | Responsável | Status |
| --- | --- | --- | --- | --- | --- |
| Upgrade de lockfile | `uv add "airsql[postgres,bigquery,dataframe]==1.0.0rc1"` (ou `pip install`) | Resolve sem conflitos contra `apache-airflow>=3.3.1` | `TBD (run CI / PR URL)` | `TBD` | `[ ]` |
| Auditoria de extras explícitos | Conferir se extras instalados batem com os imports das DAGs (`postgres`, `bigquery`, `dataframe`, opcionais `analysis`, `openlineage`, `trino`, `duckdb`, `datafusion`, `polars`) | Zero dependências ausentes ou inchadas sem intenção | `TBD (pip freeze / diff de lock)` | `TBD` | `[ ]` |
| Validação de `MissingExtraError` | Invocar um recurso opcional não instalado em um env `core` isolado | Levanta `MissingExtraError` com comando exato `pip`/`uv` | `TBD (artefato matriz compat)` | `TBD` | `[ ]` |
| Auditoria de URIs canônicas | Buscar `airsql://postgres/` e `airsql://bigquery/` no repositório de DAGs | `0` Asset URIs legadas com prefixo de dialeto | `TBD (log grep / PR URL)` | `TBD` | `[ ]` |
| Validação SQL offline | `airsql --version && airsql validate <sql> --schema <schema.json> --dialect postgres --strict` | Exit `0` sem erros de parse ou binding | `TBD (log CI)` | `TBD` | `[ ]` |
| Parse e smoke run em staging | Fazer parse de todas as DAGs e disparar tarefas representativas de leitura/escrita/transferência/SCD2 | Zero erros de parse; linhas e métricas `outlet_events` esperadas | `TBD (URL DagRun Airflow)` | `TBD` | `[ ]` |
| Round-trip XCom DataFrame / Parquet | Executar `@sql.dataframe` → `@sql.load_dataframe` entre scheduler e worker | Zero erros `TypeError` de serde; schema/dtypes preservados | `TBD (log de task Airflow)` | `TBD` | `[ ]` |

## 6. Checklist de Evidências e Procedimento de Rollback (`1.0.0rc1` → `0.26.0`)

### Procedimento

1. Restaure o pin/lockfile anterior e faça redeploy **conjunto** de scheduler, DAG processor e workers (nunca opere com versões misturadas do AirSQL):

```bash
# uv (preferencial)
uv add "airsql==0.26.0"
# ou restaure o lockfile:
git checkout -- pyproject.toml uv.lock && uv sync --frozen

# pip
pip install "airsql==0.26.0"
```

2. Limpe tabelas de staging e trabalho órfãs **somente após confirmar que nenhuma tentativa ativa é dona delas**:
   - Inspecione tabelas candidatas `_airsql_stg_*` e backups `_airsql_bak_*` (nunca execute `DROP ... CASCADE` em tabelas de backup).
   - Inspecione tabelas temporárias de escopo de schema (`temporary_mode='schema'`, por exemplo `tmp_etl.*`).
3. Audite cursores incrementais duráveis (`airsql.cursors`) em busca de escritas parciais em alvos não atômicos; reinicie ou faça backfill explícito das janelas afetadas.
4. Limpe ou rejeite quaisquer tarefas HITL pausadas em `awaiting_input` (`airsql.approvals`) antes de trocar a versão das DAGs, pois `ApprovalToken` se vincula a `RunFreshnessIdentity` e ao fingerprint do plano.

### Fronteiras Não Reversíveis do Airflow

!!! caution "Não faça downgrade do Apache Airflow abaixo dos pisos dos recursos ativos"
    - **Não faça downgrade do Apache Airflow abaixo de `3.3.1`** enquanto houver XComs de DataFrame pandas 3.x no banco de metadados ou object storage (`3.2.x–3.3.0` falham com `TypeError` ao desserializar `pandas.DataFrame`).
    - **Não faça downgrade do Apache Airflow abaixo de `3.4.0`** enquanto DAGs usando `asset_partition_key` lógico ou timetables de `airsql.partitions` estiverem implantadas.

### Tabela de Evidências de Rollback

| Verificação | Comando / Ação | Resultado esperado | Link de artefato / run | Responsável | Status |
| --- | --- | --- | --- | --- | --- |
| Downgrade do pin e redeploy | `uv add "airsql==0.26.0"` (ou `pip install "airsql==0.26.0"`) | Todos os componentes do Airflow reportam `0.26.0` | `TBD (log de deploy)` | `TBD` | `[ ]` |
| Limpeza de staging / temporárias | Consultar o catálogo do warehouse por `_airsql_stg_*`, `_airsql_bak_*` e `tmp_etl.*` órfãs | Zero tabelas órfãs de tentativas falhas da RC | `TBD (saída da checagem SQL)` | `TBD` | `[ ]` |
| Integridade do estado de cursores | Inspecionar registros persistidos em `airsql.cursors` dos pipelines revertidos | Nenhuma escrita parcial não registrada nem avanço prematuro de watermark | `TBD (dump / checagem cursor)` | `TBD` | `[ ]` |
| Piso do Airflow verificado | Conferir `airflow version` no scheduler, DAG processor e workers | `>= 3.3.1` (e `>= 3.4.0` se partições estiverem ativas) | `TBD (saída da versão)` | `TBD` | `[ ]` |
| DAG de smoke pós-rollback | Executar novamente parse e tarefa de smoke na `0.26.0` | Execução verde com saídas esperadas | `TBD (URL DagRun Airflow)` | `TBD` | `[ ]` |

## 7. Soak da RC e Aprovação Final Go/No-Go

- [ ] Soak da `1.0.0rc1` concluído com **`0` bloqueadores de release abertos**.
- [ ] `docs/changelog.md` e `docs/pt/changelog.md` atualizados com as notas finais da `1.0.0` e destaque da migração para núcleo mínimo.
- [ ] Pacote gerado e publicado no PyPI (`airsql==1.0.0`).
- [ ] Release do GitHub criada com tag, notas e referências a `#74` / `#75`.
- [ ] Smoke check pós-release executado a partir do PyPI (`uv pip install "airsql[all]==1.0.0"` + verificação de import e CLI `--version`).
- [ ] Aprovação Go/No-Go da release registrada (Mantenedor: `TBD`, Data: `TBD`).

## Páginas Relacionadas

- [Congelamento da API Pública (1.0.0)](reference/public-api-freeze.md) — superfície congelada, exceções, retries e extras
- [Qualificação de Release (1.0)](architecture/release-qualification.md) — suíte de qualificação em PG16, contratos (`1edd245`), benchmarks e matriz *live-cloud*
- [Matriz de Compatibilidade](compatibility.md) — versões verificadas e reproduções de incompatibilidade
- [Migrando do AirSQL 0.x para 1.0](migrations/airsql-0x-to-1x.md) — guia detalhado de upgrade e rollback
- [Guia de Interoperabilidade](guides/interoperability.md) — limites de dbt, SQLMesh, `dlt` e execução cross-engine
- [Guia de XCom e Armazenamento](guides/xcom-storage.md) — padrões de DataFrame, Polars e Parquet
- [Notas de Release](changelog.md) — histórico de versões
