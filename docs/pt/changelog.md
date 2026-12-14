---
icon: lucide/list-checks
description: "Cada versão do AirSQL, com as mudanças mais relevantes e a versão em que cada uma foi lançada."
---

# Notas de Lançamento

## 0.18.1

Lançado em: 2026-07-29

### Destaques

- Mantém as partições do PostgreSQL no schema de destino configurado em vez de depender do `search_path` da conexão.
- Corrige partições criadas anteriormente em `public` pela `0.18.0` durante a próxima substituição.
- Aplica substituição de partições segura por schema tanto no caminho em lote quanto no legado.
- Trata valores de partição em string `DATE` e `TIMESTAMP` ao calcular limites superiores exclusivos.

### Notas

- A recuperação de partições só desanexa e remove uma relação comprovada via `pg_inherits` como pertencente à tabela pai de destino.
- Tabelas existentes não relacionadas com o mesmo nome não são removidas.

## 0.18.0

Lançado em: 2026-07-29

### Destaques

- Adiciona carregamento com memória limitada para transferências do BigQuery para o PostgreSQL, com leitores em lote para Parquet, CSV e JSONL.
- Processa objetos do GCS sequencialmente e evita downloads redundantes do objeto inteiro para reportar tamanho.
- Faz streaming da conversão de linhas do PostgreSQL em vez de materializar uma lista completa de tuplas.
- Adiciona staging no PostgreSQL para upserts entre lotes e troca de partições (*partition exchange*).
- Adiciona extração em chunks do PostgreSQL com shards de saída opcionais limitados por tamanho no GCS.
- Adiciona validação de schema drift por lote e limpeza mais segura de arquivos temporários.

### Compatibilidade

- A semântica existente de append, replace, retry e transação permanece inalterada.
- Operações de upsert e partição mantêm publicação atômica via staging no PostgreSQL.
- Exportações não fragmentadas (*non-sharded*) do PostgreSQL para o GCS continuam disponíveis por compatibilidade.

## 0.17.0

Lançado em: 2026-07-20

### Destaques

- Suporta renderização de templates do Airflow 3.3 nos operadores e transferências do AirSQL.

## 0.16.0

Lançado em: 2026-06-25

### Destaques

- Renderiza templates do AirSQL em tempo de execução para uma configuração dinâmica de tasks mais confiável.

## 0.15.0

Lançado em: 2026-05-27

### Destaques

- Usa uma tabela de staging para upserts do `GCSToPostgresOperator`.
- Deduplica linhas recebidas para upsert por `conflict_columns`, mantendo a última linha.
- Carrega dados de upsert em staging pelo caminho de inserção tipada em vez de upserts em lote no lado do cliente.
- Preserva tipos escalares em carregamentos do PostgreSQL ao extrair valores escalares do PyArrow.
- Evita `pandas.to_sql` nos caminhos restantes de append e partição do `GCSToPostgresOperator` que podiam converter colunas inteiras anuláveis para texto.
- Ignora atualizações sem efeito (*no-op*) no PostgreSQL usando `IS DISTINCT FROM` para reduzir WAL, *dead tuples* e desgaste de índices.

### Notas

- O caminho de upsert com tabela de staging mantém o comportamento existente de `conflict_columns`, mas executa o merge como um `INSERT ... SELECT ... ON CONFLICT` baseado em conjunto a partir de uma tabela temporária.
- Se houver chaves de conflito duplicadas no DataFrame recebido, o AirSQL mantém a última linha antes do staging. Isso preserva o comportamento prático anterior de *last-write-wins*, evitando erros de atualização duplicada no PostgreSQL.
- Esta versão substitui a `0.14.4`, que publicou brevemente a mesma mudança de upsert em tabela de staging antes de a linha de lançamento ser corrigida para `0.15.0`.

## 0.14.4

Lançado em: 2026-05-27

- Adicionados upserts com tabela de staging para o `GCSToPostgresOperator`.
- Substituída pela `0.15.0`.

## 0.14.3

Lançado em: 2026-05-27

- Normaliza valores de merge de DataFrame no PostgreSQL antes da inserção.
- Converte valores escalares do PyArrow em valores nativos do Python antes de enviar linhas ao PostgreSQL.
- Usa inserção tipada de linhas nos caminhos restantes de append do `GCSToPostgresOperator` em vez de `pandas.to_sql`.
- Adiciona guarda contra atualizações sem efeito (*no-op*) nos caminhos de upsert/merge do PostgreSQL com `IS DISTINCT FROM`.

## 0.14.2

Lançado em: 2026-05-27

- Preserva tipos escalares ao carregar tabelas particionadas do PostgreSQL.
- Substitui o carregamento `pandas.to_sql` em tabela temporária da troca de partição pelo mesmo caminho de inserção tipada de linhas usado em carregamentos `replace`.
- Adiciona cobertura de testes de regressão para carregamentos de partições com inteiros anuláveis.

## 0.14.1

Lançado em: 2026-05-27

- Preserva tipos escalares de DataFrame em carregamentos `replace` e `upsert` do PostgreSQL.
- Remove conversão indiscriminada com `astype(object)` na geração de tuplas.
- Mantém valores numéricos, booleanos e anuláveis como valores nativos do Python, continuando a serializar valores `dict` e `list` como strings JSON.

## 0.14.0

Lançado em: 2026-05-27

- Adiciona `schema_overrides` ao `PostgresToBigQueryOperator` e ao `PostgresToGCSOperator`.
- Permite que quem chama force tipos de campo específicos no BigQuery quando a inferência de schema detecta um tipo de expressão diferente no PostgreSQL.
- Aplica `schema_overrides` após a inferência tanto no caminho de geração de schema baseado em COPY quanto no baseado em pandas/pyarrow.
- Corrige o mapeamento de `timestamptz` do PostgreSQL para carregamentos no BigQuery, mapeando para `TIMESTAMP` em vez do inválido `TIMETIME`.
- Alinha a configuração de lint do Ruff à toolchain atualizada usada pelo CI.

## Links

- [Lançamentos no GitHub](https://github.com/1cadumagalhaes/airsql/releases)
- [Pacote no PyPI](https://pypi.org/project/airsql/)
