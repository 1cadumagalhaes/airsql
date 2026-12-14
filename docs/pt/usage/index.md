---
icon: lucide/book-open
description: "Guias para as três famílias de ferramentas do AirSQL: operações de consulta, sensors e operadores de transferência."
---

# Guia de Uso

Guias detalhados para usar os operadores, sensors e operadores de transferência do AirSQL.

## Operações de Consulta

Execute consultas SQL com diversas estratégias de saída.

- [Visão Geral de Consultas](query/index.md) - Introdução às operações de consulta
- [Retornar DataFrame](query/dataframe.md) - Executar SQL e retornar um DataFrame pandas
- [Consulta para Tabela](query/query.md) - Executar SQL e gravar em uma tabela
- [Adicionar à Tabela](query/append.md) - Executar SQL e adicionar a uma tabela existente
- [Substituir Tabela](query/replace.md) - Executar SQL e substituir o conteúdo da tabela
- [Truncar e Recarregar](query/truncate.md) - Truncar a tabela e inserir novos dados
- [Merge/Upsert](query/merge.md) - Executar SQL e fazer merge com resolução de conflitos
- [Carregar DataFrame](query/load-dataframe.md) - Carregar DataFrame pandas diretamente
- [Merge de DataFrame](query/merge-dataframe.md) - Fazer merge de DataFrame com lógica de upsert
- [Extrair e Carregar](query/extract-and-load.md) - Extrair via SQL e carregar em uma única task
- [Extrair e Fazer Merge](query/extract-and-merge.md) - Extrair via SQL e fazer merge em uma única task
- [Verificações de Qualidade de Dados](query/check.md) - Executar validação de qualidade de dados
- [Operações DDL](query/ddl.md) - Executar instruções DDL

## Sensors

Monitore condições de banco de dados com sensors baseados em SQL.

- [Guia de Sensors](sensors/index.md) - Sensors SQL com lógica de retry

## Transferências

Mova dados entre sistemas diferentes.

- [Guia de Transferências](transfers/index.md) - Operadores de transferência para BigQuery, Postgres e GCS
