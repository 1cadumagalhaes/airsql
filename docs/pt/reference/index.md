---
icon: lucide/book-open
description: "Documentação de API gerada automaticamente para cada classe, decorator, operador, sensor e transferência do AirSQL."
---

# Referência da API

Esta seção contém a documentação de API gerada automaticamente para todos os componentes do AirSQL.

## Módulos

- [Classes Principais](core.md) - Classes Table e File e utilitários principais
- [Análise SQL](analysis.md) - Vinculação SQL com escopo, reescrita de tabelas físicas e linhagem de colunas
- [Planejador](planner.md) - Guarda de tradução de dialeto, poda de projeção, pushdown seguro de predicados e planos de explicação cross-engine offline
- [Decorators](decorators.md) - Funções decorator SQL
- [Operadores](operators.md) - Classes principais de operação SQL
- [Sensores](sensors.md) - Classes de sensores SQL
- [Transferências](transfers.md) - Operadores de transferência de dados

## CLI

- [CLI Offline](../usage/cli.md) - Comandos `airsql validate`, `explain` e `lineage` sem execução de DAG ou acesso ao banco
