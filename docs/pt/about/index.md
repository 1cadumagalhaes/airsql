---
icon: lucide/info
description: "Por que o AirSQL existe: a resposta de uma equipe de dados de uma pessoa à descontinuação do astro-sdk e os princípios da API orientada a decorators."
---

# Sobre o AirSQL

O AirSQL é um framework de execução de SQL baseado em decorators para o Apache Airflow que simplifica o desenvolvimento de pipelines de dados com uma sintaxe limpa e pythônica.

## Filosofia

O AirSQL foi construído com uma filosofia simples: **fazer com que operações SQL no Airflow pareçam naturais**. Em vez de escrever instanciações verbosas de operadores, o AirSQL permite expressar suas operações de dados usando decorators Python intuitivos.

## História

O AirSQL surgiu de desafios reais em pipelines. Como uma equipe de engenharia de dados de uma pessoa só gerenciando múltiplos bancos de dados, ambientes e integrações de dados de clientes, eu precisava de uma forma escalável de manter pipelines de dados complexos.

A jornada começou com o `astro-sdk` da Astronomer. Depois de um ano construindo sobre ele, as limitações ficaram claras: falta de preservação de índices, restrições de chave estrangeira quebradas e gambiarras frequentes. Quando a Astronomer descontinuou o pacote em maio de 2025, a decisão de construir algo melhor foi óbvia.

Desde o lançamento do Airflow 3, venho projetando uma API com objetivos claros: código Python limpo, consultas fluidas entre PostgreSQL e BigQuery e movimentação de dados sem atritos entre provedores. O suporte a múltiplos bancos de dados foi um princípio central desde o primeiro dia, não algo pensado depois.

O que começou como um projeto de uma semana nascido da frustração evoluiu para um framework pronto para produção. Hoje ele lida com múltiplos tipos de dados e formatos de exportação/importação, atendendo a praticamente todos os casos de uso que encontramos.

## Princípios Principais

- **Design orientado a decorators**: Expresse operações de dados como funções Python
- **Segurança de tipos**: Type hints completos para suporte de IDE e validação
- **Suporte a múltiplos bancos**: Funciona perfeitamente com PostgreSQL, BigQuery e mais
- **Nativo do Airflow**: Construído especificamente para a TaskFlow API do Airflow

## Roadmap

O AirSQL está se aproximando da versão 1.0. Olhando para frente:

- **v1.x**: Consolidar o suporte a múltiplos bancos de dados, expandir a cobertura de provedores
- **v2.x**: Desacoplar o núcleo de execução SQL das dependências do Airflow, tornando o AirSQL compatível com qualquer orquestrador (incluindo versões mais antigas do Airflow e alternativas como Dagster, Prefect etc.), com operadores e decorators do Airflow como uma camada de integração separada

**Nota**: O AirSQL v1.x foi construído para o Airflow 3 e não é compatível com o Airflow 2.x. Se você precisa de suporte ao Airflow 2.x, considere aguardar a v2.x ou contribuir com o esforço.

## Mantenedor

O AirSQL é mantido por **Cadu Magalhaes**, um engenheiro de dados apaixonado por construir ferramentas que tornam o trabalho com dados mais simples e agradável.

## Comunidade

- **GitHub**: [1cadumagalhaes/airsql](https://github.com/1cadumagalhaes/airsql)
- **Issues**: Reporte bugs ou solicite recursos no [GitHub Issues](https://github.com/1cadumagalhaes/airsql/issues)

## Contribuindo

Contribuições são bem-vindas! Seja com:

- Relatos de bugs
- Solicitações de recursos
- Melhorias na documentação
- Contribuições de código

Visite o [repositório no GitHub](https://github.com/1cadumagalhaes/airsql) para começar.

## Licença

O AirSQL é distribuído sob a [Licença MIT](https://github.com/1cadumagalhaes/airsql/blob/main/LICENSE), tornando-o gratuito para uso em projetos pessoais e comerciais.

A proveniência e a atribuição de terceiros estão documentadas em [`THIRD_PARTY_NOTICES.md`](https://github.com/1cadumagalhaes/airsql/blob/main/THIRD_PARTY_NOTICES.md). Wheels e source distributions publicados no PyPI incluem `LICENSE` e `THIRD_PARTY_NOTICES.md`, sem código de terceiros vendorizado ou binários. O site de documentação hospeda localmente as fontes Inter e JetBrains Mono sob SIL OFL 1.1 (`docs/assets/fonts/`), e integrações de runtime e opcionais, como provedores do Apache Airflow e OpenLineage, continuam sendo dependências externas regidas por suas próprias licenças.
