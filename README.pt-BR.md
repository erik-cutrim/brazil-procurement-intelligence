# Brazil Procurement Intelligence

[English](README.md) · **Português (Brasil)**

Dados abertos de compras públicas brasileiras transformados em uma base pesquisável, analisável e
rastreável. Todo fato servido pode ser rastreado até o registro oficial de onde veio.

O projeto lê o Portal Nacional de Contratações Públicas (PNCP), o sistema de compras do governo
federal (Compras.gov.br) e o cadastro de empresas da Receita Federal (CNPJ). Integra as fontes
apenas por identificadores oficiais, testa cada camada e serve o resultado por uma API somente
leitura e uma interface web em português e inglês com busca híbrida (palavras-chave + semântica).
Os sinais para revisão (preços muito acima de compras comparáveis, fornecedores com cadastro
irregular, empresas abertas pouco antes de vencer) são calculados com regras públicas e
documentadas. Eles apontam padrões que merecem um segundo olhar, **nunca fraude**.

![Dossiê de uma contratação: campos, itens com posição de preço, sinal para revisão e registros de origem](docs/images/procurement.png)

## O que o projeto faz

- **Ingere** as APIs e os arquivos oficiais numa camada **Raw** imutável (cada resposta guardada
  como recebida, com SHA-256) e depois em Parquet tipado na camada **Bronze**, por meio de
  contratos de fonte executáveis: registros inválidos vão para quarentena e são contados, nunca
  descartados.
- **Integra** as fontes numa camada **Silver** canônica (PySpark local): registros de fontes
  diferentes só se unem por chaves confiáveis (número de controle do PNCP, número do item,
  sequencial do resultado, CNPJ), com precedência do PNCP, conflitos contados e uma linha de
  proveniência por registro de origem.
- **Enriquece** fornecedores e órgãos com o cadastro CNPJ (situação, início de atividade, CNAE,
  porte, Simples/MEI), lendo em streaming uma publicação mensal de 7 GB e guardando só os CNPJs
  referenciados.
- **Modela** marts **Gold** no formato das consultas, com dbt sobre DuckDB: referências de preço
  robustas por grupo comparável (mesmo código de catálogo e mesma unidade), sinais para revisão
  com suas evidências, agregados mensais e documentos de busca, tudo coberto por testes de dados.
- **Publica** uma execução Gold no PostgreSQL de forma atômica: um schema novo e completo é
  carregado, verificado e trocado numa única transação.
- **Busca** com texto completo em português, insensível a acentos, embeddings calculados em CPU
  local (ONNX, pgvector) e Reciprocal Rank Fusion, avaliados com consultas rotuladas pelo catálogo
  oficial.

## Arquitetura

```mermaid
flowchart LR
  subgraph Fontes
    PNCP[API do PNCP]
    CG[API + CSV do Compras.gov.br]
    RF[Publicações CNPJ da Receita Federal]
  end
  subgraph Batch["Batch (CLI procintel / imagem pipeline)"]
    RAW[(Raw: respostas + SHA-256)]
    BR[(Bronze: Parquet, contratos, quarentena)]
    SI[(Silver: entidades canônicas, Spark)]
    GO[(Gold: dbt sobre DuckDB, testes de dados)]
    EM[(Embeddings: ONNX em CPU, em cache)]
  end
  subgraph Servico["Serviço"]
    PG[(PostgreSQL 18 + pgvector)]
    API[FastAPI, somente leitura]
    WEB[Next.js, pt-BR + en]
    CADDY[Gateway Caddy]
  end
  PNCP --> RAW
  CG --> RAW
  RF --> RAW
  RAW --> BR --> SI --> GO --> PG
  GO --> EM --> PG
  PG --> API --> WEB
  CADDY --> API
  CADDY --> WEB
```

Um monólito modular num único repositório ([ADR 0001](docs/adr/0001-modular-monolith.md)): um
pacote Python com a CLI `procintel`, um projeto dbt, uma aplicação FastAPI e uma aplicação Next.js,
executados por um único projeto compose. Mais em
[docs/architecture/overview.md](docs/architecture/overview.md).

## Decisões de engenharia

Os documentos linkados nesta seção e nas seguintes estão em inglês.

| Decisão | Onde |
|---|---|
| Estado de Raw/Bronze em arquivos: manifestos de execução, checkpoints retomáveis, watermarks que só avançam em execuções completas | [ADR 0005](docs/adr/0005-file-based-ingestion-state.md) |
| Spark local em batch para a Silver (sem cluster), nunca no caminho das requisições | [ADR 0006](docs/adr/0006-local-batch-spark-for-silver.md) |
| Identidade entre fontes só por chaves oficiais; precedência e conflitos registrados | [ADR 0007](docs/adr/0007-cross-source-identity-and-provenance.md) |
| Enriquecimento CNPJ restrito às empresas referenciadas, minimizado, sem CPF em nenhum nome na Silver | [ADR 0008](docs/adr/0008-cnpj-registry-enrichment.md) |
| Gold com dbt sobre DuckDB; publicação atômica por troca de schema | [ADR 0009](docs/adr/0009-gold-dbt-duckdb-and-atomic-publication.md) |
| Modelo de embedding e índice vetorial escolhidos por um benchmark rotulado pelo catálogo | [ADR 0010](docs/adr/0010-semantic-search-model-and-index.md) |
| Regras de comparação de preços e dos sinais para revisão | [docs/methodology.md](docs/methodology.md) |

## Qualidade da busca

Em 200 consultas rotuladas pelo catálogo, sobre os 3.244 documentos da execução real
`gold-live-2b` (em média 5,2 contratações relevantes por consulta; método e custos na
[ADR 0010](docs/adr/0010-semantic-search-model-and-index.md)):

| Método | Recall@10 | MRR@10 | nDCG@10 | Consultas sem resultado |
|---|---|---|---|---|
| Texto completo (PostgreSQL) | 0,666 | **0,856** | **0,698** | 12 |
| Híbrida, e5-small (servido) | 0,656 | 0,823 | 0,646 | 0 |
| Híbrida, embeddinggemma-300m | **0,671** | 0,829 | 0,660 | 0 |
| Híbrida, e5-base | 0,647 | 0,804 | 0,626 | 0 |
| Híbrida, MiniLM-L12 | 0,606 | 0,696 | 0,548 | 0 |
| Só semântica, e5-small | 0,273 | 0,440 | 0,271 | 0 |

Os nomes do catálogo costumam repetir as palavras que os compradores escrevem, então o texto
completo sozinho já ordena melhor no topo. A busca híbrida abre mão de um pouco dessa precisão
para nunca devolver uma página vazia. O e5-small é o modelo servido: fica a 0,015 do melhor em
Recall@10, codifica uma consulta em 4,8 ms em vez de 21 ms e gera os embeddings do corpus cerca
de sete vezes mais rápido.

## Como rodar

Pré-requisitos: Docker com Compose v2, [uv](https://docs.astral.sh/uv/) 0.12.17 (o uv instala o
Python 3.13), Node.js 22, Java 17 ou 21 (Spark local), GNU Make.

```bash
make bootstrap          # dependências Python e web travadas; .env com senha aleatória do banco
make pipeline-sample    # offline: fixtures -> Bronze -> varredura CNPJ -> Silver no Spark -> Gold no dbt
make serve              # postgres, api, web e caddy; espera todos ficarem saudáveis
make smoke              # web e API pelo gateway
```

Abra <http://127.0.0.1:18080>. A API responde `503` até que uma execução Gold seja publicada. Para
publicar a amostra num banco de desenvolvimento:

```bash
make dev-db                                       # PostgreSQL em 127.0.0.1:15432 (projeto separado)
DATA_ROOT=data/sample uv run procintel embed --gold-run sample --model e5-small
DATA_ROOT=data/sample make publish-dev GOLD_RUN_ID=sample
```

Dados reais: `make refresh FROM=2026-11-24` roda o batch diário no host contra o banco de
desenvolvimento (ingestão a partir de cada watermark, Bronze, varredura CNPJ, Silver, Gold,
embeddings, publicação). Em produção, o mesmo batch roda na imagem `pipeline`
([docs/deploy.md](docs/deploy.md)).

| Alvo | O que faz |
|---|---|
| `make lint` / `make test` | Ruff, mypy (strict), ESLint, TypeScript / pytest (unitários, contrato, Spark, dbt) |
| `make test-serving` | testes no PostgreSQL: publicação, busca, API (usa `make dev-db`) |
| `make ingest-pncp` / `make ingest-compras` | ingestão incremental + Bronze + verificações (`FROM=` faz a carga inicial) |
| `make ingest-cnpj` | publicação CNPJ mais recente (~7 GB) e a varredura dos CNPJs referenciados |
| `make silver` / `make gold` | Silver a partir de todas as execuções elegíveis (`CNPJ_SCAN=`) / Gold de uma execução Silver |
| `make refresh` | o batch diário completo no host |
| `make source-smoke-pncp` / `make source-smoke-compras` | verificações rápidas das fontes, ao vivo |

Cada etapa, suas opções e sua organização em disco: [docs/pipeline.md](docs/pipeline.md).

## API

Tudo somente leitura (`GET`), sob `/api/v1`, com OpenAPI em `/api/v1/docs`:

| Caminho | Para quê |
|---|---|
| `/health/live`, `/health/ready`, `/meta/version` | probes e versão |
| `/meta/data-status` | a publicação servida: execuções, contagens de linhas, cobertura, modelo de embedding |
| `/search?q=&mode=hybrid\|lexical\|semantic&uf=&modality=` | contratações ranqueadas, com a posição em cada uma das duas buscas |
| `/procurements`, `/facets` | navegação com filtros |
| `/procurements/{id}` | itens, adjudicações e posições de preço, contratos, sinais, registros de origem |
| `/suppliers/{id}`, `/buyers/{id}` | dados cadastrais do CNPJ, atividade, sinais |
| `/signals`, `/prices/groups/{id}`, `/stats/overview` | sinais para revisão, um grupo de preço, visão geral |

## Dados, proveniência e dados pessoais

Só são usados dados públicos: PNCP, Compras.gov.br e os dados abertos do CNPJ
([DATA_SOURCES.md](DATA_SOURCES.md), [DATA_LICENSES.md](DATA_LICENSES.md),
[ATTRIBUTION.md](ATTRIBUTION.md)). Cada linha canônica tem uma linha de proveniência por registro
de origem (execução, arquivo Raw e seu SHA-256, horário da coleta), exibida em cada página.

Fornecedores pessoa física guardam na Silver só o tipo: sem CPF, sem nome. O CPF que o cadastro
embute na razão social de empresários individuais é removido, os arquivos de sócios nunca são
baixados, e endereços, telefones e e-mails do cadastro nunca saem da Raw.

## Organização do repositório

```
src/procurement_intel/      ingestão (pncp, comprasgov, cnpj), silver, gold, serving, busca, refresh, CLI
transform/gold/             projeto dbt: staging, intermediate, marts, testes de dados
apps/api/                   aplicação FastAPI e seus testes
apps/web/                   aplicação Next.js (pt-BR e inglês)
spark/jobs/                 pontos de entrada enxutos dos jobs Spark em batch
tests/                      unitários, contrato, Silver (Spark), Gold (dbt), serving (PostgreSQL)
infra/                      Dockerfiles (api, web, pipeline), Caddy, init do PostgreSQL, units systemd
docs/                       ADRs, arquitetura, referência do pipeline, metodologia, deploy
```

## Limites

A cobertura é a janela ingerida, não o histórico nacional. Não são ingeridos: os planos anuais de
contratações (PCA) do PNCP, as intenções de registro de preços (IRP), atas e documentos; e, no
Compras.gov.br, ARP, pesquisa de preços, módulo de contratos e SICAF. Os dados cadastrais são os de
uma única publicação mensal. Os itens do PNCP não têm vínculo com o catálogo federal, então seus
preços só são comparados por descrição idêntica.

## Contribuição e segurança

Veja [CONTRIBUTING.md](CONTRIBUTING.md) e [SECURITY.md](SECURITY.md). Licença do código:
[MIT](LICENSE); os dados seguem os termos de cada fonte ([DATA_LICENSES.md](DATA_LICENSES.md)).
