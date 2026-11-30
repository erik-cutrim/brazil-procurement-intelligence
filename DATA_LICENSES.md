# Data licences

Two separate questions.

## Project code licence

**Pending the owner's decision.** Apache-2.0 has been proposed but not adopted. Until a
`LICENSE` file is added, no licence is granted and the repository stays private.

## Data licences and terms of use

| Source | Explicit dataset licence | Legal basis / official statement | Redistribution | Attribution | Checked on |
|---|---|---|---|---|---|
| PNCP | **None found** | Lei 14.133/2021 art. 174 §4; open-data page (no login required) | **not explicitly defined** | cite PNCP as the source (project policy) | 2026-09-22 |
| Compras.gov.br | catalogue metadata says **"Creative Commons Attribution"** (no version) | open-data portal: data "podem ser livremente acessadas, utilizadas, reutilizadas e redistribuídas por qualquer pessoa" | allowed by the official statement; licence version unstated | cite Compras.gov.br / MGI as the source | 2026-09-22 |
| CNPJ (Receita Federal) | dados.gov.br entry "Cadastro Nacional da Pessoa Jurídica - CNPJ" says **"Creative Commons Attribution"** (no version), monthly updates | published by Receita Federal as open data; the gov.br site footer (CC BY-ND 3.0) covers the site's own content, not this dataset | allowed by the catalogue licence; version unstated | cite Receita Federal do Brasil as the source | 2026-11-30 |

### PNCP, in detail

What was checked:
- the PNCP open-data and manuals pages on gov.br;
- Manual de Integração v2.6;
- Manual API Consultas v1.0;
- both production OpenAPI documents, whose `info.license` and `info.termsOfService` are
  empty;
- a search of dados.gov.br.

What exists:

- **Legal basis:** Lei nº 14.133/2021, art. 174 §4: "O PNCP adotará o formato de dados
  abertos e observará as exigências previstas na Lei nº 12.527, de 18 de novembro de 2011"
  (Lei de Acesso à Informação). Text read from planalto.gov.br.
- **Open-data page:** consultations "podem ser feitas sem necessidade de cadastro ou login".
- **gov.br footer:** "Todo o conteúdo deste site está publicado sob a licença Creative
  Commons Atribuição-SemDerivações 3.0 Não Adaptada". This covers the **website content**.
  It is **not** stated to apply to the data returned by the APIs, and this project does not
  treat it as the dataset licence.

What is missing: an explicit licence or terms of use for the PNCP datasets/APIs. Until one
is found, redistribution terms are **undetermined**. Any public redistribution of PNCP data
needs an owner decision (and, if needed, legal review) first. Whatever the outcome, the
project keeps provenance and attributes PNCP as the source.

### Compras.gov.br, in detail

What was checked (2026-09-22): the Portal de Dados Abertos em Compras Públicas and the
"Compras Públicas em Dados Abertos" pages on gov.br; the dados.gov.br catalogue entry
"Compras Públicas do Governo Federal" (rendered, since the page is a JavaScript application);
Manual API v2.0 and the CSV manual; the production OpenAPI (`info` has title, description and
version only: no `license`, no `termsOfService`); the official Postman collection; the CSV
repository index.

Recorded separately, as found:

1. **Official open-data / reuse statement** (Portal de Dados Abertos em Compras Públicas,
   <https://www.gov.br/compras/pt-br/cidadao/portal-de-dados-abertos>): "Dados Abertos são
   informações que podem ser livremente acessadas, utilizadas, reutilizadas e redistribuídas
   por qualquer pessoa. Este portal disponibiliza dados do Sistema Integrado de
   Administração e Serviços Gerais (SIASG) e do Compras.gov.br…". The same page links the
   API and the CSV repository.
2. **Dataset licence in the national catalogue** (dados.gov.br, "Compras Públicas do Governo
   Federal", Seges/MGI, metadata last changed 09/09/2024): "Licença: Creative Commons
   Attribution". The catalogue states **no version** (e.g. 4.0) and the licence text is not
   repeated in the API, the manuals or the CSV repository. The project records it as
   catalogue metadata, exactly as written, and does not complete it with a version.
3. **API terms:** none published (OpenAPI `info` has no licence or terms; the Manual has no
   terms-of-use section).
4. **CSV terms:** none beyond items 1 and 2 (the repository is a plain directory index; the
   CSV manual has no licence section).
5. **Website content licence** (gov.br footer): "Todo o conteúdo deste site está publicado
   sob a licença Creative Commons Atribuição-SemDerivações 3.0 Não Adaptada". This covers
   the **website content**; it is not stated to apply to the data, and the project does not
   treat it as the dataset licence.

Project reading: reuse and redistribution are allowed by the publisher's statement, and the
catalogue names Creative Commons Attribution (version unstated), so Compras.gov.br / MGI is
always attributed as the source. Before any public redistribution of derived data, the owner
decides (with legal review if needed) how to cite the unversioned licence. Personal data in
the records (natural-person suppliers, civil servants' names) is governed by the LGPD
regardless of the licence and is never exposed by this project.
