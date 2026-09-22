# Data licences

Two separate questions.

## Project code licence

**Pending the owner's decision.** Apache-2.0 has been proposed but not adopted. Until a
`LICENSE` file is added, no licence is granted and the repository stays private.

## Data licences and terms of use

| Source | Explicit dataset licence | Legal basis for public access | Redistribution | Attribution | Checked on |
|---|---|---|---|---|---|
| PNCP | **None found** | Lei 14.133/2021 art. 174 §4; open-data page (no login required) | **not explicitly defined** | cite PNCP as the source (project policy) | 2026-09-22 |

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
