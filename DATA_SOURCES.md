# Data sources

**Stage 1 ingests no data.** This file becomes the register of every source the project
reads, and it must be updated in the same change that adds a source.

## Register

| Source | Publisher | Access method | Stage | Status |
|---|---|---|---|---|
| — | — | — | — | No source integrated yet |

Sources expected in later stages, not yet integrated or validated: PNCP (Portal Nacional
de Contratações Públicas), Compras.gov.br and the CNPJ public registry.

## Required information per source

When a source is added, record here:

- official name, publisher and canonical URL;
- access method (API, bulk download), endpoints and any rate limits;
- update frequency and coverage (time range, entities);
- the fields that carry provenance (source identifiers, publication timestamps);
- known quality issues and how invalid records are quarantined;
- the licence or terms of use, recorded in [DATA_LICENSES.md](DATA_LICENSES.md).
