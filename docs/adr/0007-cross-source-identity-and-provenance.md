# ADR 0007: Cross-source identity, precedence and provenance in Silver

- Status: accepted
- Date: 2026-09-22

## Context

PNCP (the national source of record created by Lei 14.133 art. 174) and Compras.gov.br (the
federal purchasing system, which also publishes the procurements it sends to PNCP) can
describe the same procurement, item and result. Compras.gov.br also publishes a federal
legacy (Lei 8.666) slice with no PNCP counterpart. Silver must integrate them without
inventing matches and without hiding disagreements.

## Decision

**Reliable keys only.** Records of different sources become one canonical entity only
through explicit identifiers:

| Entity | Canonical key | Cross-source link |
|---|---|---|
| procurement | `pncp:<numeroControlePNCP>` | Compras.gov.br `numeroControlePNCP` (checked against CNPJ/year/sequence) |
| procurement_item | `pncp:<control>#item=<n>` | Compras item → its procurement through `idCompra`; `n` = `numeroItemPncp` |
| award_result | `<item key>#result=<sequencialResultado>` | Compras result → its item through `idCompraItem` |
| contract | `pncp:<contract control number>` | PNCP only |
| supplier | `cnpj:<14 digits>` | legal person only (`tipoPessoa = PJ`, or the legacy "CNPJ Vencedor") |
| buyer | `unit:<cnpj>:<unit code>` / `entity:<cnpj>` / `comprasgov:uasg:<uasg>` | official codes only |
| catalog_item | `M:<codigoItem>` (CATMAT) / `S:<codigoServico>` (CATSER) | explicit code + type |

Without such a key the records stay distinct: `comprasgov:modern:<idCompra>`,
`comprasgov:legacy:<id_compra>`, `comprasgov:uasg:<uasg>`. Nothing is ever merged by
description, object, value, date, buyer name, embeddings or any similarity.

**Canonical IDs** are `sha256("<entity>|<ID_SCHEME>|<canonical key>")` with `ID_SCHEME =
v1`. A different key format or hash input is a new scheme, never a silent change (a test
pins the scheme).

**Precedence.** For a field both sources provide, PNCP wins. A PNCP null is filled by the
semantically equivalent Compras.gov.br field (the mapping is explicit in
`silver/transform.py`; e.g. `dataAberturaPropostaPncp` → `opening_at`, `codItemCatalogo` →
`catalog_code`). The canonical row carries `source_system` (the primary source) and
`source_count`.

**Conflicts.**
- *Identity conflicts* block the build (quality gate): two records of one source claiming
  the same canonical key; a Compras item whose own control number contradicts its parent's;
  a result whose PNCP item number contradicts its item's; sources disagreeing on who won a
  result (supplier or supplier type).
- *Non-identity value conflicts* (e.g. a different estimated unit price) keep the PNCP
  value, keep both source values in provenance/Bronze, and are counted in the quality report
  with severity `warning`. A divergence is never presented as an error of the publisher,
  fraud or bad faith.

**Detailed provenance.** `source_provenance` has one row per contributing source record
(entity type, canonical ID and key, source system and entity, source key, record hash, run,
endpoint family or file, Raw artifact and its SHA-256, fetch time, source update time,
access method `api`/`csv`). An entity merged from two sources has at least two rows.

**Natural persons.** Awards and contracts keep only the supplier type for `PF`; CPF and
names never enter Silver, and there is no person dimension. Raw and Bronze stay faithful to
the source (local only).

## Consequences

- Coverage of the cross-source link depends on Compras.gov.br publishing
  `numeroControlePNCP`; records without it stay Compras-only by design.
- PNCP catalogue codes are not linked to CATMAT/CATSER (the PNCP contract does not state
  the catalogue system); only Compras.gov.br codes are.
- Supplier names are kept as published for legal persons. Some micro-entrepreneur (MEI)
  company names embed a person's name; Stage 4 (CNPJ enrichment) will need a policy for them.
