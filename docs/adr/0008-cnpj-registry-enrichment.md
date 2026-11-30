# ADR 0008: CNPJ registry enrichment, scoped and minimised

- Status: accepted
- Date: 2026-11-30

## Context

Suppliers and buyers carry a CNPJ, but the procurement sources say little about the legal
entity behind it: whether it is active, when it started operating, its main economic
activity, size, legal nature and Simples/MEI options. Receita Federal publishes the whole
CNPJ register as monthly open-data releases (DATA_SOURCES.md). A release is about 7.9 GB of
zips: ~60 million establishments, including individual entrepreneurs whose company name is
often the owner's name followed by the owner's CPF, plus shareholder files (QSA) with
natural persons' names.

ADR 0007 left one point open: some supplier names already embed a person's CPF.

## Decision

**Raw keeps the official zips.** `procintel ingest cnpj` downloads one release from the
official share (WebDAV, no authentication) into `raw/source=cnpj/release=<YYYY-MM>/`, with
size check, SHA-256, ETag and the zip member recorded. Downloads resume with `Range` while
the ETag is unchanged. The shareholder files (`Socios*`), `Paises` and `Qualificacoes` are
never downloaded: no requirement uses them.

**Bronze is scoped to the CNPJs the procurement data references.** `procintel bronze cnpj`
reads the eligible procurement Bronze runs (the same eligibility rule as Silver) and
collects legal-person supplier CNPJs (`tipoPessoa = PJ`, 14 digits) and buyer entity CNPJs.
Each zip is streamed through Arrow's CSV reader (ISO-8859-1, quoted fields, official column
names) and only these rows are kept:

| Dataset | Rows kept |
|---|---|
| Empresas, Simples | the CNPJ roots in scope |
| Estabelecimentos | CNPJs in scope, and the head office of each root in scope |
| Cnaes, Naturezas, Municipios, Motivos | all (domain tables) |

Establishment address, phone, fax and e-mail columns never leave Raw. Lines with a wrong
field count are quarantined (file, line, counts, a hash of the line; never its text) and
counted. The scan records its scope digest, per-file counts and coverage (CNPJs requested,
found, and a capped list of those absent from the release).

Scoping on Bronze rather than Silver keeps the order linear: procurement Bronze → CNPJ scan
→ one Silver build that already joins the register.

**Silver gets two entities joined by official identifiers only.** `company`
(`cnpj_root:<8 digits>`) and `establishment` (`cnpj:<14 digits>`, the same key as the
canonical supplier). Codes are typed and labelled from the release's own domain tables or
the documented code lists; unknown codes keep their value with a null label. Impossible or
zero dates become null; `capital_social` becomes `decimal(18,2)`. Duplicate records of one
key in a release are kept deterministically (lowest record hash) and reported as warnings.

**Embedded CPFs never enter Silver.** A trailing group of exactly 11 digits is removed from
registry company names and from canonical supplier names (closing ADR 0007's open point).
The name itself stays: it is the public name of a legal entity in the official register.

## Consequences

- A refresh re-reads every zip of the release (about 10 minutes of CPU for 7 GB) because the
  parts are not split by CNPJ root. Nothing else scales with the national register.
- New suppliers seen after the scan are covered by the next scan; the Silver report shows
  how many suppliers and buyers lack a registry match.
- The release month is part of every registry row (`registry_release`): a status is "as of
  that release", not as of the award date.
