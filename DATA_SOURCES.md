# Data sources

Register of every source the project reads. Update it in the same change that adds or
alters a source. Everything below was verified on **2026-09-22** against official
documentation and live GET requests.

| Source | Publisher | Access | Stage | Status |
|---|---|---|---|---|
| PNCP — Portal Nacional de Contratações Públicas | Federal Government (see below) | public REST APIs, no auth | 2 | Raw/Bronze (batch CLI); Silver input |
| Compras.gov.br (dados abertos) | Ministério da Gestão e da Inovação em Serviços Públicos (MGI), Seges | public REST API, no auth; official CSV files | 3 | Raw/Bronze (API and CSV); Silver input |

| CNPJ — Cadastro Nacional da Pessoa Jurídica (dados abertos) | Receita Federal do Brasil | public WebDAV share, no auth; monthly zip releases | 4 | Raw (zips); Bronze scoped to referenced CNPJs; Silver `company`/`establishment` |

## PNCP

### Publisher and official references

- Created by Lei nº 14.133/2021, art. 174 as the official site for centralized, mandatory
  disclosure of procurement acts. It is managed by the Comitê Gestor da Rede Nacional de
  Contratações Públicas (art. 174 §1). Both OpenAPI documents list Serpro as the API contact.
- Portal: <https://pncp.gov.br>
- Open data page: <https://www.gov.br/pncp/pt-br/acesso-a-informacao/copy_of_dados-abertos>.
  It states that "todas as buscas podem ser feitas sem necessidade de cadastro ou login".
  The URL `/acesso-a-informacao/dados-abertos` answered "Conteúdo Restrito" (login required).
- Manuals page: <https://www.gov.br/pncp/pt-br/pncp/copy_of_manuais>
  - **Manual de Integração do PNCP v2.6 (current, 31/08/2026)**: <https://pncp.gov.br/manual/pt-br/latest/>
  - **Manual PNCP API Consultas, Versão 1.0** (PDF linked from the manuals page)
- OpenAPI (production):
  - `https://pncp.gov.br/api/consulta/v3/api-docs`: "API PNCP CONSULTA" 1.0, OAS 3.0.1, 12 paths
  - `https://pncp.gov.br/api/pncp/v3/api-docs`: "API PNCP" 1.0, OAS 3.0.1, 119 paths

### Authentication

None for the GETs used. Manual v2.6 §5.4: "O acesso ao Portal de consultas é público. Já as
APIs de manutenção (serviços de inserção, retificação ou exclusão de dados) requerem
autenticação/autorização". The OpenAPI declares `bearerAuth` only on write operations. The
project sends no credentials; requests carry a User-Agent that identifies the project.

### Endpoints used

| Family (Raw dir) | Request | Response | Empty answer |
|---|---|---|---|
| `modalidades` | `GET /api/pncp/v1/modalidades?statusAtivo=true` | JSON array (domain table) | — |
| `contratacoes_publicacao` | `GET /api/consulta/v1/contratacoes/publicacao?dataInicial=AAAAMMDD&dataFinal=AAAAMMDD&codigoModalidadeContratacao=N&pagina=P&tamanhoPagina=50` | page envelope of `RecuperarCompraPublicacaoDTO` | `204` (none / past the last page) |
| `itens` | `GET /api/pncp/v1/orgaos/{cnpj}/compras/{ano}/{sequencial}/itens?pagina=P&tamanhoPagina=50` | JSON array of `RecuperarCompraItemSigiloDTO` | `200 []` past the end (observed), `204` (documented) |
| `resultados` | `GET /api/pncp/v1/orgaos/{cnpj}/compras/{ano}/{sequencial}/itens/{numeroItem}/resultados` | JSON array of `RecuperarCompraItemResultadoDTO` | `204` |
| `contratos` | `GET /api/pncp/v1/orgaos/{cnpj}/contratos/contratacao/{ano}/{sequencial}?pagina=P&tamanhoPagina=50` | page envelope of `RecuperarContratoDTO` (contracts and empenhos) | `404` "Não há contrato publicado no PNCP para esta contratação." (observed), `204` |

- `codigoModalidadeContratacao` is required. Without it the API answers `400`, so
  discovery iterates the **active modalidades from the domain table**. On 2026-09-22 the
  table listed 19 active codes (1–19).
- **Envelope:** `data`, `totalRegistros`, `totalPaginas`, `numeroPagina`, `paginasRestantes`,
  `empty`. Pages start at 1, and the last page has `paginasRestantes = 0`.
- **Not used:** the detail endpoint `GET /api/consulta/v1/orgaos/{cnpj}/compras/{ano}/{sequencial}`.
  Its DTO only adds `existeResultado` and the `orcamentoSigiloso*` fields to the listing
  DTO, and item-level `temResultado` already drives result fetching.
- **Also not used:** PCA, IRP, atas and documents/attachments.

### Fields used

The typed contracts (`src/procurement_intel/ingestion/pncp/contracts.py`) and the Bronze
schemas (`bronze.py`) list every modelled field. In short:
- identity: `numeroControlePNCP`, `orgaoEntidade.cnpj`, `anoCompra`, `sequencialCompra`,
  `numeroItem`, `sequencialResultado`, contract control numbers;
- dates: publication, inclusion, update, global update, result, signature and validity;
- organisation and unit;
- modalidade and modo de disputa;
- object;
- estimated, awarded and contract values;
- item quantity, unit and prices;
- supplier fields of results and contracts.

Other documented fields are preserved as `source_extra_json`.

### Refresh behaviour and incremental strategy

- Discovery is by **publication date** (`dataPublicacaoPncp`, day granularity), per modalidade.
- Records carry `dataAtualizacao` and `dataAtualizacaoGlobal`. PNCP also offers
  `GET /api/consulta/v1/contratacoes/atualizacao`, which lists procurements by **global update
  date**. It was verified live: it returned records published earlier and updated on the
  queried day. **Stage 2 does not use it.** Updates to procurements published before the
  incremental overlap window are therefore not captured, and a separate update-driven
  discovery would be needed for that (see ADR 0005).

### Provenance keys

- Procurement: `numeroControlePNCP` = `CNPJ(14)-1-sequencial(6)/ano`. The contract checks
  it against `orgaoEntidade.cnpj`, `anoCompra` and `sequencialCompra`.
- Item: `<numeroControlePNCP>#item=<numeroItem>`.
- Result: `<item key>#resultado=<sequencialResultado>`.
- Contract: its own `numeroControlePNCP` (`CNPJ-2-sequencial/ano`), linked to the procurement it
  was fetched through.

### Rate limits

**Not documented.** No rate limit appears in Manual API Consultas v1.0, in Manual de
Integração v2.6 (access, recommendations and support sections), or in either OpenAPI
document, which declare no `429` response. No rate-limit headers were observed. The
project's defaults (concurrency 2, ≤ 2 requests/s) are its own conservative choices.

### Divergences between documentation and live behaviour (2026-09-22)

| Topic | Documentation | Observed | Handling |
|---|---|---|---|
| `tamanhoPagina` on `/contratacoes/publicacao` | Manual v1.0: default 50, up to 500. OpenAPI: min 10, max 50 | default **10**; `51` → `400 "Tamanho de página inválido"`; `9` → `400` | always send `tamanhoPagina=50` |
| Code fields (`situacaoCompraId`, `situacaoCompraItem`, `tipoBeneficio`, `situacaoCompraItemResultadoId`) | OpenAPI: string | integers | accept both, typed `int64` |
| Contracts of a procurement with none published | OpenAPI: no `404` declared | `404` with the message above | `404` on page 1 = no contracts, counted in the manifest; any other unexpected status (including `404` on a later page) fails the run |
| Items of a listed procurement (observed 2026-11-30) | — | `api/consulta` lists and serves `44892693000140-1-000300/2026`; `api/pncp` answers its items with `404` `"Contratação não cadastrada."`, persistently | that exact answer on page 1: procurement kept without children, counted (`items_unregistered`) and listed (`items_unregistered_keys`) in the manifest; any other `404` fails the run |
| Contract DTO | `api/consulta`: no `*ParteEnvolvida`, `TipoContrato{id,nome}` | `api/pncp` (used): `*ParteEnvolvida` and `TipoContratoDTO{…,descricao,statusAtivo}` | contract follows `api/pncp` |
| Error bodies | — | two shapes (`"status": "400"` vs `400`) | error bodies are kept in Raw, not parsed |
| Manual site | — | intermittent TCP resets on `pncp.gov.br/manual` | the client retries network errors |

### Personal data

Results and contracts can identify **natural-person suppliers** (`tipoPessoa = "PF"`, CPF in
`niFornecedor`, name). These fields are stored faithfully in the local Raw and Bronze layers
only. They are never exposed by the API or web app, and there is no person search, scoring
or enrichment. Quarantine previews redact them, and committed fixtures are synthetic.

### Known limitations

- Updates to already-published procurements are only re-read inside the overlap window.
- Discovery granularity is one day. A day with very many records for one modalidade is
  paged at 50 records per request.
- No dataset licence has been found (see [DATA_LICENSES.md](DATA_LICENSES.md)).

## Compras.gov.br

Verified on **2026-09-22** against the official documentation below and live GET requests
(37 to the API, 7 to the CSV repository: 4 directory indexes and 3 ranged reads of the first
32 KiB of each daily file). The runtime uses **production only**
(`https://dadosabertos.compras.gov.br`); the `-hml` environment is refused by configuration.

### Publisher and official references

- Publisher: Ministério da Gestão e da Inovação em Serviços Públicos (MGI), Secretaria de
  Gestão e Inovação (Seges) / Delog. Data of SIASG and Compras.gov.br.
- **Manual do Usuário – API do Compras.gov.br, Versão 2.0 – Fev/26** (history 01/2026; page
  updated 23/07/2026): <https://www.gov.br/compras/pt-br/acesso-a-informacao/manuais/manual-dados-abertos>
- **Manual de Acesso aos Arquivos de Compras Públicas** (CSV, updated 04/08/2026), same page.
- Production OpenAPI: `https://dadosabertos.compras.gov.br/v3/api-docs` — "API Compras.gov.br"
  1.0.0, OAS 3.1.0, 77 paths; interactive documentation at `/swagger-ui/index.html`.
- Official Postman collection "dadosabertos.compras.gov - v.2.0.0" (read for extra facts; it
  adds none about limits, and one of its requests points the Lei 14.133 `_Id` example to a
  legacy path).
- Open-data portal: <https://www.gov.br/compras/pt-br/cidadao/portal-de-dados-abertos>;
  catalogue entry: <https://dados.gov.br/dados/conjuntos-dados/compras-publicas-do-governo-federal>.
- CSV repository: <https://repositorio.dados.gov.br/seges/comprasgov/>.

### Authentication

None for the GETs used. The OpenAPI declares a `bearerAuth` scheme only for user
administration endpoints (`/usuarios/*`, `/autenticacao/login`) and no security requirement
on the data endpoints; every live GET worked without credentials. The project sends none.

### Endpoints used (families = Raw sub-directories)

| Family | Request | Notes |
|---|---|---|
| `contratacoes` | `GET /modulo-contratacoes/1_consultarContratacoes_PNCP_14133?pagina&tamanhoPagina&dataPublicacaoPncpInicial&dataPublicacaoPncpFinal&codigoModalidade` | discovery (Lei 14.133); `codigoModalidade` required |
| `contratacao_itens` | `GET /modulo-contratacoes/2.1_consultarItensContratacoes_PNCP_14133_Id?tipo=idCompra&codigo=<idCompra>` | all items of one procurement |
| `contratacao_resultados` | `GET /modulo-contratacoes/3.1_consultarResultadoItensContratacoes_PNCP_14133_Id?tipo=idCompra&codigo=<idCompra>` | all results of one procurement; called when the listing (`existeResultado`) or an item (`temResultado`) says there is one |
| `legado_licitacoes` | `GET /modulo-legado/1_consultarLicitacao?pagina&tamanhoPagina&data_publicacao_inicial&data_publicacao_final&pertence14133=false` | federal legacy (Lei 8.666) |
| `legado_itens` | `GET /modulo-legado/2.1_consultarItemLicitacao_Id?id_compra=<id_compra>` | items (and the winner) of one licitação |
| `catalogo_material_itens` | `GET /modulo-material/4_consultarItemMaterial?pagina&tamanhoPagina[&codigoItem]` | CATMAT items |
| `catalogo_servico_itens` | `GET /modulo-servico/6_consultarItemServico?pagina&tamanhoPagina[&codigoServico]` | CATSER items |

- **No global item/result scans.** Items and results are fetched per procurement through the
  `_Id` endpoints, which take no page parameter and returned whole sets (183 items in one
  answer). An `_Id` answer with fewer records than `totalRegistros` or with
  `paginasRestantes > 0` fails the run.
- **Modalidade codes:** the listing needs one Compras.gov.br code per call (`5` = Pregão,
  `6` = Dispensa…). They are **not** the PNCP domain ids (`codigoModalidade 5` returns
  `modalidadeIdPncp 6`). There is no domain endpoint; discovery iterates the 13 codes listed
  in Manual v2.0 §10.1 (1, 2, 3, 4, 5, 6, 7, 12, 20, 22, 33, 44, 57).
- **Not used:** Pregões, Compras sem Licitação, RDC, ARP, Contratos (module 09), Pesquisa de
  Preços, PGC, UASG, Fornecedor/SICAF, OCDS, and the catalogue unit endpoints (see Silver).
  Contracts come from PNCP only; Compras.gov.br also announced instability of module 09
  (Comunicado nº 18/26, 08/05/2026).

### Envelope, pagination, empty answers, errors (observed)

- Every answer is `{"resultado": [...], "totalRegistros", "totalPaginas", "paginasRestantes"}`
  (no page number field).
- `tamanhoPagina` accepts **10..500** (Manual: "limite máx. de 500"); `501` → `400` with the
  plain-text body "Informe um número de paginação no intervalo de 10 a 500". The project
  uses 500 (10 in fixtures and the live smoke).
- "No records" and "past the last page" are `200` with an empty `resultado`
  (`paginasRestantes = 0`); an unknown `idCompra` on an `_Id` endpoint is `200` + empty.
- A missing required parameter is `404 {"statusCode": 404, "message": "Resource not found"}`
  (not `400`).
- Any status other than `200` fails the run; the answer is kept under Raw `errors/` and asked
  again on resume. Only network errors, timeouts, 408, 429 and 5xx are retried.

### Dates and types (observed)

- **Lei 14.133 listing:** `dataPublicacaoPncpFinal` is **exclusive** — the same day for both
  bounds returned 0 records although the day had 385; `[D, D+1]` returned exactly day D. The
  project sends `final = last day + 1`.
- **Legacy listing:** `data_publicacao_final` is inclusive; windows up to 365 days (Manual).
- Timestamps are Brasília local time without offset (`2026-08-03T11:41:23`; catalogue with
  microseconds). Item `dataResultado` is `"2026-08-31 00:00:00.0000000"`; result
  `dataResultadoPncp` is `"2026-08-31T00:00:00"`; legacy dates are `YYYY-MM-DD`.
- Money and quantities are JSON numbers (the Manual says "Inteiro"); parsed as exact
  decimals. Some codes are strings (`situacaoCompraItem "2"`, `tipoBeneficio "4"`,
  `unidadeOrgaoCodigoUnidade "030100"`); legacy `decreto_7174` is the string `"false"` and
  `sustentavel` is `0`/null.
- `idCompra` is 17 characters; `idCompraItem` = `idCompra` + 5-digit item number;
  `idContratacaoPNCP` equalled `numeroControlePNCPCompra` and the procurement's
  `numeroControlePNCP` in every sample. `numeroItemCompra` equalled `numeroItemPncp`.
- Catalogue codes were null on the 2026 items sampled, in Compras.gov.br and in PNCP alike.
- **Freshness:** on 2026-09-22 the newest publication day served was 2026-09-14 (records of
  09-15 onwards absent): a lag of 8 days observed once, not a source SLA.
  `COMPRASGOV_PUBLICATION_LAG_DAYS` (default 8) only sets the default end of an incremental
  window (`today − 8 days`), so that days surely not published yet are not queried. It is
  never taken as proof that a day is complete.
- **Watermark (Lei 14.133 stream only):** a succeeded, complete, full-scope incremental run
  moves the watermark only up to the newest publication day for which some modalidade
  returned records (`watermark_candidate` in the run manifest). Days at the end of the
  window that were empty in every modalidade may just not be replicated yet. They are
  queried and recorded as queried (`effective_to`), but they do not move the watermark, and
  the next run deliberately reads them again: it starts at `watermark + 1 − overlap`.
  Empty days before a day with records count as covered, because the source has already
  published past them. A run with only empty days succeeds and leaves the watermark
  unchanged (`watermark_note`: "no confirmed publication horizon…"). The confirmed day is
  saved in the run checkpoint with every listing page, so a resumed run reaches the same
  value as a continuous one. With windows longer than one day (`COMPRASGOV_WINDOW_DAYS`),
  the confirmed day is the first day of the newest non-empty window (conservative).
  Example: a run queried through 2026-09-14 with records up to 2026-09-12 records a
  confirmed horizon of 2026-09-12 and moves the watermark to 2026-09-12.
- The update filter documented for the listing (`dataAualizacaoPncp`, spelled so) had no
  observable effect (same 385 records); it is not used.

### Natural keys

| Entity (Bronze) | Key | Parent |
|---|---|---|
| `modern_procurements` | `idCompra` (cross-source: `numeroControlePNCP`) | — |
| `modern_items` | `idCompraItem` | `idCompra` |
| `modern_results` | `<idCompraItem>#resultado=<sequencialResultado>` (unique in samples) | `idCompraItem` |
| `legacy_procurements` | `id_compra` | — |
| `legacy_items` | `id_compra_item` | `id_compra` |
| `catalog_material_items` / `catalog_service_items` | `M:<codigoItem>` / `S:<codigoServico>` | — |

### CSV repository (backfill path)

- Layout: `diario/`, `mensal/`, `anual/` (each with "latest" files and year folders
  2021…2026), plus `catalogo_cnbs/` and `compras_legado/` (not used). Daily files are
  "registros novos e/ou alterados" of one day.
- Files: `comprasGOV-<diario|mensal|anual>-VW_FT_PNCP_COMPRA-…csv` (procurements),
  `…VW_FT_PNCP_COMPRA_ITEM…` (items), `…VW_DM_PNCP_ITEM_RESULTADO…` (results). Sizes on
  2026-09-22 (latest): daily 2 MB / 23 MB / 3 MB; monthly 14 MB / 282 MB / 33 MB; annual
  157 MB / **2 GB** / 388 MB. The "latest" files were last modified on 2026-07-16.
- Format (first 32 KiB read via HTTP Range): UTF-8, comma-separated, header row;
  59/57/48 snake_case columns (`numero_controle_PNCP`, `ID_contratacao_PNCP`,
  `cod_item_catalogo`…), not the API's camelCase; booleans `True`/`False`; numbers written
  as `36000.0`; timestamps `YYYY-MM-DD HH:MM:SS`; empty = null. The procurement file has a
  current-row flag `ind_atual`.
- Import: `procintel import compras-csv` takes one local file (never crawls or downloads),
  copies it into Raw with SHA-256/size/import time/declared origin URL (only
  `https://repositorio.dados.gov.br/seges/comprasgov/…` is accepted), requires the observed
  header, maps each column explicitly to the API field of the same meaning (Bronze columns
  are identical for API and CSV rows; tests prove it), keeps CSV-only columns in
  `source_extra_json`, counts `ind_atual = False` rows as superseded, and never moves a
  watermark.

### Rate limits

**Not documented.** Nothing in Manual v2.0, the OpenAPI (no `429`), the Postman collection or
the portal pages; no rate-limit or `Retry-After` headers observed (responses carry Azure
Front Door headers). The shared client's conservative defaults apply (concurrency 2,
≤ 2 requests/s).

### Divergences between documentation and live behaviour (2026-09-22)

| Topic | Documentation | Observed | Handling |
|---|---|---|---|
| Final publication date (Lei 14.133 listing) | "Data final da publicação" | exclusive | send last day + 1 |
| Missing required parameter | — | `404 Resource not found` | fails the run (evidence kept) |
| Money fields | Manual: "Inteiro" | decimals | exact decimals |
| `unidadeOrgaoCodigoUnidade` (items) | Manual: Inteiro; Postman example: number | string (`"030100"`) | text; numbers accepted |
| `unidade_subrogada_municipio_nome` | Manual spelling | API: `unidadeSubrogadaMunicipioNome` | API field modelled |
| Legacy winner CPF | Manual: `cpfVencedor` | `cpf_vencedor` (+ `nome_vencedor_pf`) | API field modelled |
| Legacy `quantidade` | Manual: Texto; Postman: `"1"` | number | exact decimal from either |
| Legacy `_Id` envelope | — | `totalPaginas: 0` with 1 record | completeness by `totalRegistros` |
| `_Id` endpoints | absent from Manual v2.0 | in OpenAPI; complete sets | used |
| Listing update filter `dataAualizacaoPncp` | documented | no effect | not used |
| Modalidade codes | Manual §10.1 list | differ from PNCP ids | Compras codes for discovery; PNCP ids in Silver |
| Child identity (observed 2026-11-30) | items and results carry the procurement's PNCP control number | 9 items and 1 result in 34,592 carried another procurement's control number | excluded from Silver and reported (ADR 0007 amendment) |

### Personal data

Results and legacy items can identify natural-person suppliers (CPF in `niFornecedor` /
`cpf_vencedor`, names). Legacy records also name the civil servant responsible. These stay in
local Raw/Bronze only, are redacted in quarantine previews, and never enter Silver (awards
keep only the supplier type; there is no person dimension). Fixtures are synthetic
(CNPJs `99…`, CPF `99999999999`).

### Known limitations

- Discovery covers the 13 modalidade codes documented in Manual v2.0 §10.1; a code missing
  from that list cannot be discovered.
- Updates to procurements published before the overlap window are not re-read (same design
  as PNCP, ADR 0005); the documented update filter does not work. This is a separate
  limitation from the publication lag above.
- Evidence of publication is per day, not per modalidade. A confirmed day whose records keep
  arriving later (other modalidades replicated afterwards, or records back-dated by the
  source) is re-read only while it is inside the overlap of later runs. The pipeline does
  not claim complete capture if the source changes past days arbitrarily.
- The legacy slice is bounded to licitações and their items; its item `valor_estimado`
  (documented only as "Valor estimado") is not turned into a price, and the legacy winner has
  no awarded price in the source.
- A CSV import keeps the whole file in memory while building Bronze: use daily or monthly
  files, not the multi-GB annual ones.
- Item and result files must be imported together with the procurements they belong to
  (e.g. the matching `contratacoes` file); otherwise the Silver orphan gate blocks the build.
- A catalogue snapshot declared complete makes missing codes a blocking gate; items citing
  codes created after that snapshot need a newer snapshot before Silver passes.
- No explicit dataset licence version (see [DATA_LICENSES.md](DATA_LICENSES.md)).

## CNPJ — Cadastro Nacional da Pessoa Jurídica

Verified on **2026-11-30** (live PROPFIND/GET and the files of the 2026-11 release).

### Publisher and official references

- Receita Federal do Brasil publishes the CNPJ register as open data, one release per month.
- Layout: "Novo Layout para os DADOS ABERTOS do CNPJ",
  <https://www.gov.br/receitafederal/dados/cnpj-metadados.pdf> (2021-12-02).
- National catalogue entry (dados.gov.br): "Cadastro Nacional da Pessoa Jurídica - CNPJ",
  licence "Creative Commons Attribution", monthly. The catalogue's own file list is marked
  outdated (last file 2024-07); the current files are on the share below.
- The former paths `https://arquivos.receitafederal.gov.br/dados/cnpj/dados_abertos_cnpj/`
  (404) and `dadosabertos.rfb.gov.br` (no answer) are no longer served.

### Access

- Public Nextcloud share "Publico" on `arquivos.receitafederal.gov.br`, folder
  `Dados/Cadastros/CNPJ/`. WebDAV root used by the project (`CNPJ_SHARE_URL`):
  `https://arquivos.receitafederal.gov.br/public.php/dav/files/gn672Ad4CF8N6TK/Dados/Cadastros/CNPJ`.
- `PROPFIND` (`Depth: 1`, no authentication) answers `207` with the release folders
  (`2023-05` … `2026-11`) or, inside one, the files with size, ETag and Last-Modified.
- `GET <release>/<file>.zip` answers `200 application/zip`, honours `Range` (`206`) and
  `If-Range`. The 2026-11 release was published on 2026-11-16 (recent releases appear around
  the middle of the month).

### Files read (2026-11 release)

| Files | Zipped size | Used for |
|---|---|---|
| `Empresas0..9.zip` | 1.40 GB | company: legal name, legal nature, size, share capital |
| `Estabelecimentos0..9.zip` | 5.46 GB | establishment: status, dates, CNAE, UF, municipality |
| `Simples.zip` | 0.31 GB | Simples Nacional and MEI options |
| `Cnaes`, `Naturezas`, `Municipios`, `Motivos` | < 50 KB each | code labels |

Not downloaded: `Socios0..9.zip` (shareholders, natural persons), `Paises`, `Qualificacoes`.

### Format (observed on the 2026-11 files)

- One CSV member per zip with an undocumented name (e.g. `K3241.K03200Y1.D61114.EMPRECSV`):
  recorded in the Raw metadata.
- No header, `;` separator, every field quoted, LF line ends, **ISO-8859-1**.
- Quoted fields can contain `;` (≈0.85% of establishment lines): parsed as CSV, never split.
- Dates `YYYYMMDD`; absent dates are `00000000` or empty.
- `capital_social` uses a decimal comma, no thousands separator (`"120000000000,00"`).
- Municipality codes are Receita/SIAFI codes (4 digits), **not IBGE codes**; they are labelled
  with the release's own `Municipios` table and never matched to IBGE codes by name.
- Parts 0–9 are not partitioned by CNPJ root (part 0 is far larger): every part is scanned.

### Personal data

- Individual entrepreneurs (legal nature 2135) usually have the owner's CPF at the end of the
  company name (≈71% in a 2026-11 sample). Raw and Bronze stay faithful; Silver removes a
  trailing 11-digit group from every company and supplier name (ADR 0008).
- Establishment address, phone, fax and e-mail are dropped at Bronze; shareholders are never
  downloaded.

### Known limitations

- Registry facts are as of the release month (`registry_release`), not as of a procurement's
  date.
- A CNPJ absent from the release (opened after it, or a source error) has no registry match;
  the scan lists such CNPJs (capped) and Silver reports coverage.
