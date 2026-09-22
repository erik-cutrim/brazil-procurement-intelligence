# Data sources

Register of every source the project reads. Update it in the same change that adds or
alters a source. Everything below was verified on **2026-09-22** against official
documentation and live GET requests.

| Source | Publisher | Access | Stage | Status |
|---|---|---|---|---|
| PNCP — Portal Nacional de Contratações Públicas | Federal Government (see below) | public REST APIs, no auth | 2 | ingested into Raw/Bronze (batch CLI) |

Not integrated yet: Compras.gov.br, the CNPJ public registry.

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
