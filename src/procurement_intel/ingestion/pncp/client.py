"""Official PNCP endpoints used by this project, as Raw request specs (all public GETs, no auth)."""

from datetime import date

from procurement_intel.ingestion.pncp.contracts import ProcurementKey
from procurement_intel.ingestion.raw import RequestSpec

# Endpoint families (also the Raw sub-directory names).
MODALIDADES = "modalidades"
PUBLICACAO = "contratacoes_publicacao"
ITENS = "itens"
RESULTADOS = "resultados"
CONTRATOS = "contratos"


class PncpEndpoints:
    def __init__(
        self, *, consulta_base_url: str, api_base_url: str, page_size: int, items_page_size: int
    ) -> None:
        self.consulta = consulta_base_url.rstrip("/")
        self.api = api_base_url.rstrip("/")
        self.page_size = page_size
        self.items_page_size = items_page_size

    def modalidades(self) -> RequestSpec:
        return RequestSpec.make(MODALIDADES, f"{self.api}/v1/modalidades", {"statusAtivo": "true"})

    def publicacao(
        self, date_from: date, date_to: date, modalidade: int, pagina: int
    ) -> RequestSpec:
        return RequestSpec.make(
            PUBLICACAO,
            f"{self.consulta}/v1/contratacoes/publicacao",
            {
                "dataInicial": f"{date_from:%Y%m%d}",
                "dataFinal": f"{date_to:%Y%m%d}",
                "codigoModalidadeContratacao": modalidade,
                "pagina": pagina,
                "tamanhoPagina": self.page_size,
            },
            {"modalidade": modalidade},
        )

    def _compra(self, key: ProcurementKey) -> str:
        return f"{self.api}/v1/orgaos/{key.cnpj}/compras/{key.ano}/{key.sequencial}"

    def itens(self, key: ProcurementKey, pagina: int) -> RequestSpec:
        return RequestSpec.make(
            ITENS,
            f"{self._compra(key)}/itens",
            {"pagina": pagina, "tamanhoPagina": self.items_page_size},
            {"numeroControlePNCP": key.control_number},
        )

    def resultados(self, key: ProcurementKey, numero_item: int) -> RequestSpec:
        return RequestSpec.make(
            RESULTADOS,
            f"{self._compra(key)}/itens/{numero_item}/resultados",
            None,
            {"numeroControlePNCP": key.control_number, "numeroItem": numero_item},
        )

    def contratos(self, key: ProcurementKey, pagina: int) -> RequestSpec:
        return RequestSpec.make(
            CONTRATOS,
            f"{self.api}/v1/orgaos/{key.cnpj}/contratos/contratacao/{key.ano}/{key.sequencial}",
            {"pagina": pagina, "tamanhoPagina": self.page_size},
            {"numeroControlePNCP": key.control_number},
        )
