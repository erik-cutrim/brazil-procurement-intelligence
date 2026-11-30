"""Official Compras.gov.br endpoints used by this project, as Raw request specs.

All are public GETs on the production API (no authentication). Families are also the Raw
sub-directory names.
"""

from datetime import date, timedelta

from procurement_intel.ingestion.raw import RequestSpec

MODERN_PROCUREMENTS = "contratacoes"
MODERN_ITEMS = "contratacao_itens"
MODERN_RESULTS = "contratacao_resultados"
LEGACY_PROCUREMENTS = "legado_licitacoes"
LEGACY_ITEMS = "legado_itens"
CATALOG_MATERIAL = "catalogo_material_itens"
CATALOG_SERVICE = "catalogo_servico_itens"

# Compras.gov.br modalidade codes accepted by the Lei 14.133 listing (`codigoModalidade`,
# required). Source: Manual do Usuário - API do Compras.gov.br v2.0, §10.1. There is no
# domain endpoint for them; codes not documented there cannot be discovered.
MODALIDADES: dict[int, str] = {
    1: "CONVITE",
    2: "TOMADA DE PREÇOS",
    3: "CONCORRÊNCIA",
    4: "CONCORRÊNCIA INTERNACIONAL",
    5: "PREGÃO",
    6: "DISPENSA DE LICITAÇÃO",
    7: "INEXIGIBILIDADE DE LICITAÇÃO",
    12: "CREDENCIAMENTO",
    20: "CONCURSO",
    22: "TOMADA DE PREÇOS POR TÉCNICA E PREÇO",
    33: "CONCORRÊNCIA POR TÉCNICA E PREÇO",
    44: "CONCORRÊNCIA INTERNACIONAL POR TÉCNICA E PREÇO",
    57: "CONVÊNIO",
}


class ComprasEndpoints:
    def __init__(self, *, base_url: str, page_size: int, catalog_page_size: int) -> None:
        self.base = base_url.rstrip("/")
        self.page_size = page_size
        self.catalog_page_size = catalog_page_size

    def contratacoes(
        self, day_from: date, day_to: date, modalidade: int, pagina: int
    ) -> RequestSpec:
        """Procurements published on [day_from, day_to]. Observed 2026-09-22: the final date
        parameter is exclusive (the same day for both returns nothing), so it is sent as
        `day_to + 1`."""
        return RequestSpec.make(
            MODERN_PROCUREMENTS,
            f"{self.base}/modulo-contratacoes/1_consultarContratacoes_PNCP_14133",
            {
                "pagina": pagina,
                "tamanhoPagina": self.page_size,
                "dataPublicacaoPncpInicial": day_from.isoformat(),
                "dataPublicacaoPncpFinal": (day_to + timedelta(days=1)).isoformat(),
                "codigoModalidade": modalidade,
            },
            {"codigoModalidade": modalidade},
        )

    def itens(self, id_compra: str) -> RequestSpec:
        return RequestSpec.make(
            MODERN_ITEMS,
            f"{self.base}/modulo-contratacoes/2.1_consultarItensContratacoes_PNCP_14133_Id",
            {"tipo": "idCompra", "codigo": id_compra},
            {"idCompra": id_compra},
        )

    def resultados(self, id_compra: str) -> RequestSpec:
        return RequestSpec.make(
            MODERN_RESULTS,
            f"{self.base}/modulo-contratacoes/3.1_consultarResultadoItensContratacoes_PNCP_14133_Id",
            {"tipo": "idCompra", "codigo": id_compra},
            {"idCompra": id_compra},
        )

    def licitacoes(self, day_from: date, day_to: date, pagina: int) -> RequestSpec:
        """Federal legacy (Lei 8.666) procurements published on [day_from, day_to]; the
        final date is inclusive on this endpoint (observed). `pertence14133=false` keeps
        records the Lei 14.133 path already covers out."""
        return RequestSpec.make(
            LEGACY_PROCUREMENTS,
            f"{self.base}/modulo-legado/1_consultarLicitacao",
            {
                "pagina": pagina,
                "tamanhoPagina": self.page_size,
                "data_publicacao_inicial": day_from.isoformat(),
                "data_publicacao_final": day_to.isoformat(),
                "pertence14133": "false",
            },
        )

    def itens_licitacao(self, id_compra: str) -> RequestSpec:
        return RequestSpec.make(
            LEGACY_ITEMS,
            f"{self.base}/modulo-legado/2.1_consultarItemLicitacao_Id",
            {"id_compra": id_compra},
            {"id_compra": id_compra},
        )

    def catalogo(self, kind: str, pagina: int, code: int | None = None) -> RequestSpec:
        if kind == "material":
            family, path, code_param = (
                CATALOG_MATERIAL,
                "modulo-material/4_consultarItemMaterial",
                "codigoItem",
            )
        elif kind == "service":
            family, path, code_param = (
                CATALOG_SERVICE,
                "modulo-servico/6_consultarItemServico",
                "codigoServico",
            )
        else:
            raise ValueError(f"unknown catalogue kind {kind!r}")
        params: dict[str, str | int] = {"pagina": pagina, "tamanhoPagina": self.catalog_page_size}
        if code is not None:
            params[code_param] = code
        return RequestSpec.make(family, f"{self.base}/{path}", params)
