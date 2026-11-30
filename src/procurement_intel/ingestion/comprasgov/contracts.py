"""Executable source contracts for the Compras.gov.br responses this project reads.

Verified on 2026-09-22 against the production OpenAPI (``/v3/api-docs``, "API Compras.gov.br"
1.0.0, OAS 3.1.0), the Manual do Usuário - API do Compras.gov.br v2.0 (Fev/26) and live
responses. The shared contract policy is in ``procurement_intel.ingestion.contracts``.

Field names are the API's. The official CSV files use other (snake_case) names for the same
fields; ``csv_import`` maps them explicitly onto these names before validation.
"""

from datetime import date
from typing import Annotated, Any, Self

from pydantic import (
    AfterValidator,
    BaseModel,
    BeforeValidator,
    ConfigDict,
    Field,
    ValidationError,
    model_validator,
)

from procurement_intel.ingestion.contracts import (
    Amount,
    Cnpj,
    LocalDateTime,
    ProcurementControl,
    SourceContractError,
    SourceModel,
    envelope_problems,
    procurement_control,
)


def _code_to_str(value: Any) -> Any:
    # Code fields documented as text but published as numbers in some examples/versions.
    if isinstance(value, int) and not isinstance(value, bool):
        return str(value)
    return value


def _non_blank(value: str) -> str:
    if not value.strip():
        raise ValueError("identifier is blank")
    return value


CodeStr = Annotated[str, BeforeValidator(_code_to_str)]
Identifier = Annotated[
    str, BeforeValidator(_code_to_str), AfterValidator(_non_blank), Field(max_length=64)
]


class ComprasEnvelope(BaseModel):
    """GenericAPIResponseDTO: every Compras.gov.br listing and ``_Id`` answer."""

    model_config = ConfigDict(extra="allow", frozen=True)

    resultado: list[Any]
    totalRegistros: int = Field(ge=0)
    totalPaginas: int = Field(ge=0)
    paginasRestantes: int = Field(ge=0)

    def unknown_fields(self) -> list[str]:
        return sorted(self.model_extra or {})


def parse_envelope(payload: Any, *, endpoint: str) -> ComprasEnvelope:
    try:
        return ComprasEnvelope.model_validate(payload)
    except ValidationError as exc:
        raise SourceContractError(
            f"malformed page envelope from {endpoint}: {envelope_problems(exc)}"
        ) from exc


def require_complete(envelope: ComprasEnvelope, *, endpoint: str, key: str) -> None:
    """``_Id`` endpoints take no page parameter and answer the whole set at once (observed:
    183 items in one answer). A partial answer would silently lose children, so it fails."""
    if envelope.paginasRestantes != 0 or len(envelope.resultado) != envelope.totalRegistros:
        raise SourceContractError(
            f"{endpoint} answered {len(envelope.resultado)} of {envelope.totalRegistros} "
            f"records (paginasRestantes={envelope.paginasRestantes}) for {key}"
        )


class _ControlConsistency(SourceModel):
    """Children carry the procurement's PNCP control number twice (``idContratacaoPNCP`` and
    ``numeroControlePNCPCompra``); two different values are an identity conflict."""

    idContratacaoPNCP: ProcurementControl | None = None
    numeroControlePNCPCompra: ProcurementControl | None = None

    @model_validator(mode="after")
    def _control_numbers_agree(self) -> Self:
        if (
            self.idContratacaoPNCP is not None
            and self.numeroControlePNCPCompra is not None
            and self.idContratacaoPNCP != self.numeroControlePNCPCompra
        ):
            raise ValueError("idContratacaoPNCP differs from numeroControlePNCPCompra")
        return self

    @property
    def control_number(self) -> str | None:
        return self.numeroControlePNCPCompra or self.idContratacaoPNCP


class ModernProcurement(SourceModel):
    """VwFtPNCPCompraDTO: GET /modulo-contratacoes/1_consultarContratacoes_PNCP_14133."""

    KNOWN_FIELDS = frozenset(
        {
            "orgaoSubrogadoCnpj",
            "orgaoSubrogadoRazaoSocial",
            "orgaoSubrogadoEsferaId",
            "orgaoSubrogadoPoderId",
            "unidadeSubrogadaCodigoUnidade",
            "unidadeSubrogadaNomeUnidade",
            "unidadeSubrogadaUfSigla",
            "unidadeSubrogadaMunicipioNome",
            "unidadeSubrogadaCodigoIbge",
            "codigoModoDisputa",
            "amparoLegalDescricao",
            "orcamentoSigilosoCodigo",
            "orcamentoSigilosoDescricao",
            # Documented by Manual v2.0 with these spellings (not served by the API).
            "unidade_subrogada_municipio_nome",
            "dataAualizacaoPncp",
        }
    )

    idCompra: Identifier
    numeroControlePNCP: ProcurementControl | None = None
    anoCompraPncp: int | None = None
    sequencialCompraPncp: int | None = Field(default=None, ge=1)
    orgaoEntidadeCnpj: Cnpj | None = None
    orgaoEntidadeRazaoSocial: str | None = None
    orgaoEntidadeEsferaId: str | None = None
    orgaoEntidadePoderId: str | None = None
    codigoOrgao: int | None = None
    unidadeOrgaoCodigoUnidade: CodeStr | None = None
    unidadeOrgaoNomeUnidade: str | None = None
    unidadeOrgaoUfSigla: str | None = None
    unidadeOrgaoMunicipioNome: str | None = None
    unidadeOrgaoCodigoIbge: int | None = None
    numeroCompra: CodeStr | None = None
    processo: str | None = None
    # PNCP domain id (same code system as PNCP's modalidadeId) and the Compras.gov.br code
    # the listing filters on (Manual v2.0 §10.1): two different code systems.
    modalidadeIdPncp: int | None = None
    codigoModalidade: int | None = None
    modalidadeNome: str | None = None
    srp: bool | None = None
    modoDisputaIdPncp: int | None = None
    modoDisputaNomePncp: str | None = None
    amparoLegalCodigoPncp: int | None = None
    amparoLegalNome: str | None = None
    objetoCompra: str | None = None
    informacaoComplementar: str | None = None
    existeResultado: bool | None = None
    situacaoCompraIdPncp: int | None = None
    situacaoCompraNomePncp: str | None = None
    tipoInstrumentoConvocatorioCodigoPncp: int | None = None
    tipoInstrumentoConvocatorioNome: str | None = None
    valorTotalEstimado: Amount | None = None
    valorTotalHomologado: Amount | None = None
    dataInclusaoPncp: LocalDateTime | None = None
    dataAtualizacaoPncp: LocalDateTime | None = None
    dataPublicacaoPncp: LocalDateTime
    dataAberturaPropostaPncp: LocalDateTime | None = None
    dataEncerramentoPropostaPncp: LocalDateTime | None = None
    contratacaoExcluida: bool | None = None

    @model_validator(mode="after")
    def _control_number_matches_identity(self) -> Self:
        cnpj, ano, seq = self.orgaoEntidadeCnpj, self.anoCompraPncp, self.sequencialCompraPncp
        if (
            self.numeroControlePNCP is not None
            and cnpj is not None
            and ano is not None
            and seq is not None
            and self.numeroControlePNCP != procurement_control(cnpj, ano, seq)
        ):
            raise ValueError(
                "numeroControlePNCP does not match "
                "orgaoEntidadeCnpj/anoCompraPncp/sequencialCompraPncp"
            )
        return self


class ModernItem(_ControlConsistency):
    """VwFtPNCPCompraItemDTO.

    GET /modulo-contratacoes/2.1_consultarItensContratacoes_PNCP_14133_Id (by idCompra).
    """

    KNOWN_FIELDS = frozenset(
        {
            "incentivoProdutivoBasico",
            "margemPreferenciaNormal",
            "percentualMargemPreferenciaNormal",
            "margemPreferenciaAdicional",
            "percentualMargemPreferenciaAdicional",
        }
    )

    idCompra: Identifier
    idCompraItem: Identifier
    unidadeOrgaoCodigoUnidade: CodeStr | None = None
    orgaoEntidadeCnpj: Cnpj | None = None
    numeroItemPncp: int | None = Field(default=None, ge=1)
    numeroItemCompra: int | None = None
    numeroGrupo: int | None = None
    descricaoResumida: str | None = None
    descricaodetalhada: str | None = None
    materialOuServico: str | None = None
    materialOuServicoNome: str | None = None
    codigoClasse: int | None = None
    codigoGrupo: int | None = None
    codItemCatalogo: int | None = Field(default=None, ge=1)
    codigoPdm: CodeStr | None = None
    nomePdm: str | None = None
    unidadeMedida: str | None = None
    quantidade: Amount | None = None
    valorUnitarioEstimado: Amount | None = None
    valorTotal: Amount | None = None
    orcamentoSigiloso: bool | None = None
    itemCategoriaIdPncp: int | None = None
    itemCategoriaNome: str | None = None
    criterioJulgamentoIdPncp: int | None = None
    criterioJulgamentoNome: str | None = None
    situacaoCompraItem: CodeStr | None = None
    situacaoCompraItemNome: str | None = None
    tipoBeneficio: CodeStr | None = None
    tipoBeneficioNome: str | None = None
    temResultado: bool | None = None
    codFornecedor: str | None = None
    nomeFornecedor: str | None = None
    quantidadeResultado: Amount | None = None
    valorUnitarioResultado: Amount | None = None
    valorTotalResultado: Amount | None = None
    dataInclusaoPncp: LocalDateTime | None = None
    dataAtualizacaoPncp: LocalDateTime | None = None
    # Live: "2026-08-31 00:00:00.0000000"; CSV: "2026-07-15". Always a day.
    dataResultado: date | None = None
    codigoNCM: str | None = None
    descricaoNCM: str | None = None


class ModernResult(_ControlConsistency):
    """VwDmPNCPItemResultadoDTO.

    GET /modulo-contratacoes/3.1_consultarResultadoItensContratacoes_PNCP_14133_Id (by idCompra).
    """

    KNOWN_FIELDS = frozenset(
        {
            "aplicacaoMargemPreferencia",
            "amparoLegalMargemPreferenciaId",
            "amparoLegalMargemPreferenciaNome",
            "aplicacaoBeneficioMeepp",
            "aplicacaoCriterioDesempate",
            "amparoLegalCriterioDesempateId",
            "amparoLegalCriterioDesempateNome",
            "moedaEstrangeiraId",
            "dataCotacaoMoedaEstrangeira",
            "valorNominalMoedaEstrangeira",
            "paisOrigemProdutoServicoId",
            "timezoneCotacaoMoedaEstrangeira",
        }
    )

    idCompra: Identifier
    idCompraItem: Identifier
    unidadeOrgaoCodigoUnidade: CodeStr | None = None
    unidadeOrgaoUfSigla: str | None = None
    orgaoEntidadeCnpj: Cnpj | None = None
    numeroItemPncp: int | None = Field(default=None, ge=1)
    sequencialResultado: int = Field(ge=1)
    niFornecedor: str | None = None
    tipoPessoa: str | None = None
    nomeRazaoSocialFornecedor: str | None = None
    codigoPais: str | None = None
    indicadorSubcontratacao: bool | None = None
    ordemClassificacaoSrp: int | None = None
    quantidadeHomologada: Amount | None = None
    valorUnitarioHomologado: Amount | None = None
    valorTotalHomologado: Amount | None = None
    percentualDesconto: Amount | None = None
    situacaoCompraItemResultadoId: int | None = None
    situacaoCompraItemResultadoNome: str | None = None
    motivoCancelamento: str | None = None
    porteFornecedorId: int | None = None
    porteFornecedorNome: str | None = None
    naturezaJuridicaId: CodeStr | None = None
    naturezaJuridicaNome: str | None = None
    dataInclusaoPncp: LocalDateTime | None = None
    dataAtualizacaoPncp: LocalDateTime | None = None
    dataCancelamentoPncp: LocalDateTime | None = None
    dataResultadoPncp: date | None = None


class LegacyProcurement(SourceModel):
    """TbVwLicitacaoDTO: GET /modulo-legado/1_consultarLicitacao (federal, Lei 8.666/93)."""

    KNOWN_FIELDS = frozenset(
        {
            "informacoes_gerais",
            "endereco_entrega_edital",
            "nome_responsavel",
            "funcao_responsavel",
            # Documented by Manual v2.0 (§9.1 example), not served by the API.
            "forma_de_realizacao_licitacao",
            "orgao_uasg",
            "uf_uasg",
        }
    )

    id_compra: Identifier
    identificador: CodeStr | None = None
    numero_processo: str | None = None
    uasg: int | None = None
    modalidade: int | None = None
    nome_modalidade: str | None = None
    numero_aviso: int | None = None
    situacao_aviso: str | None = None
    tipo_pregao: str | None = None
    tipo_recurso: str | None = None
    numero_itens: int | None = None
    valor_estimado_total: Amount | None = None
    valor_homologado_total: Amount | None = None
    objeto: str | None = None
    codigo_municipio_uasg: int | None = None
    data_abertura_proposta: date | None = None
    data_entrega_edital: date | None = None
    data_entrega_proposta: date | None = None
    data_publicacao: date
    dt_alteracao: LocalDateTime | None = None
    pertence14133: bool | None = None


class LegacyItem(SourceModel):
    """TbVwItemLicitacaoDTO: GET /modulo-legado/2.1_consultarItemLicitacao_Id."""

    KNOWN_FIELDS = frozenset(
        {
            # Manual v2.0 §9.2 documents cpfVencedor; the API serves cpf_vencedor.
            "cpfVencedor",
        }
    )

    id_compra: Identifier
    id_compra_item: Identifier
    numero_licitacao: CodeStr | None = None
    numero_item_licitacao: int | None = Field(default=None, ge=1)
    uasg: int | None = None
    nome_uasg: str | None = None
    modalidade: int | None = None
    nome_modalidade: str | None = None
    numero_aviso: int | None = None
    codigo_item_material: int | None = Field(default=None, ge=1)
    nome_material: str | None = None
    codigo_item_servico: int | None = Field(default=None, ge=1)
    nome_servico: str | None = None
    descricao_item: str | None = None
    unidade: str | None = None
    # Manual: text; live: number. Both are accepted as an exact decimal.
    quantidade: Amount | None = None
    valor_estimado: Amount | None = None
    criterio_julgamento: str | None = None
    decreto_7174: bool | None = None
    # Manual: boolean; live: 0 or null.
    sustentavel: bool | None = None
    # "CNPJ Vencedor" / "CPF Vencedor" (Manual v2.0 §9.2): the winner of the item.
    cnpj_fornecedor: str | None = None
    nome_fornecedor: str | None = None
    cpf_vencedor: str | None = None
    nome_vencedor_pf: str | None = None
    beneficio: str | None = None
    dt_alteracao: LocalDateTime | None = None

    @model_validator(mode="after")
    def _one_catalogue(self) -> Self:
        if self.codigo_item_material is not None and self.codigo_item_servico is not None:
            raise ValueError("item has both a material and a service catalogue code")
        return self


class CatalogMaterialItem(SourceModel):
    """DmMaterialItemDTO (CATMAT): GET /modulo-material/4_consultarItemMaterial."""

    codigoItem: int = Field(ge=1)
    codigoGrupo: int | None = None
    nomeGrupo: str | None = None
    codigoClasse: int | None = None
    nomeClasse: str | None = None
    codigoPdm: int | None = None
    nomePdm: str | None = None
    descricaoItem: str | None = None
    statusItem: bool | None = None
    itemSustentavel: bool | None = None
    codigo_ncm: str | None = None
    descricao_ncm: str | None = None
    aplica_margem_preferencia: bool | None = None
    dataHoraAtualizacao: LocalDateTime | None = None


class CatalogServiceItem(SourceModel):
    """DmServicoItemDTO (CATSER): GET /modulo-servico/6_consultarItemServico."""

    codigoServico: int = Field(ge=1)
    codigoSecao: int | None = None
    nomeSecao: str | None = None
    codigoDivisao: int | None = None
    nomeDivisao: str | None = None
    codigoGrupo: int | None = None
    nomeGrupo: str | None = None
    codigoClasse: int | None = None
    nomeClasse: str | None = None
    codigoSubclasse: int | None = None
    nomeSubclasse: str | None = None
    nomeServico: str | None = None
    codigoCpc: int | None = None
    exclusivoCentralCompras: bool | None = None
    statusServico: bool | None = None
    dataHoraAtualizacao: LocalDateTime | None = None


# Natural keys (never derived from descriptions).
def modern_result_key(id_compra_item: str, sequencial: int) -> str:
    return f"{id_compra_item}#resultado={sequencial}"


def catalog_key(kind: str, code: int) -> str:
    """``M:<codigoItem>`` for CATMAT, ``S:<codigoServico>`` for CATSER."""
    if kind not in {"M", "S"}:
        raise ValueError(f"unknown catalogue kind {kind!r}")
    return f"{kind}:{code}"
