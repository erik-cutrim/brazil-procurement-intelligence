"""Executable source contracts for the PNCP responses this project reads.

Verified on 2026-09-22 against the production OpenAPI documents
(``/api/consulta/v3/api-docs``, ``/api/pncp/v3/api-docs``) and live responses.
The shared contract policy is described in ``procurement_intel.ingestion.contracts``.
"""

from dataclasses import dataclass
from datetime import date
from typing import Any, Self

from pydantic import BaseModel, ConfigDict, Field, ValidationError, model_validator

from procurement_intel.ingestion.contracts import (
    CONTRACT_CONTROL_RE,
    PROCUREMENT_CONTROL_RE,
    SENSITIVE_FIELDS,
    Amount,
    Cnpj,
    ContractControl,
    LocalDateTime,
    ProcurementControl,
    SourceContractError,
    SourceModel,
    Violation,
    envelope_problems,
    parse_array,
    procurement_control,
    safe_preview,
    validate_record,
)

__all__ = [
    "CONTRACT_CONTROL_RE",
    "PROCUREMENT_CONTROL_RE",
    "SENSITIVE_FIELDS",
    "Contract",
    "ItemResult",
    "Modalidade",
    "PageEnvelope",
    "Procurement",
    "ProcurementItem",
    "ProcurementKey",
    "SourceContractError",
    "SourceModel",
    "Violation",
    "item_key",
    "parse_array",
    "parse_envelope",
    "result_key",
    "safe_preview",
    "validate_record",
]


class OrgaoEntidade(SourceModel):
    cnpj: Cnpj
    razaoSocial: str | None = None
    poderId: str | None = None
    esferaId: str | None = None


class UnidadeOrgao(SourceModel):
    codigoUnidade: str | None = None
    nomeUnidade: str | None = None
    ufSigla: str | None = None
    ufNome: str | None = None
    municipioNome: str | None = None
    codigoIbge: str | None = None


class AmparoLegal(SourceModel):
    codigo: int | None = None
    nome: str | None = None
    descricao: str | None = None


class DomainRef(SourceModel):
    id: int | None = None
    nome: str | None = None


class TipoContrato(DomainRef):
    """TipoContratoDTO in api/pncp (the api/consulta TipoContrato only has id and nome)."""

    KNOWN_FIELDS = frozenset({"descricao", "statusAtivo", "dataInclusao", "dataAtualizacao"})


class Modalidade(SourceModel):
    """GET /api/pncp/v1/modalidades (domain table)."""

    KNOWN_FIELDS = frozenset({"descricao", "dataInclusao", "dataAtualizacao", "irp"})

    id: int
    nome: str
    statusAtivo: bool


class Procurement(SourceModel):
    """RecuperarCompraPublicacaoDTO, from GET /api/consulta/v1/contratacoes/publicacao."""

    KNOWN_FIELDS = frozenset(
        {
            "unidadeSubRogada",
            "orgaoSubRogado",
            "justificativaPresencial",
            "emendaParlamentar",
            "linkProcessoEletronico",
            "fontesOrcamentarias",
            # Present only in the detail DTO (RecuperarCompraDTO); tolerated if ever listed.
            "existeResultado",
            "indicadorOrcamentoSigiloso",
            "orcamentoSigilosoCodigo",
            "orcamentoSigilosoDescricao",
        }
    )

    numeroControlePNCP: ProcurementControl
    orgaoEntidade: OrgaoEntidade
    unidadeOrgao: UnidadeOrgao | None = None
    anoCompra: int
    sequencialCompra: int = Field(ge=1)
    numeroCompra: str | None = None
    processo: str | None = None
    modalidadeId: int
    modalidadeNome: str | None = None
    modoDisputaId: int | None = None
    modoDisputaNome: str | None = None
    # OpenAPI declares string; production returns integers. Both are accepted.
    situacaoCompraId: int | None = None
    situacaoCompraNome: str | None = None
    srp: bool | None = None
    objetoCompra: str
    informacaoComplementar: str | None = None
    amparoLegal: AmparoLegal | None = None
    tipoInstrumentoConvocatorioCodigo: int | None = None
    tipoInstrumentoConvocatorioNome: str | None = None
    valorTotalEstimado: Amount | None = None
    valorTotalHomologado: Amount | None = None
    dataInclusao: LocalDateTime | None = None
    dataPublicacaoPncp: LocalDateTime
    dataAtualizacao: LocalDateTime | None = None
    dataAtualizacaoGlobal: LocalDateTime | None = None
    dataAberturaProposta: LocalDateTime | None = None
    dataEncerramentoProposta: LocalDateTime | None = None
    linkSistemaOrigem: str | None = None
    usuarioNome: str | None = None

    @model_validator(mode="after")
    def _control_number_matches_identity(self) -> Self:
        expected = ProcurementKey(
            self.orgaoEntidade.cnpj, self.anoCompra, self.sequencialCompra
        ).control_number
        if self.numeroControlePNCP != expected:
            raise ValueError(
                "numeroControlePNCP does not match orgaoEntidade.cnpj/anoCompra/sequencialCompra"
            )
        return self

    @property
    def key(self) -> "ProcurementKey":
        return ProcurementKey(self.orgaoEntidade.cnpj, self.anoCompra, self.sequencialCompra)


class ProcurementItem(SourceModel):
    """RecuperarCompraItemSigiloDTO: GET /api/pncp/v1/orgaos/{cnpj}/compras/{ano}/{seq}/itens."""

    KNOWN_FIELDS = frozenset(
        {
            "patrimonio",
            "codigoRegistroImobiliario",
            "incentivoProdutivoBasico",
            "imagem",
            "aplicabilidadeMargemPreferenciaNormal",
            "aplicabilidadeMargemPreferenciaAdicional",
            "percentualMargemPreferenciaNormal",
            "percentualMargemPreferenciaAdicional",
            "ncmNbsDescricao",
            "catalogo",
            "categoriaItemCatalogo",
            "informacaoComplementar",
            "tipoMargemPreferencia",
            "exigenciaConteudoNacional",
        }
    )

    numeroItem: int = Field(ge=1)
    descricao: str
    materialOuServico: str | None = None
    materialOuServicoNome: str | None = None
    quantidade: Amount | None = None
    unidadeMedida: str | None = None
    valorUnitarioEstimado: Amount | None = None
    valorTotal: Amount | None = None
    orcamentoSigiloso: bool | None = None
    situacaoCompraItem: int | None = None
    situacaoCompraItemNome: str | None = None
    criterioJulgamentoId: int | None = None
    criterioJulgamentoNome: str | None = None
    itemCategoriaId: int | None = None
    itemCategoriaNome: str | None = None
    tipoBeneficio: int | None = None
    tipoBeneficioNome: str | None = None
    ncmNbsCodigo: str | None = None
    catalogoCodigoItem: str | None = None
    temResultado: bool
    dataInclusao: LocalDateTime | None = None
    dataAtualizacao: LocalDateTime | None = None


class ItemResult(SourceModel):
    """RecuperarCompraItemResultadoDTO, from GET .../itens/{numeroItem}/resultados."""

    KNOWN_FIELDS = frozenset(
        {
            "indicadorSubcontratacao",
            "reservaRemanescente",
            "timezoneCotacaoMoedaEstrangeira",
            "moedaEstrangeira",
            "valorNominalMoedaEstrangeira",
            "dataCotacaoMoedaEstrangeira",
            "amparoLegalMargemPreferencia",
            "amparoLegalCriterioDesempate",
            "paisOrigemProdutoServico",
            "localidadeExterior",
            "aplicacaoMargemPreferencia",
            "aplicacaoBeneficioMeEpp",
            "aplicacaoCriterioDesempate",
            "naturezaJuridicaId",
            "naturezaJuridicaNome",
            "localidadeFornecedor",
        }
    )

    numeroItem: int = Field(ge=1)
    sequencialResultado: int = Field(ge=1)
    numeroControlePNCPCompra: ProcurementControl | None = None
    niFornecedor: str | None = None
    tipoPessoa: str | None = None
    nomeRazaoSocialFornecedor: str | None = None
    codigoPais: str | None = None
    porteFornecedorId: int | None = None
    porteFornecedorNome: str | None = None
    quantidadeHomologada: Amount | None = None
    valorUnitarioHomologado: Amount | None = None
    valorTotalHomologado: Amount | None = None
    percentualDesconto: Amount | None = None
    dataResultado: date | None = None
    ordemClassificacaoSrp: int | None = None
    situacaoCompraItemResultadoId: int | None = None
    situacaoCompraItemResultadoNome: str | None = None
    motivoCancelamento: str | None = None
    dataInclusao: LocalDateTime | None = None
    dataAtualizacao: LocalDateTime | None = None
    dataCancelamento: LocalDateTime | None = None


class Contract(SourceModel):
    """RecuperarContratoDTO (api/pncp).

    GET /api/pncp/v1/orgaos/{cnpj}/contratos/contratacao/{ano}/{seq}.

    Covers contracts and "empenhos" published as contract instruments (see `tipoContrato`).
    """

    KNOWN_FIELDS = frozenset(
        {
            "numeroControlePncpAta",
            "unidadeSubRogada",
            "orgaoSubRogado",
            "informacaoComplementar",
            "niFornecedorSubContratado",
            "nomeFornecedorSubContratado",
            "tipoPessoaSubContratada",
            "temRemanejamento",
            "emendaParlamentar",
            "frutoAdesao",
            "identificadorCipi",
            "urlCipi",
            "usuarioNome",
            "orgaoParteEnvolvida",
            "tipoParteEnvolvida",
            "unidadeOrgaoParteEnvolvida",
        }
    )

    numeroControlePNCP: ContractControl
    numeroControlePncpCompra: ProcurementControl | None = None
    orgaoEntidade: OrgaoEntidade
    unidadeOrgao: UnidadeOrgao | None = None
    anoContrato: int
    sequencialContrato: int = Field(ge=1)
    tipoContrato: TipoContrato | None = None
    categoriaProcesso: DomainRef | None = None
    numeroContratoEmpenho: str | None = None
    processo: str | None = None
    objetoContrato: str | None = None
    niFornecedor: str | None = None
    tipoPessoa: str | None = None
    nomeRazaoSocialFornecedor: str | None = None
    codigoPaisFornecedor: str | None = None
    valorInicial: Amount | None = None
    valorParcela: Amount | None = None
    valorGlobal: Amount | None = None
    valorAcumulado: Amount | None = None
    numeroParcelas: int | None = None
    numeroRetificacao: int | None = None
    receita: bool | None = None
    dataAssinatura: date | None = None
    dataVigenciaInicio: date | None = None
    dataVigenciaFim: date | None = None
    dataPublicacaoPncp: LocalDateTime
    dataAtualizacao: LocalDateTime | None = None
    dataAtualizacaoGlobal: LocalDateTime | None = None


class PageEnvelope(BaseModel):
    """Paginated envelope (PaginaRetorno*DTO). Records are validated one by one elsewhere."""

    model_config = ConfigDict(extra="allow", frozen=True)

    data: list[Any]
    totalRegistros: int = Field(ge=0)
    totalPaginas: int = Field(ge=0)
    numeroPagina: int = Field(ge=1)
    paginasRestantes: int = Field(ge=0)
    empty: bool | None = None

    def unknown_fields(self) -> list[str]:
        return sorted(self.model_extra or {})


@dataclass(frozen=True)
class ProcurementKey:
    """Identity of a procurement in PNCP (never derived by fuzzy matching)."""

    cnpj: str
    ano: int
    sequencial: int

    @property
    def control_number(self) -> str:
        return procurement_control(self.cnpj, self.ano, self.sequencial)

    @classmethod
    def parse(cls, control_number: str) -> "ProcurementKey":
        match = PROCUREMENT_CONTROL_RE.fullmatch(control_number)
        if match is None:
            raise ValueError(f"not a procurement control number: {control_number!r}")
        return cls(match["cnpj"], int(match["year"]), int(match["seq"]))


def item_key(procurement_control: str, numero_item: int) -> str:
    return f"{procurement_control}#item={numero_item}"


def result_key(procurement_control: str, numero_item: int, sequencial_resultado: int) -> str:
    return f"{item_key(procurement_control, numero_item)}#resultado={sequencial_resultado}"


def parse_envelope(payload: Any, *, endpoint: str) -> PageEnvelope:
    try:
        return PageEnvelope.model_validate(payload)
    except ValidationError as exc:
        raise SourceContractError(
            f"malformed page envelope from {endpoint}: {envelope_problems(exc)}"
        ) from exc
