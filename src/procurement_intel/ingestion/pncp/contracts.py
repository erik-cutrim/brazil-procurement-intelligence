"""Executable source contracts for the PNCP responses this project reads.

Verified on 2026-09-22 against the production OpenAPI documents
(``/api/consulta/v3/api-docs``, ``/api/pncp/v3/api-docs``) and live responses.

Policy:
- Only fields the project uses are modelled and typed; they are the contract.
- Other fields documented by PNCP (``KNOWN_FIELDS``) are accepted and preserved untyped.
- Anything else is schema drift: accepted, preserved and reported, never silently dropped.
- A record that breaks a modelled field (missing, wrong type, inconsistent key) is quarantined.
- A page whose envelope is structurally invalid fails the run (see ``parse_envelope``).
"""

import re
from dataclasses import dataclass
from datetime import date, datetime
from decimal import Decimal
from typing import Annotated, Any, ClassVar, Self

from pydantic import (
    AfterValidator,
    BaseModel,
    ConfigDict,
    Field,
    StringConstraints,
    ValidationError,
    model_validator,
)

PROCUREMENT_CONTROL_RE = re.compile(r"^(?P<cnpj>\d{14})-1-(?P<seq>\d{6})/(?P<year>\d{4})$")
CONTRACT_CONTROL_RE = re.compile(r"^(?P<cnpj>\d{14})-2-(?P<seq>\d{6})/(?P<year>\d{4})$")

# Identifiers that may belong to natural persons (CPF / names): never echoed into quarantine.
SENSITIVE_FIELDS = frozenset(
    {
        "niFornecedor",
        "nomeRazaoSocialFornecedor",
        "niFornecedorSubContratado",
        "nomeFornecedorSubContratado",
    }
)


class SourceContractError(Exception):
    """A response is structurally unusable (e.g. malformed envelope). Fails the run."""


def _naive(value: datetime) -> datetime:
    # PNCP publishes local timestamps without offset; an offset would be a semantic change.
    if value.tzinfo is not None:
        raise ValueError("timestamp carries a UTC offset; PNCP timestamps are expected without one")
    return value


LocalDateTime = Annotated[datetime, AfterValidator(_naive)]
Amount = Annotated[Decimal, Field(max_digits=38, decimal_places=10)]
Cnpj = Annotated[str, StringConstraints(pattern=r"^\d{14}$")]
ProcurementControl = Annotated[str, StringConstraints(pattern=PROCUREMENT_CONTROL_RE.pattern)]
ContractControl = Annotated[str, StringConstraints(pattern=CONTRACT_CONTROL_RE.pattern)]


class SourceModel(BaseModel):
    model_config = ConfigDict(extra="allow", frozen=True)

    # Documented by PNCP but intentionally not modelled (kept in `source_extra_json`).
    KNOWN_FIELDS: ClassVar[frozenset[str]] = frozenset()

    def unknown_fields(self, prefix: str = "") -> list[str]:
        """Field paths not in the verified PNCP schema (schema drift), including nested ones."""
        found = [
            f"{prefix}{name}" for name in (self.model_extra or {}) if name not in self.KNOWN_FIELDS
        ]
        for name in type(self).model_fields:
            value = getattr(self, name)
            if isinstance(value, SourceModel):
                found.extend(value.unknown_fields(f"{prefix}{name}."))
        return sorted(found)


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
        return f"{self.cnpj}-1-{self.sequencial:06d}/{self.ano}"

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


@dataclass(frozen=True)
class Violation:
    rule: str
    field: str | None
    message: str
    value_preview: str | None


def safe_preview(field_path: str | None, value: Any) -> str | None:
    """Short, non-sensitive rendering of an offending value for the quarantine."""
    if value is None:
        return None
    leaf = (field_path or "").rsplit(".", 1)[-1]
    if leaf in SENSITIVE_FIELDS:
        return f"<redacted {type(value).__name__} len={len(str(value))}>"
    text = repr(value)
    return text if len(text) <= 80 else text[:77] + "..."


def validate_record[M: SourceModel](
    model: type[M], raw: Any
) -> tuple[M | None, list[Violation], list[str]]:
    """Validate one source record. Returns (model or None, violations, drift field paths)."""
    if not isinstance(raw, dict):
        return None, [Violation("not_an_object", None, "record is not a JSON object", None)], []
    try:
        record = model.model_validate(raw)
    except ValidationError as exc:
        violations = []
        for error in exc.errors(include_url=False):
            loc = ".".join(str(part) for part in error["loc"]) or None
            violations.append(
                Violation(
                    rule=error["type"],
                    field=loc,
                    message=error["msg"],
                    value_preview=None
                    if error["type"] == "missing"
                    else safe_preview(loc, error.get("input")),
                )
            )
        return None, violations, []
    return record, [], record.unknown_fields()


def parse_envelope(payload: Any, *, endpoint: str) -> PageEnvelope:
    try:
        return PageEnvelope.model_validate(payload)
    except ValidationError as exc:
        # Location and rule only: the message reaches the manifest and stdout, and the
        # offending input may contain supplier (possibly natural-person) data.
        problems = "; ".join(
            f"{'.'.join(str(part) for part in error['loc']) or '<root>'}: {error['type']}"
            for error in exc.errors(include_url=False, include_input=False)
        )
        raise SourceContractError(f"malformed page envelope from {endpoint}: {problems}") from exc


def parse_array(payload: Any, *, endpoint: str) -> list[Any]:
    if not isinstance(payload, list):
        raise SourceContractError(
            f"expected a JSON array from {endpoint}, got {type(payload).__name__}"
        )
    return payload
