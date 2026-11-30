"""Layout of a Receita Federal CNPJ open-data release.

Column order follows the official metadata ("Novo Layout para os DADOS ABERTOS do CNPJ",
<https://www.gov.br/receitafederal/dados/cnpj-metadados.pdf>, 2021-12-02), checked against
the files of the 2026-11 release: no header, ``;`` separator, every field quoted, ISO-8859-1,
LF line ends, dates ``YYYYMMDD`` (``00000000`` or empty when absent), ``capital_social`` with
a decimal comma. Quoted fields can contain ``;``: lines are parsed as CSV, never split.

Data minimisation (ADR 0008): the shareholder files (``Socios*``) are never downloaded, and
establishment address, phone, fax and e-mail columns never leave Raw.
"""

from dataclasses import dataclass

EMPRESAS = (
    "cnpj_basico",
    "razao_social",
    "natureza_juridica",
    "qualificacao_responsavel",
    "capital_social",
    "porte",
    "ente_federativo_responsavel",
)

ESTABELECIMENTOS = (
    "cnpj_basico",
    "cnpj_ordem",
    "cnpj_dv",
    "identificador_matriz_filial",
    "nome_fantasia",
    "situacao_cadastral",
    "data_situacao_cadastral",
    "motivo_situacao_cadastral",
    "nome_cidade_exterior",
    "pais",
    "data_inicio_atividade",
    "cnae_fiscal_principal",
    "cnae_fiscal_secundaria",
    "tipo_logradouro",
    "logradouro",
    "numero",
    "complemento",
    "bairro",
    "cep",
    "uf",
    "municipio",
    "ddd_1",
    "telefone_1",
    "ddd_2",
    "telefone_2",
    "ddd_fax",
    "fax",
    "correio_eletronico",
    "situacao_especial",
    "data_situacao_especial",
)

ESTABELECIMENTOS_KEPT = (
    "cnpj_basico",
    "cnpj_ordem",
    "cnpj_dv",
    "identificador_matriz_filial",
    "nome_fantasia",
    "situacao_cadastral",
    "data_situacao_cadastral",
    "motivo_situacao_cadastral",
    "data_inicio_atividade",
    "cnae_fiscal_principal",
    "cnae_fiscal_secundaria",
    "uf",
    "municipio",
    "situacao_especial",
    "data_situacao_especial",
)

SIMPLES = (
    "cnpj_basico",
    "opcao_simples",
    "data_opcao_simples",
    "data_exclusao_simples",
    "opcao_mei",
    "data_opcao_mei",
    "data_exclusao_mei",
)

DOMAIN = ("codigo", "descricao")

# Identificador matriz/filial: 1 = head office (matriz), 2 = branch (filial).
HEAD_OFFICE = "1"


@dataclass(frozen=True)
class Dataset:
    """One dataset of a release, as files ``<prefix>0..9.zip`` or a single ``<prefix>.zip``."""

    entity: str  # Bronze entity name
    prefix: str  # official file name prefix
    parts: int  # 10 for split datasets, 0 for a single file
    columns: tuple[str, ...]  # official column order
    kept: tuple[str, ...]  # columns written to Bronze
    registry: bool  # filtered by CNPJ root (True) or a domain table kept whole (False)

    def files(self) -> list[str]:
        if self.parts == 0:
            return [f"{self.prefix}.zip"]
        return [f"{self.prefix}{n}.zip" for n in range(self.parts)]


DATASETS: tuple[Dataset, ...] = (
    Dataset("companies", "Empresas", 10, EMPRESAS, EMPRESAS, registry=True),
    Dataset(
        "establishments",
        "Estabelecimentos",
        10,
        ESTABELECIMENTOS,
        ESTABELECIMENTOS_KEPT,
        registry=True,
    ),
    Dataset("simples", "Simples", 0, SIMPLES, SIMPLES, registry=True),
    Dataset("cnaes", "Cnaes", 0, DOMAIN, DOMAIN, registry=False),
    Dataset("legal_natures", "Naturezas", 0, DOMAIN, DOMAIN, registry=False),
    Dataset("municipalities", "Municipios", 0, DOMAIN, DOMAIN, registry=False),
    Dataset("status_reasons", "Motivos", 0, DOMAIN, DOMAIN, registry=False),
)

DATASET_BY_ENTITY = {d.entity: d for d in DATASETS}
RELEASE_FILES: tuple[str, ...] = tuple(name for d in DATASETS for name in d.files())


def dataset_of(file_name: str) -> Dataset:
    for dataset in DATASETS:
        if file_name in dataset.files():
            return dataset
    raise KeyError(f"{file_name} is not part of the datasets this project reads")
