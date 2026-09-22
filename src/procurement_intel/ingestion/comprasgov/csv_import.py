"""Bounded import of the official Compras.gov.br CSV files (backfill path).

The official repository (https://repositorio.dados.gov.br/seges/comprasgov/) publishes the
three Lei 14.133 datasets as daily, monthly and annual CSV files. This module imports one
local file that the operator downloaded; it never crawls the repository and never downloads
files itself (annual files reach several GB).

- The file is copied into Raw as-is (SHA-256, size, import time, declared origin URL).
- The header must contain every column observed in the official file (2026-09-22); unknown
  extra columns are accepted and reported as drift.
- Each CSV column is mapped **explicitly** to the API field of the same meaning, so Bronze
  holds the same columns for API and CSV rows; CSV-only columns are preserved in
  ``source_extra_json``. Silver never needs to know how a record arrived.
- An import never moves any watermark.

Observed file format: UTF-8, comma-separated, header row, "True"/"False" booleans, decimal
numbers written with a trailing ".0", "YYYY-MM-DD HH:MM:SS" timestamps, empty = null.
"""

import csv
import logging
from collections.abc import Iterator
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Literal
from urllib.parse import urlsplit

from procurement_intel.ingestion.comprasgov import SOURCE
from procurement_intel.ingestion.comprasgov.contracts import (
    ModernItem,
    ModernProcurement,
    ModernResult,
)
from procurement_intel.ingestion.config import IngestionSettings
from procurement_intel.ingestion.contracts import SourceModel
from procurement_intel.ingestion.engine import InvalidRequestError
from procurement_intel.ingestion.files import canonical_hash, sha256_file
from procurement_intel.ingestion.http import WallClock, utc_now
from procurement_intel.ingestion.raw import RawStore, raw_digest
from procurement_intel.ingestion.run import (
    ErrorSummary,
    ManifestStore,
    RawSummary,
    RunManifest,
    RunMode,
    RunParameters,
    RunStatus,
    StageResult,
    validate_run_id,
)

logger = logging.getLogger(__name__)

REPOSITORY_HOST = "repositorio.dados.gov.br"
REPOSITORY_PATH = "/seges/comprasgov/"
# Descriptions can be long; the csv module's default field limit (128 KiB) is not enough.
csv.field_size_limit(16 * 1024 * 1024)


class CsvHeaderError(ValueError):
    """The file's header does not have the columns of the official dataset."""


class CsvFormatError(ValueError):
    """A record is not well-formed CSV (bad quoting, or fewer/more fields than the header:
    e.g. a truncated download). The whole file fails; nothing of it reaches Bronze."""


@dataclass(frozen=True)
class CsvDataset:
    name: str
    view: str  # official file view name, e.g. VW_FT_PNCP_COMPRA
    model: type[SourceModel]
    # CSV column -> API field with the same meaning.
    columns: dict[str, str]
    # Columns only the file has (no API counterpart); preserved in source_extra_json.
    csv_only: tuple[str, ...] = ()
    # CSV column that flags superseded rows (value "False"), if any.
    current_flag: str | None = None
    required: tuple[str, ...] = field(init=False)

    def __post_init__(self) -> None:
        object.__setattr__(self, "required", (*self.columns, *self.csv_only))


def _same(*names: str) -> dict[str, str]:
    """snake_case CSV name -> camelCase API name, for columns that differ only by case."""
    mapped = {}
    for name in names:
        head, *rest = name.split("_")
        mapped[name] = head + "".join(part[:1].upper() + part[1:] for part in rest)
    return mapped


CONTRATACOES = CsvDataset(
    name="contratacoes",
    view="VW_FT_PNCP_COMPRA",
    model=ModernProcurement,
    columns={
        **_same(
            "modalidade_id_pncp",
            "modo_disputa_id_pncp",
            "id_compra",
            "valor_total_estimado",
            "valor_total_homologado",
            "orgao_subrogado_cnpj",
            "orgao_subrogado_razao_social",
            "orgao_subrogado_esfera_id",
            "orgao_subrogado_poder_id",
            "codigo_orgao",
            "unidade_orgao_codigo_unidade",
            "unidade_orgao_nome_unidade",
            "unidade_orgao_uf_sigla",
            "unidade_orgao_municipio_nome",
            "unidade_orgao_codigo_ibge",
            "unidade_subrogada_codigo_unidade",
            "unidade_subrogada_nome_unidade",
            "unidade_subrogada_uf_sigla",
            "unidade_subrogada_municipio_nome",
            "unidade_subrogada_codigo_ibge",
            "numero_compra",
            "data_atualizacao_pncp",
            "data_publicacao_pncp",
            "codigo_modo_disputa",
            "codigo_modalidade",
            "srp",
            "ano_compra_pncp",
            "sequencial_compra_pncp",
            "orgao_entidade_cnpj",
            "orgao_entidade_razao_social",
            "orgao_entidade_esfera_id",
            "orgao_entidade_poder_id",
            "data_inclusao_pncp",
            "amparo_legal_codigo_pncp",
            "amparo_legal_nome",
            "amparo_legal_descricao",
            "data_abertura_proposta_pncp",
            "data_encerramento_proposta_pncp",
            "informacao_complementar",
            "processo",
            "objeto_compra",
            "existe_resultado",
            "modalidade_nome",
            "orcamento_sigiloso_codigo",
            "orcamento_sigiloso_descricao",
            "situacao_compra_id_pncp",
            "situacao_compra_nome_pncp",
            "tipo_instrumento_convocatorio_codigo_pncp",
            "tipo_instrumento_convocatorio_nome",
            "modo_disputa_nome_pncp",
            "contratacao_excluida",
        ),
        "numero_controle_PNCP": "numeroControlePNCP",
    },
    csv_only=(
        "cod_compra",
        "ind_atual",
        "unidade_orgao_uf_nome",
        "unidade_subrogada_uf_nome",
        "link_sistema_origem",
        "justificativa_presencial",
        "usuario_nome",
    ),
    current_flag="ind_atual",
)

ITENS = CsvDataset(
    name="itens",
    view="VW_FT_PNCP_COMPRA_ITEM",
    model=ModernItem,
    columns={
        **_same(
            "codigo_classe",
            "codigo_grupo",
            "numero_item_pncp",
            "numero_grupo",
            "numero_item_compra",
            "descricao_resumida",
            "material_ou_servico",
            "material_ou_servico_nome",
            "valor_unitario_estimado",
            "valor_total",
            "quantidade",
            "unidade_medida",
            "orcamento_sigiloso",
            "item_categoria_id_pncp",
            "item_categoria_nome",
            "criterio_julgamento_id_pncp",
            "criterio_julgamento_nome",
            "situacao_compra_item",
            "situacao_compra_item_nome",
            "tipo_beneficio",
            "tipo_beneficio_nome",
            "incentivo_produtivo_basico",
            "data_inclusao_pncp",
            "data_atualizacao_pncp",
            "tem_resultado",
            "cod_item_catalogo",
            "cod_fornecedor",
            "nome_fornecedor",
            "data_resultado",
            "valor_total_resultado",
            "valor_unitario_resultado",
            "quantidade_resultado",
            "id_compra",
            "id_compra_item",
            "orgao_entidade_cnpj",
            "unidade_orgao_codigo_unidade",
            "margem_preferencia_normal",
            "percentual_margem_preferencia_normal",
            "margem_preferencia_adicional",
            "percentual_margem_preferencia_adicional",
        ),
        "descricao_detalhada": "descricaodetalhada",
        "ID_contratacao_PNCP": "idContratacaoPNCP",
        "codigo_NCM": "codigoNCM",
        "descricao_NCM": "descricaoNCM",
        "numero_controle_PNCP_compra": "numeroControlePNCPCompra",
    },
    csv_only=(
        "srk_pncp_item_compra",
        "cod_compra",
        "cod_item_compra",
        "patrimonio",
        "codigo_registro_imobiliario",
        "ano_compra",
        "sequencial_compra",
        "TXT_LINK_MATERIAL",
        "TXT_LINK_CLASSE",
        "TXT_LINK_SERVICO",
        "TXT_LINK_GRUPO",
        "COD_RESULTADO_ITEM",
    ),
)

RESULTADOS = CsvDataset(
    name="resultados",
    view="VW_DM_PNCP_ITEM_RESULTADO",
    model=ModernResult,
    columns={
        **_same(
            "id_compra",
            "id_compra_item",
            "data_atualizacao_pncp",
            "ni_fornecedor",
            "tipo_pessoa",
            "data_inclusao_pncp",
            "numero_item_pncp",
            "data_cancelamento_pncp",
            "nome_razao_social_fornecedor",
            "codigo_pais",
            "porte_fornecedor_id",
            "quantidade_homologada",
            "valor_unitario_homologado",
            "valor_total_homologado",
            "percentual_desconto",
            "indicador_subcontratacao",
            "ordem_classificacao_srp",
            "data_resultado_pncp",
            "motivo_cancelamento",
            "porte_fornecedor_nome",
            "situacao_compra_item_resultado_nome",
            "sequencial_resultado",
            "natureza_juridica_nome",
            "natureza_juridica_id",
            "situacao_compra_item_resultado_id",
            "orgao_entidade_cnpj",
            "unidade_orgao_codigo_unidade",
            "aplicacao_margem_preferencia",
            "amparo_legal_margem_preferencia_id",
            "amparo_legal_margem_preferencia_nome",
            "aplicacao_beneficio_meepp",
            "aplicacao_criterio_desempate",
            "amparo_legal_criterio_desempate_id",
            "amparo_legal_criterio_desempate_nome",
            "moeda_estrangeira_id",
            "data_cotacao_moeda_estrangeira",
            "valor_nominal_moeda_estrangeira",
            "pais_origem_produto_servico_id",
            "timezone_cotacao_moeda_estrangeira",
            "unidade_orgao_uf_sigla",
        ),
        "id_contratacao_pncp": "idContratacaoPNCP",
        "numero_controle_PNCP_compra": "numeroControlePNCPCompra",
    },
    csv_only=(
        "srk_item_resultado",
        "sequencial_compra",
        "ano_compra",
        "amparo_legal_margem_preferencia_descricao",
        "amparo_legal_criterio_desempate_descricao",
        "COD_RESULTADO_ITEM",
    ),
)

DATASETS: dict[str, CsvDataset] = {d.name: d for d in (CONTRATACOES, ITENS, RESULTADOS)}


@dataclass(frozen=True)
class CsvRow:
    line: int  # first line of the record in the file (header = line 1)
    raw: dict[str, str]  # the row as read (CSV names, text values)
    record: dict[str, Any]  # mapped to API names, empty values as None
    csv_only: dict[str, str]  # CSV-only columns (non-empty values)
    unknown: dict[str, str]  # columns not in the official header (drift)
    superseded: bool


def read_header(path: Path) -> list[str]:
    with path.open(encoding="utf-8-sig", newline="") as handle:
        return next(csv.reader(handle), [])


def check_header(dataset: CsvDataset, header: list[str]) -> tuple[list[str], list[str]]:
    """(missing official columns, unknown extra columns)."""
    missing = [name for name in dataset.required if name not in header]
    unknown = [name for name in header if name not in dataset.required]
    return missing, unknown


def iter_rows(dataset: CsvDataset, path: Path) -> Iterator[CsvRow]:
    with path.open(encoding="utf-8-sig", newline="") as handle:
        reader = csv.reader(handle, strict=True)
        header = next(reader, [])
        known = set(dataset.required)
        while True:
            start = reader.line_num + 1  # first line of the next record
            try:
                values = next(reader)
            except StopIteration:
                return
            except csv.Error as exc:
                raise CsvFormatError(f"line {reader.line_num}: {exc}") from exc
            if not values:  # blank line
                continue
            if len(values) != len(header):
                raise CsvFormatError(
                    f"line {start}: {len(values)} fields, the header has {len(header)}"
                )
            row = dict(zip(header, values, strict=True))
            record = {api: (row[csv_name] or None) for csv_name, api in dataset.columns.items()}
            csv_only = {name: row[name] for name in dataset.csv_only if row.get(name)}
            unknown = {name: row[name] for name in header if name not in known and row[name]}
            flag = row.get(dataset.current_flag) if dataset.current_flag else None
            yield CsvRow(
                line=start,
                raw=row,
                record=record,
                csv_only=csv_only,
                unknown=unknown,
                superseded=flag == "False",
            )


def validate_source_url(url: str | None) -> str | None:
    """Only the official repository is accepted as a declared origin."""
    if url is None:
        return None
    parts = urlsplit(url)
    if (
        parts.scheme != "https"
        or parts.hostname != REPOSITORY_HOST
        or not parts.path.startswith(REPOSITORY_PATH)
    ):
        raise InvalidRequestError(
            f"--source-url must be a file of https://{REPOSITORY_HOST}{REPOSITORY_PATH}"
        )
    return url


@dataclass(frozen=True)
class CsvImportRequest:
    run_id: str
    dataset: str
    file: Path
    source_url: str | None = None
    mode: Literal[RunMode.IMPORT, RunMode.SAMPLE] = RunMode.IMPORT


def import_csv(
    settings: IngestionSettings, request: CsvImportRequest, *, wall_clock: WallClock = utc_now
) -> RunManifest:
    """Copy one official CSV file into Raw and validate its header. Bronze is built by
    ``procintel bronze compras``. The run fails (evidence kept) on a header mismatch."""
    run_id = validate_run_id(request.run_id)
    dataset = DATASETS.get(request.dataset)
    if dataset is None:
        raise InvalidRequestError(f"unknown dataset {request.dataset!r}; use {sorted(DATASETS)}")
    if not request.file.is_file():
        raise InvalidRequestError(f"{request.file} is not a file")
    source_url = validate_source_url(request.source_url)
    digest = sha256_file(request.file)
    fingerprint = canonical_hash(
        {
            "source": SOURCE,
            "stream": f"csv_{dataset.name}",
            "mode": request.mode.value,
            "file_sha256": digest,
            "filename": request.file.name,
            "source_url": source_url,
        }
    )
    manifests = ManifestStore(settings.data_root, SOURCE)
    manifest = manifests.load(run_id)
    if manifest is not None and manifest.plan_fingerprint != fingerprint:
        raise InvalidRequestError(f"run id {run_id} was already used with different parameters")
    if manifest is not None and manifest.status is RunStatus.SUCCEEDED:
        return manifest

    now = wall_clock()
    manifest = RunManifest(
        run_id=run_id,
        source=SOURCE,
        stream=f"csv_{dataset.name}",
        mode=request.mode,
        scope="full",
        parameters=RunParameters(
            dataset=dataset.name, source_file=str(request.file), source_url=source_url
        ),
        plan_fingerprint=fingerprint,
        status=RunStatus.RUNNING,
        started_at=now,
        ingest=StageResult(status=RunStatus.RUNNING, started_at=now),
    )
    manifests.save(manifest)
    store = RawStore(settings.data_root, SOURCE, run_id)
    artifact = store.save_file(dataset.name, request.file, source_url=source_url, imported_at=now)
    manifest.raw = RawSummary(
        root=store.run_dir.relative_to(settings.data_root).as_posix(),
        artifacts=1,
        bytes=artifact.size_bytes,
        digest=raw_digest([artifact]),
    )
    missing, unknown = check_header(dataset, read_header(settings.data_root / artifact.body_path))
    finished = wall_clock()
    if artifact.sha256 != digest:
        manifest.status = RunStatus.FAILED
        manifest.error_summary = ErrorSummary(
            stage="ingest",
            category="file_changed",
            message=f"{request.file} changed while it was being imported; import it again",
        )
    elif missing:
        manifest.status = RunStatus.FAILED
        manifest.error_summary = ErrorSummary(
            stage="ingest",
            category="csv_header_mismatch",
            message=f"{dataset.view}: missing columns {missing[:20]}"[:500],
        )
    else:
        manifest.status = RunStatus.SUCCEEDED
    if unknown:
        manifest.schema_drift = {"csv_header": dict.fromkeys(sorted(unknown), 1)}
    manifest.finished_at = finished
    manifest.ingest = StageResult(status=manifest.status, started_at=now, finished_at=finished)
    manifests.save(manifest)
    logger.log(
        logging.INFO if manifest.status is RunStatus.SUCCEEDED else logging.ERROR,
        "comprasgov.csv_import_finished",
        extra={
            "run_id": run_id,
            "source": SOURCE,
            "stage": "ingest",
            "dataset": dataset.name,
            "status": manifest.status.value,
            "bytes": artifact.size_bytes,
            "raw_artifact": artifact.body_path,
            "schema_drift": sorted(unknown),
            "error_category": manifest.error_summary.category if manifest.error_summary else None,
        },
    )
    return manifest
