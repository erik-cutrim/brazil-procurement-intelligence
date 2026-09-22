"""PNCP Bronze: typed, source-aligned Parquet (ZSTD), rebuilt deterministically from one run's Raw.

Layout (under DATA_ROOT)::

    bronze/source=pncp/entity=<entity>/publication_month=YYYY-MM/part-<run_id>.parquet
    quarantine/source=pncp/run_id=<run_id>/quarantine.parquet

Source columns keep PNCP names (nested objects flattened as ``parent_child``); provenance
columns are snake_case. Unmodelled source fields are kept in ``source_extra_json``.
No cross-source merge and no business renaming happen here (that is Silver).
Rebuilding a run replaces that run's files with byte-identical content.
"""

import json
import logging
import time
from collections import Counter, defaultdict
from collections.abc import Callable, Iterable
from dataclasses import dataclass, field
from datetime import datetime
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq

from procurement_intel.ingestion.files import (
    atomic_write_bytes,
    canonical_hash,
    canonical_json,
    loads_source_json,
    sha256_file,
)
from procurement_intel.ingestion.http import WallClock, utc_now
from procurement_intel.ingestion.pncp import SOURCE
from procurement_intel.ingestion.pncp.client import CONTRATOS, ITENS, PUBLICACAO, RESULTADOS
from procurement_intel.ingestion.pncp.contracts import (
    Contract,
    ItemResult,
    Procurement,
    ProcurementItem,
    SourceContractError,
    SourceModel,
    Violation,
    item_key,
    parse_array,
    parse_envelope,
    result_key,
    safe_preview,
    validate_record,
)
from procurement_intel.ingestion.raw import RawArtifact, RawStore
from procurement_intel.ingestion.run import (
    ArtifactRef,
    EntityCounters,
    ErrorSummary,
    ManifestStore,
    QuarantineSummary,
    RunManifest,
    RunStatus,
    StageResult,
    validate_run_id,
)
from procurement_intel.ingestion.state import StateStore

logger = logging.getLogger(__name__)

PROCUREMENTS = "procurements"
ITEMS = "procurement_items"
RESULTS = "item_results"
CONTRACTS = "contracts"
ENTITIES = (PROCUREMENTS, ITEMS, RESULTS, CONTRACTS)

AMOUNT = pa.decimal128(38, 10)
LOCAL_TS = pa.timestamp("us")  # PNCP local time, no offset (as published)
UTC_TS = pa.timestamp("us", tz="UTC")

PROVENANCE_COLUMNS: list[tuple[str, pa.DataType]] = [
    ("source_system", pa.string()),
    ("source_key", pa.string()),
    ("parent_source_key", pa.string()),
    ("pncp_control_number", pa.string()),
    ("procurement_control_number", pa.string()),
    ("endpoint_family", pa.string()),
    ("request_fingerprint", pa.string()),
    ("run_id", pa.string()),
    ("raw_artifact", pa.string()),
    ("raw_sha256", pa.string()),
    ("fetched_at", UTC_TS),
    ("source_published_at", LOCAL_TS),
    ("source_updated_at", LOCAL_TS),
    ("record_hash", pa.string()),
    ("source_extra_json", pa.string()),
]
# Provenance that must never be null (checked by `procintel quality check`).
REQUIRED_PROVENANCE = (
    "source_system",
    "source_key",
    "procurement_control_number",
    "endpoint_family",
    "request_fingerprint",
    "run_id",
    "raw_artifact",
    "raw_sha256",
    "fetched_at",
    "record_hash",
)

type Getter = Callable[[Any], Any]


def _path(dotted: str) -> Getter:
    parts = dotted.split(".")

    def get(record: Any) -> Any:
        value = record
        for part in parts:
            if value is None:
                return None
            value = getattr(value, part)
        return value

    return get


def _cols(*specs: tuple[str, pa.DataType]) -> list[tuple[str, pa.DataType, Getter]]:
    return [(dotted.replace(".", "_"), dtype, _path(dotted)) for dotted, dtype in specs]


S, I64, B, D = pa.string(), pa.int64(), pa.bool_(), pa.date32()

SOURCE_COLUMNS: dict[str, list[tuple[str, pa.DataType, Getter]]] = {
    PROCUREMENTS: _cols(
        ("numeroControlePNCP", S),
        ("orgaoEntidade.cnpj", S),
        ("orgaoEntidade.razaoSocial", S),
        ("orgaoEntidade.poderId", S),
        ("orgaoEntidade.esferaId", S),
        ("unidadeOrgao.codigoUnidade", S),
        ("unidadeOrgao.nomeUnidade", S),
        ("unidadeOrgao.ufSigla", S),
        ("unidadeOrgao.municipioNome", S),
        ("unidadeOrgao.codigoIbge", S),
        ("anoCompra", I64),
        ("sequencialCompra", I64),
        ("numeroCompra", S),
        ("processo", S),
        ("modalidadeId", I64),
        ("modalidadeNome", S),
        ("modoDisputaId", I64),
        ("modoDisputaNome", S),
        ("situacaoCompraId", I64),
        ("situacaoCompraNome", S),
        ("srp", B),
        ("objetoCompra", S),
        ("informacaoComplementar", S),
        ("amparoLegal.codigo", I64),
        ("amparoLegal.nome", S),
        ("tipoInstrumentoConvocatorioCodigo", I64),
        ("tipoInstrumentoConvocatorioNome", S),
        ("valorTotalEstimado", AMOUNT),
        ("valorTotalHomologado", AMOUNT),
        ("dataInclusao", LOCAL_TS),
        ("dataPublicacaoPncp", LOCAL_TS),
        ("dataAtualizacao", LOCAL_TS),
        ("dataAtualizacaoGlobal", LOCAL_TS),
        ("dataAberturaProposta", LOCAL_TS),
        ("dataEncerramentoProposta", LOCAL_TS),
        ("linkSistemaOrigem", S),
        ("usuarioNome", S),
    ),
    ITEMS: _cols(
        ("numeroItem", I64),
        ("descricao", S),
        ("materialOuServico", S),
        ("materialOuServicoNome", S),
        ("quantidade", AMOUNT),
        ("unidadeMedida", S),
        ("valorUnitarioEstimado", AMOUNT),
        ("valorTotal", AMOUNT),
        ("orcamentoSigiloso", B),
        ("situacaoCompraItem", I64),
        ("situacaoCompraItemNome", S),
        ("criterioJulgamentoId", I64),
        ("criterioJulgamentoNome", S),
        ("itemCategoriaId", I64),
        ("itemCategoriaNome", S),
        ("tipoBeneficio", I64),
        ("tipoBeneficioNome", S),
        ("ncmNbsCodigo", S),
        ("catalogoCodigoItem", S),
        ("temResultado", B),
        ("dataInclusao", LOCAL_TS),
        ("dataAtualizacao", LOCAL_TS),
    ),
    RESULTS: _cols(
        ("numeroItem", I64),
        ("sequencialResultado", I64),
        ("numeroControlePNCPCompra", S),
        ("niFornecedor", S),
        ("tipoPessoa", S),
        ("nomeRazaoSocialFornecedor", S),
        ("codigoPais", S),
        ("porteFornecedorId", I64),
        ("porteFornecedorNome", S),
        ("quantidadeHomologada", AMOUNT),
        ("valorUnitarioHomologado", AMOUNT),
        ("valorTotalHomologado", AMOUNT),
        ("percentualDesconto", AMOUNT),
        ("dataResultado", D),
        ("ordemClassificacaoSrp", I64),
        ("situacaoCompraItemResultadoId", I64),
        ("situacaoCompraItemResultadoNome", S),
        ("motivoCancelamento", S),
        ("dataInclusao", LOCAL_TS),
        ("dataAtualizacao", LOCAL_TS),
        ("dataCancelamento", LOCAL_TS),
    ),
    CONTRACTS: _cols(
        ("numeroControlePNCP", S),
        ("numeroControlePncpCompra", S),
        ("orgaoEntidade.cnpj", S),
        ("orgaoEntidade.razaoSocial", S),
        ("unidadeOrgao.codigoUnidade", S),
        ("unidadeOrgao.ufSigla", S),
        ("unidadeOrgao.codigoIbge", S),
        ("anoContrato", I64),
        ("sequencialContrato", I64),
        ("tipoContrato.id", I64),
        ("tipoContrato.nome", S),
        ("categoriaProcesso.id", I64),
        ("categoriaProcesso.nome", S),
        ("numeroContratoEmpenho", S),
        ("processo", S),
        ("objetoContrato", S),
        ("niFornecedor", S),
        ("tipoPessoa", S),
        ("nomeRazaoSocialFornecedor", S),
        ("codigoPaisFornecedor", S),
        ("valorInicial", AMOUNT),
        ("valorParcela", AMOUNT),
        ("valorGlobal", AMOUNT),
        ("valorAcumulado", AMOUNT),
        ("numeroParcelas", I64),
        ("numeroRetificacao", I64),
        ("receita", B),
        ("dataAssinatura", D),
        ("dataVigenciaInicio", D),
        ("dataVigenciaFim", D),
        ("dataPublicacaoPncp", LOCAL_TS),
        ("dataAtualizacao", LOCAL_TS),
        ("dataAtualizacaoGlobal", LOCAL_TS),
    ),
}


def bronze_schema(entity: str) -> pa.Schema:
    columns = [(name, dtype) for name, dtype, _ in SOURCE_COLUMNS[entity]] + PROVENANCE_COLUMNS
    return pa.schema([pa.field(name, dtype) for name, dtype in columns])


QUARANTINE_SCHEMA = pa.schema(
    [
        pa.field("entity", pa.string()),
        pa.field("source_key", pa.string()),
        pa.field("parent_source_key", pa.string()),
        pa.field("rule", pa.string()),
        pa.field("field", pa.string()),
        pa.field("value_preview", pa.string()),
        pa.field("message", pa.string()),
        pa.field("violation_count", pa.int64()),
        pa.field("violations_json", pa.string()),
        pa.field("run_id", pa.string()),
        pa.field("raw_artifact", pa.string()),
        pa.field("raw_sha256", pa.string()),
        pa.field("fetched_at", UTC_TS),
    ]
)


@dataclass
class _EntityOutput:
    rows: dict[str, dict[str, Any]] = field(default_factory=dict)
    counters: EntityCounters = field(default_factory=EntityCounters)
    drift: Counter[str] = field(default_factory=Counter)


class _Builder:
    def __init__(self, run_id: str, in_scope: set[str] | None = None) -> None:
        self.run_id = run_id
        # For --limit runs: the procurements that were actually enriched (None = all).
        self.in_scope = in_scope
        self.outputs = {entity: _EntityOutput() for entity in ENTITIES}
        self.quarantine: list[dict[str, Any]] = []
        self.envelope_drift: Counter[str] = Counter()
        self.months: dict[str, str] = {}  # procurement control number -> YYYY-MM

    def _quarantine(
        self,
        entity: str,
        artifact: RawArtifact,
        violations: list[Violation],
        *,
        source_key: str | None,
        parent_key: str | None,
    ) -> None:
        first = violations[0]
        self.quarantine.append(
            {
                "entity": entity,
                "source_key": source_key,
                "parent_source_key": parent_key,
                "rule": first.rule,
                "field": first.field,
                "value_preview": first.value_preview,
                "message": first.message,
                "violation_count": len(violations),
                "violations_json": json.dumps(
                    [v.__dict__ for v in violations], ensure_ascii=False, sort_keys=True
                ),
                "run_id": self.run_id,
                "raw_artifact": artifact.body_path,
                "raw_sha256": artifact.sha256,
                "fetched_at": artifact.fetched_at,
            }
        )
        self.outputs[entity].counters.rows_quarantined += 1

    def _add(
        self,
        entity: str,
        record: SourceModel,
        raw: dict[str, Any],
        artifact: RawArtifact,
        *,
        source_key: str,
        parent_key: str | None,
        own_control: str | None,
        procurement_control: str,
        published_at: datetime | None,
        updated_at: datetime | None,
    ) -> None:
        output = self.outputs[entity]
        output.drift.update(record.unknown_fields())
        row = {name: getter(record) for name, _, getter in SOURCE_COLUMNS[entity]}
        extra = _unmodelled(record)
        row.update(
            source_system=SOURCE,
            source_key=source_key,
            parent_source_key=parent_key,
            pncp_control_number=own_control,
            procurement_control_number=procurement_control,
            endpoint_family=artifact.endpoint_family,
            request_fingerprint=artifact.request_fingerprint,
            run_id=self.run_id,
            raw_artifact=artifact.body_path,
            raw_sha256=artifact.sha256,
            fetched_at=artifact.fetched_at,
            source_published_at=published_at,
            source_updated_at=updated_at,
            record_hash=canonical_hash(raw),
            source_extra_json=canonical_json(extra) if extra else None,
        )
        previous = output.rows.get(source_key)
        if previous is not None:
            # The same record seen twice in one run (e.g. listing pages shifting while paging):
            # keep the latest fetch, deterministically.
            output.counters.duplicates_dropped += 1
            if (previous["fetched_at"], previous["record_hash"]) >= (
                row["fetched_at"],
                row["record_hash"],
            ):
                return
        output.rows[source_key] = row

    def _records(
        self, entity: str, artifact: RawArtifact, raw_records: Iterable[Any]
    ) -> Iterable[tuple[Any, int]]:
        for index, raw in enumerate(raw_records):
            self.outputs[entity].counters.rows_read += 1
            yield raw, index

    def procurements(self, artifact: RawArtifact, payload: Any) -> None:
        envelope = parse_envelope(payload, endpoint=PUBLICACAO)
        self.envelope_drift.update(f"{PUBLICACAO}.{name}" for name in envelope.unknown_fields())
        for raw, _ in self._records(PROCUREMENTS, artifact, envelope.data):
            record, violations, _ = validate_record(Procurement, raw)
            if record is None:
                control = raw.get("numeroControlePNCP") if isinstance(raw, dict) else None
                key = control if isinstance(control, str) else None
                self._quarantine(
                    PROCUREMENTS, artifact, violations, source_key=key, parent_key=None
                )
                continue
            control = record.numeroControlePNCP
            if self.in_scope is not None and control not in self.in_scope:
                self.outputs[PROCUREMENTS].counters.rows_out_of_scope += 1
                continue
            self.months[control] = f"{record.dataPublicacaoPncp:%Y-%m}"
            self._add(
                PROCUREMENTS,
                record,
                raw,
                artifact,
                source_key=control,
                parent_key=None,
                own_control=control,
                procurement_control=control,
                published_at=record.dataPublicacaoPncp,
                updated_at=record.dataAtualizacaoGlobal or record.dataAtualizacao,
            )

    def items(self, artifact: RawArtifact, payload: Any) -> None:
        control = str(artifact.context["numeroControlePNCP"])
        for raw, _ in self._records(ITEMS, artifact, parse_array(payload, endpoint=ITENS)):
            record, violations, _ = validate_record(ProcurementItem, raw)
            numero = raw.get("numeroItem") if isinstance(raw, dict) else None
            key = item_key(control, numero) if type(numero) is int else None
            if record is None:
                self._quarantine(ITEMS, artifact, violations, source_key=key, parent_key=control)
                continue
            self._add(
                ITEMS,
                record,
                raw,
                artifact,
                source_key=item_key(control, record.numeroItem),
                parent_key=control,
                own_control=None,
                procurement_control=control,
                published_at=record.dataInclusao,
                updated_at=record.dataAtualizacao,
            )

    def results(self, artifact: RawArtifact, payload: Any) -> None:
        control = str(artifact.context["numeroControlePNCP"])
        numero = int(artifact.context["numeroItem"])
        parent = item_key(control, numero)
        for raw, _ in self._records(RESULTS, artifact, parse_array(payload, endpoint=RESULTADOS)):
            record, violations, _ = validate_record(ItemResult, raw)
            if record is not None:
                violations = _context_violations(record, control, numero)
            if record is None or violations:
                seq = raw.get("sequencialResultado") if isinstance(raw, dict) else None
                key = result_key(control, numero, seq) if type(seq) is int else None
                self._quarantine(RESULTS, artifact, violations, source_key=key, parent_key=parent)
                continue
            self._add(
                RESULTS,
                record,
                raw,
                artifact,
                source_key=result_key(control, numero, record.sequencialResultado),
                parent_key=parent,
                own_control=None,
                procurement_control=control,
                published_at=record.dataInclusao,
                updated_at=record.dataAtualizacao,
            )

    def contracts(self, artifact: RawArtifact, payload: Any) -> None:
        control = str(artifact.context["numeroControlePNCP"])
        envelope = parse_envelope(payload, endpoint=CONTRATOS)
        self.envelope_drift.update(f"{CONTRATOS}.{name}" for name in envelope.unknown_fields())
        for raw, _ in self._records(CONTRACTS, artifact, envelope.data):
            record, violations, _ = validate_record(Contract, raw)
            if record is not None and record.numeroControlePncpCompra not in (None, control):
                violations = [
                    Violation(
                        "context_mismatch",
                        "numeroControlePncpCompra",
                        "contract belongs to another procurement",
                        safe_preview("numeroControlePncpCompra", record.numeroControlePncpCompra),
                    )
                ]
            if record is None or violations:
                own = raw.get("numeroControlePNCP") if isinstance(raw, dict) else None
                key = own if isinstance(own, str) else None
                self._quarantine(
                    CONTRACTS, artifact, violations, source_key=key, parent_key=control
                )
                continue
            self._add(
                CONTRACTS,
                record,
                raw,
                artifact,
                source_key=record.numeroControlePNCP,
                parent_key=control,
                own_control=record.numeroControlePNCP,
                procurement_control=control,
                published_at=record.dataPublicacaoPncp,
                updated_at=record.dataAtualizacaoGlobal or record.dataAtualizacao,
            )

    def fetch_failure(self, entity: str, artifact: RawArtifact) -> None:
        parent = str(artifact.context.get("numeroControlePNCP"))
        if "numeroItem" in artifact.context:
            parent = item_key(parent, int(artifact.context["numeroItem"]))
        violation = Violation(
            f"http_status_{artifact.http_status}",
            None,
            f"{artifact.endpoint_family} request failed with HTTP {artifact.http_status}",
            None,
        )
        self.outputs[entity].counters.rows_read += 1
        self._quarantine(entity, artifact, [violation], source_key=None, parent_key=parent)


def _context_violations(record: ItemResult, control: str, numero: int) -> list[Violation]:
    violations = []
    if record.numeroItem != numero:
        violations.append(
            Violation(
                "context_mismatch",
                "numeroItem",
                "result belongs to another item",
                safe_preview("numeroItem", record.numeroItem),
            )
        )
    if record.numeroControlePNCPCompra not in (None, control):
        violations.append(
            Violation(
                "context_mismatch",
                "numeroControlePNCPCompra",
                "result belongs to another procurement",
                safe_preview("numeroControlePNCPCompra", record.numeroControlePNCPCompra),
            )
        )
    return violations


def _unmodelled(record: SourceModel, prefix: str = "") -> dict[str, Any]:
    """Source fields not mapped to typed columns, keyed by dotted path, with raw values."""
    extra = {f"{prefix}{name}": value for name, value in (record.model_extra or {}).items()}
    for name in type(record).model_fields:
        value = getattr(record, name)
        if isinstance(value, SourceModel):
            extra.update(_unmodelled(value, f"{prefix}{name}."))
    return extra


def _is_empty_answer(artifact: RawArtifact) -> bool:
    """A normal "no records" answer (not a failure). Mirrors the ingestion rules exactly:
    204 for every family; 404 only on page 1 of a procurement's contracts (observed PNCP
    behaviour). A 404 on a later contracts page is a fetch failure and is quarantined."""
    if artifact.http_status == 204:
        return True
    return (
        artifact.endpoint_family == CONTRATOS
        and artifact.http_status == 404
        and artifact.params.get("pagina") == "1"
    )


_ENTITY_BY_FAMILY = {
    PUBLICACAO: PROCUREMENTS,
    ITENS: ITEMS,
    RESULTADOS: RESULTS,
    CONTRATOS: CONTRACTS,
}


def _write_parquet(path: Path, table: pa.Table) -> str:
    """Write ZSTD Parquet atomically; returns the file's SHA-256."""
    sink = pa.BufferOutputStream()
    pq.write_table(table, sink, compression="zstd", use_dictionary=True, write_statistics=True)
    atomic_write_bytes(path, sink.getvalue().to_pybytes())
    return sha256_file(path)


def bronze_dir(data_root: Path) -> Path:
    return data_root / "bronze" / f"source={SOURCE}"


def quarantine_path(data_root: Path, run_id: str) -> Path:
    return data_root / "quarantine" / f"source={SOURCE}" / f"run_id={run_id}" / "quarantine.parquet"


def build_bronze(data_root: Path, run_id: str, *, wall_clock: WallClock = utc_now) -> RunManifest:
    """Transform the Raw of a succeeded ingestion run into Bronze and record it in the manifest."""
    run_id = validate_run_id(run_id)
    manifests = ManifestStore(data_root, SOURCE)
    manifest = manifests.load(run_id)
    if manifest is None:
        raise FileNotFoundError(f"no manifest for run {run_id}")
    if manifest.status is not RunStatus.SUCCEEDED:
        raise ValueError(
            f"run {run_id} ingestion is {manifest.status.value}; Bronze needs a succeeded run"
        )

    started_at = wall_clock()
    started = time.monotonic()
    manifest.bronze = StageResult(status=RunStatus.RUNNING, started_at=started_at)
    manifests.save(manifest)
    try:
        in_scope = None
        if manifest.parameters.limit is not None:
            checkpoint = StateStore(data_root, SOURCE).load_checkpoint(run_id)
            in_scope = set(checkpoint.enriched_keys) if checkpoint else set()
        builder = _transform(RawStore(data_root, SOURCE, run_id), in_scope)
        artifacts = _write_outputs(data_root, run_id, builder)
    except (SourceContractError, ValueError, OSError) as exc:
        manifest.bronze = StageResult(
            status=RunStatus.FAILED, started_at=started_at, finished_at=wall_clock()
        )
        manifest.error_summary = ErrorSummary(
            stage="bronze", category=type(exc).__name__, message=str(exc)[:500]
        )
        manifests.save(manifest)
        raise

    quarantine_by_entity = Counter(row["entity"] for row in builder.quarantine)
    quarantine_ref = artifacts.pop()
    manifest.bronze_artifacts = artifacts
    manifest.entities = {entity: builder.outputs[entity].counters for entity in ENTITIES}
    manifest.quarantine = QuarantineSummary(
        rows=len(builder.quarantine),
        by_entity=dict(sorted(quarantine_by_entity.items())),
        by_rule=dict(sorted(Counter(row["rule"] for row in builder.quarantine).items())),
        artifact=quarantine_ref,
    )
    drift = {entity: dict(sorted(builder.outputs[entity].drift.items())) for entity in ENTITIES}
    drift["envelopes"] = dict(sorted(builder.envelope_drift.items()))
    manifest.schema_drift = {name: fields for name, fields in drift.items() if fields}
    manifest.bronze = StageResult(
        status=RunStatus.SUCCEEDED, started_at=started_at, finished_at=wall_clock()
    )
    manifests.save(manifest)
    for entity in ENTITIES:
        counters = builder.outputs[entity].counters
        logger.info(
            "pncp.bronze_entity",
            extra={
                "run_id": run_id,
                "source": SOURCE,
                "stage": "bronze",
                "entity": entity,
                "rows_read": counters.rows_read,
                "rows_written": counters.rows_written,
                "rows_rejected": counters.rows_quarantined,
                "schema_drift": sorted(builder.outputs[entity].drift),
                "duration_ms": round((time.monotonic() - started) * 1000),
            },
        )
    return manifest


def _transform(store: RawStore, in_scope: set[str] | None) -> _Builder:
    builder = _Builder(store.run_id, in_scope)
    artifacts = store.artifacts()
    # Procurements first: children are partitioned by their parent's publication month.
    order = {PUBLICACAO: 0, ITENS: 1, RESULTADOS: 2, CONTRATOS: 3}
    for artifact in sorted(
        (a for a in artifacts if a.endpoint_family in order),
        key=lambda a: (order[a.endpoint_family], a.request_fingerprint),
    ):
        family = artifact.endpoint_family
        entity = _ENTITY_BY_FAMILY[family]
        if _is_empty_answer(artifact):
            continue
        if artifact.http_status != 200:
            if family == PUBLICACAO:
                raise SourceContractError(
                    f"listing artifact with HTTP {artifact.http_status} in a succeeded run"
                )
            builder.fetch_failure(entity, artifact)
            continue
        payload = loads_source_json(store.read_body(artifact))
        handler = {
            PUBLICACAO: builder.procurements,
            ITENS: builder.items,
            RESULTADOS: builder.results,
            CONTRATOS: builder.contracts,
        }[family]
        handler(artifact, payload)
    return builder


def _write_outputs(data_root: Path, run_id: str, builder: _Builder) -> list[ArtifactRef]:
    base = bronze_dir(data_root)
    # Idempotent rebuild: drop this run's previous Bronze files first.
    for old in base.glob(f"entity=*/publication_month=*/part-{run_id}.parquet"):
        old.unlink()

    refs: list[ArtifactRef] = []
    for entity in ENTITIES:
        output = builder.outputs[entity]
        by_month: dict[str, list[dict[str, Any]]] = defaultdict(list)
        for key in sorted(output.rows):
            row = output.rows[key]
            month = builder.months.get(row["procurement_control_number"])
            if month is None:
                raise ValueError(f"{entity} {key}: parent procurement missing from run {run_id}")
            by_month[month].append(row)
        output.counters.rows_written = sum(len(rows) for rows in by_month.values())
        schema = bronze_schema(entity)
        for month in sorted(by_month):
            path = (
                base / f"entity={entity}" / f"publication_month={month}" / f"part-{run_id}.parquet"
            )
            table = pa.Table.from_pylist(by_month[month], schema=schema)
            refs.append(
                ArtifactRef(
                    path=path.relative_to(data_root).as_posix(),
                    sha256=_write_parquet(path, table),
                    rows=table.num_rows,
                    entity=entity,
                )
            )

    rows = sorted(
        builder.quarantine,
        key=lambda r: (r["entity"], r["raw_artifact"], r["source_key"] or "", r["violations_json"]),
    )
    q_path = quarantine_path(data_root, run_id)
    q_table = pa.Table.from_pylist(rows, schema=QUARANTINE_SCHEMA)
    refs.append(
        ArtifactRef(
            path=q_path.relative_to(data_root).as_posix(),
            sha256=_write_parquet(q_path, q_table),
            rows=q_table.num_rows,
            entity="quarantine",
        )
    )
    return refs
