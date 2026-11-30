"""Compras.gov.br Bronze: typed, source-aligned Parquet (ZSTD), rebuilt from one run's Raw.

Layout (under DATA_ROOT)::

    bronze/source=comprasgov/entity=<entity>/part-<run_id>.parquet
    quarantine/source=comprasgov/run_id=<run_id>/quarantine.parquet

Entities: modern_procurements, modern_items, modern_results (Lei 14.133), legacy_procurements,
legacy_items (federal legacy), catalog_material_items (CATMAT), catalog_service_items (CATSER).

Source columns keep the Compras.gov.br API field names; rows read from the official CSV files
are mapped onto the same columns (``access_method = "csv"``), and CSV-only columns are kept
in ``source_extra_json``. Provenance columns are snake_case. No cross-source merge happens
here (that is Silver). Rebuilding a run replaces that run's files with identical content.
"""

import functools
import logging
import time
import types
import typing
from collections import Counter
from datetime import date, datetime
from datetime import time as dtime
from decimal import Decimal
from pathlib import Path
from typing import Any

import pyarrow as pa

from procurement_intel.ingestion.bronze_common import (
    AMOUNT,
    I64,
    LOCAL_TS,
    UTC_TS,
    B,
    D,
    EntityOutput,
    Origin,
    S,
    keep_latest,
    quarantine_row,
    unmodelled,
    write_parquet,
    write_quarantine,
)
from procurement_intel.ingestion.comprasgov import SOURCE
from procurement_intel.ingestion.comprasgov.contracts import (
    CatalogMaterialItem,
    CatalogServiceItem,
    LegacyItem,
    LegacyProcurement,
    ModernItem,
    ModernProcurement,
    ModernResult,
    modern_result_key,
    parse_envelope,
)
from procurement_intel.ingestion.comprasgov.csv_import import DATASETS, iter_rows
from procurement_intel.ingestion.comprasgov.endpoints import (
    CATALOG_MATERIAL,
    CATALOG_SERVICE,
    LEGACY_ITEMS,
    LEGACY_PROCUREMENTS,
    MODERN_ITEMS,
    MODERN_PROCUREMENTS,
    MODERN_RESULTS,
)
from procurement_intel.ingestion.contracts import (
    SourceContractError,
    SourceModel,
    Violation,
    safe_preview,
    validate_record,
)
from procurement_intel.ingestion.files import canonical_hash, canonical_json, loads_source_json
from procurement_intel.ingestion.http import WallClock, utc_now
from procurement_intel.ingestion.raw import RawStore
from procurement_intel.ingestion.run import (
    ArtifactRef,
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

MODERN_PROCUREMENT_ENTITY = "modern_procurements"
MODERN_ITEM_ENTITY = "modern_items"
MODERN_RESULT_ENTITY = "modern_results"
LEGACY_PROCUREMENT_ENTITY = "legacy_procurements"
LEGACY_ITEM_ENTITY = "legacy_items"
CATALOG_MATERIAL_ENTITY = "catalog_material_items"
CATALOG_SERVICE_ENTITY = "catalog_service_items"
ENTITIES = (
    MODERN_PROCUREMENT_ENTITY,
    MODERN_ITEM_ENTITY,
    MODERN_RESULT_ENTITY,
    LEGACY_PROCUREMENT_ENTITY,
    LEGACY_ITEM_ENTITY,
    CATALOG_MATERIAL_ENTITY,
    CATALOG_SERVICE_ENTITY,
)

MODELS: dict[str, type[SourceModel]] = {
    MODERN_PROCUREMENT_ENTITY: ModernProcurement,
    MODERN_ITEM_ENTITY: ModernItem,
    MODERN_RESULT_ENTITY: ModernResult,
    LEGACY_PROCUREMENT_ENTITY: LegacyProcurement,
    LEGACY_ITEM_ENTITY: LegacyItem,
    CATALOG_MATERIAL_ENTITY: CatalogMaterialItem,
    CATALOG_SERVICE_ENTITY: CatalogServiceItem,
}
ENTITY_BY_FAMILY = {
    MODERN_PROCUREMENTS: MODERN_PROCUREMENT_ENTITY,
    MODERN_ITEMS: MODERN_ITEM_ENTITY,
    MODERN_RESULTS: MODERN_RESULT_ENTITY,
    LEGACY_PROCUREMENTS: LEGACY_PROCUREMENT_ENTITY,
    LEGACY_ITEMS: LEGACY_ITEM_ENTITY,
    CATALOG_MATERIAL: CATALOG_MATERIAL_ENTITY,
    CATALOG_SERVICE: CATALOG_SERVICE_ENTITY,
}
ENTITY_BY_DATASET = {
    "contratacoes": MODERN_PROCUREMENT_ENTITY,
    "itens": MODERN_ITEM_ENTITY,
    "resultados": MODERN_RESULT_ENTITY,
}
# Children fetched by the key of their parent: (context key, record field).
CHILD_CONTEXT = {
    MODERN_ITEMS: ("idCompra", "idCompra"),
    MODERN_RESULTS: ("idCompra", "idCompra"),
    LEGACY_ITEMS: ("id_compra", "id_compra"),
}

PROVENANCE_COLUMNS: list[tuple[str, pa.DataType]] = [
    ("source_system", S),
    ("source_key", S),
    ("parent_source_key", S),
    ("pncp_control_number", S),
    ("access_method", S),  # "api" | "csv"
    ("endpoint_family", S),  # API family, or "csv:<dataset>"
    ("request_fingerprint", S),  # API only
    ("source_row_number", I64),  # CSV only: line of the record in the file
    ("run_id", S),
    ("raw_artifact", S),
    ("raw_sha256", S),
    ("fetched_at", UTC_TS),  # fetch time (API) or import time (CSV)
    ("source_published_at", LOCAL_TS),
    ("source_updated_at", LOCAL_TS),
    ("record_hash", S),
    ("source_extra_json", S),
]
REQUIRED_PROVENANCE = (
    "source_system",
    "source_key",
    "access_method",
    "endpoint_family",
    "run_id",
    "raw_artifact",
    "raw_sha256",
    "fetched_at",
    "record_hash",
)
API_ONLY_PROVENANCE = ("request_fingerprint",)


_ARROW_BY_PYTHON: dict[Any, pa.DataType] = {
    bool: B,
    int: I64,
    Decimal: AMOUNT,
    datetime: LOCAL_TS,
    date: D,
    str: S,
}


def _arrow_type(annotation: Any) -> pa.DataType:
    """Bronze type of a contract field: unwraps ``X | None`` and ``Annotated[X, ...]``."""
    while True:
        if typing.get_origin(annotation) is typing.Annotated:
            annotation = typing.get_args(annotation)[0]
        elif (
            isinstance(annotation, types.UnionType) or typing.get_origin(annotation) is typing.Union
        ):
            (annotation,) = [a for a in typing.get_args(annotation) if a is not type(None)]
        else:
            break
    if annotation not in _ARROW_BY_PYTHON:
        raise TypeError(f"no Bronze type for {annotation!r}")
    return _ARROW_BY_PYTHON[annotation]


@functools.cache
def source_columns(entity: str) -> list[tuple[str, pa.DataType]]:
    """Typed source columns: the modelled fields of the contract, in declaration order."""
    model = MODELS[entity]
    return [(name, _arrow_type(info.annotation)) for name, info in model.model_fields.items()]


def bronze_schema(entity: str) -> pa.Schema:
    columns = source_columns(entity) + PROVENANCE_COLUMNS
    return pa.schema([pa.field(name, dtype) for name, dtype in columns])


def _midnight(value: date | None) -> datetime | None:
    return None if value is None else datetime.combine(value, dtime())


class _Builder:
    def __init__(self, run_id: str, in_scope: set[str] | None = None) -> None:
        self.run_id = run_id
        self.in_scope = in_scope  # --limit runs: the parents actually enriched
        self.outputs = {entity: EntityOutput() for entity in ENTITIES}
        self.quarantine: list[dict[str, Any]] = []
        self.envelope_drift: Counter[str] = Counter()

    def _quarantine(
        self,
        entity: str,
        origin: Origin,
        violations: list[Violation],
        *,
        source_key: str | None,
        parent_key: str | None,
    ) -> None:
        self.quarantine.append(
            quarantine_row(
                entity,
                origin,
                violations,
                run_id=self.run_id,
                source_key=source_key,
                parent_key=parent_key,
            )
        )
        self.outputs[entity].counters.rows_quarantined += 1

    def record(
        self,
        entity: str,
        raw: dict[str, Any] | Any,
        origin: Origin,
        *,
        access_method: str,
        endpoint_family: str,
        request_fingerprint: str | None = None,
        row_number: int | None = None,
        context: tuple[str, str] | None = None,
        hash_source: Any = None,
        csv_only: dict[str, str] | None = None,
        unknown_csv: dict[str, str] | None = None,
    ) -> None:
        """Validate one record and add it to Bronze or to the quarantine."""
        output = self.outputs[entity]
        output.counters.rows_read += 1
        model = MODELS[entity]
        record, violations, _ = validate_record(model, raw)
        if record is not None and context is not None:
            field_name, expected = context
            actual = getattr(record, field_name)
            if actual != expected:
                violations = [
                    Violation(
                        "context_mismatch",
                        field_name,
                        "record belongs to another parent than the one requested",
                        safe_preview(field_name, actual),
                    )
                ]
        keys = _keys(entity, record) if record is not None else _raw_keys(entity, raw)
        if record is None or violations:
            self._quarantine(entity, origin, violations, source_key=keys[0], parent_key=keys[1])
            return
        source_key, parent_key = keys
        assert source_key is not None  # noqa: S101 - validated records always have a key
        if self.in_scope is not None and _procurement_key(record, source_key) not in self.in_scope:
            output.counters.rows_out_of_scope += 1
            return
        output.drift.update(record.unknown_fields())
        if unknown_csv:
            output.drift.update(sorted(unknown_csv))
        extra = unmodelled(record)
        if csv_only:
            extra.update({f"csv.{name}": value for name, value in csv_only.items()})
        if unknown_csv:
            extra.update({f"csv.{name}": value for name, value in unknown_csv.items()})
        published, updated = _timestamps(record)
        row = {name: getattr(record, name) for name, _ in source_columns(entity)}
        row.update(
            source_system=SOURCE,
            source_key=source_key,
            parent_source_key=parent_key,
            pncp_control_number=_control(record),
            access_method=access_method,
            endpoint_family=endpoint_family,
            request_fingerprint=request_fingerprint,
            source_row_number=row_number,
            run_id=self.run_id,
            raw_artifact=origin.raw_artifact,
            raw_sha256=origin.raw_sha256,
            fetched_at=origin.fetched_at,
            source_published_at=published,
            source_updated_at=updated,
            record_hash=canonical_hash(raw if hash_source is None else hash_source),
            source_extra_json=canonical_json(extra) if extra else None,
        )
        keep_latest(output, source_key, row, by_source_update=True)


def _keys(entity: str, record: SourceModel) -> tuple[str | None, str | None]:
    """(natural key, parent natural key). Never derived from descriptions."""
    if isinstance(record, ModernProcurement):
        return record.idCompra, None
    if isinstance(record, ModernItem):
        return record.idCompraItem, record.idCompra
    if isinstance(record, ModernResult):
        return modern_result_key(record.idCompraItem, record.sequencialResultado), (
            record.idCompraItem
        )
    if isinstance(record, LegacyProcurement):
        return record.id_compra, None
    if isinstance(record, LegacyItem):
        return record.id_compra_item, record.id_compra
    if isinstance(record, CatalogMaterialItem):
        return f"M:{record.codigoItem}", None
    if isinstance(record, CatalogServiceItem):
        return f"S:{record.codigoServico}", None
    raise TypeError(f"unexpected record for {entity}")


def _procurement_key(record: SourceModel, source_key: str) -> str:
    """The procurement a record belongs to (what `--limit` counts)."""
    if isinstance(record, ModernItem | ModernResult):
        return record.idCompra
    if isinstance(record, LegacyItem):
        return record.id_compra
    return source_key


def _raw_keys(entity: str, raw: Any) -> tuple[str | None, str | None]:
    """Best-effort keys of an invalid record, for the quarantine only."""
    if not isinstance(raw, dict):
        return None, None

    def text(name: str) -> str | None:
        value = raw.get(name)
        return str(value) if isinstance(value, str | int) and not isinstance(value, bool) else None

    fields = {
        MODERN_PROCUREMENT_ENTITY: ("idCompra", None),
        MODERN_ITEM_ENTITY: ("idCompraItem", "idCompra"),
        MODERN_RESULT_ENTITY: (None, "idCompraItem"),
        LEGACY_PROCUREMENT_ENTITY: ("id_compra", None),
        LEGACY_ITEM_ENTITY: ("id_compra_item", "id_compra"),
        CATALOG_MATERIAL_ENTITY: ("codigoItem", None),
        CATALOG_SERVICE_ENTITY: ("codigoServico", None),
    }[entity]
    return (text(fields[0]) if fields[0] else None), (text(fields[1]) if fields[1] else None)


def _control(record: SourceModel) -> str | None:
    if isinstance(record, ModernProcurement):
        return record.numeroControlePNCP
    if isinstance(record, ModernItem | ModernResult):
        return record.control_number
    return None


def _timestamps(record: SourceModel) -> tuple[datetime | None, datetime | None]:
    if isinstance(record, ModernProcurement):
        return record.dataPublicacaoPncp, record.dataAtualizacaoPncp
    if isinstance(record, ModernItem | ModernResult):
        return record.dataInclusaoPncp, record.dataAtualizacaoPncp
    if isinstance(record, LegacyProcurement):
        return _midnight(record.data_publicacao), record.dt_alteracao
    if isinstance(record, LegacyItem):
        return None, record.dt_alteracao
    if isinstance(record, CatalogMaterialItem | CatalogServiceItem):
        return None, record.dataHoraAtualizacao
    return None, None


def bronze_dir(data_root: Path) -> Path:
    return data_root / "bronze" / f"source={SOURCE}"


def quarantine_path(data_root: Path, run_id: str) -> Path:
    return data_root / "quarantine" / f"source={SOURCE}" / f"run_id={run_id}" / "quarantine.parquet"


def _transform_api(store: RawStore, builder: _Builder) -> None:
    order = {family: index for index, family in enumerate(ENTITY_BY_FAMILY)}
    for artifact in sorted(
        (a for a in store.artifacts() if a.endpoint_family in ENTITY_BY_FAMILY),
        key=lambda a: (order[a.endpoint_family], a.request_fingerprint),
    ):
        family = artifact.endpoint_family
        entity = ENTITY_BY_FAMILY[family]
        if artifact.http_status != 200:
            raise SourceContractError(
                f"{family} artifact with HTTP {artifact.http_status} in a succeeded run"
            )
        envelope = parse_envelope(loads_source_json(store.read_body(artifact)), endpoint=family)
        builder.envelope_drift.update(f"{family}.{name}" for name in envelope.unknown_fields())
        context = None
        if family in CHILD_CONTEXT:
            context_key, field_name = CHILD_CONTEXT[family]
            context = (field_name, str(artifact.context[context_key]))
        origin = Origin(artifact.body_path, artifact.sha256, artifact.fetched_at)
        for raw in envelope.resultado:
            builder.record(
                entity,
                raw,
                origin,
                access_method="api",
                endpoint_family=family,
                request_fingerprint=artifact.request_fingerprint,
                context=context,
            )


def _transform_csv(data_root: Path, store: RawStore, builder: _Builder) -> None:
    for artifact in store.file_artifacts():
        dataset = DATASETS[artifact.dataset]
        entity = ENTITY_BY_DATASET[dataset.name]
        origin = Origin(artifact.body_path, artifact.sha256, artifact.imported_at)
        for row in iter_rows(dataset, data_root / artifact.body_path):
            if row.superseded:
                builder.outputs[entity].counters.rows_read += 1
                builder.outputs[entity].counters.rows_superseded += 1
                continue
            builder.record(
                entity,
                row.record,
                origin,
                access_method="csv",
                endpoint_family=artifact.endpoint_family,
                row_number=row.line,
                hash_source=row.raw,
                csv_only=row.csv_only,
                unknown_csv=row.unknown,
            )


def _write_outputs(data_root: Path, run_id: str, builder: _Builder) -> list[ArtifactRef]:
    base = bronze_dir(data_root)
    for old in base.glob(f"entity=*/part-{run_id}.parquet"):
        old.unlink()
    refs: list[ArtifactRef] = []
    for entity in ENTITIES:
        output = builder.outputs[entity]
        rows = [output.rows[key] for key in sorted(output.rows)]
        output.counters.rows_written = len(rows)
        if not rows:
            continue
        path = base / f"entity={entity}" / f"part-{run_id}.parquet"
        table = pa.Table.from_pylist(rows, schema=bronze_schema(entity))
        refs.append(
            ArtifactRef(
                path=path.relative_to(data_root).as_posix(),
                sha256=write_parquet(path, table),
                rows=table.num_rows,
                entity=entity,
            )
        )
    refs.append(write_quarantine(data_root, quarantine_path(data_root, run_id), builder.quarantine))
    return refs


def build_bronze(data_root: Path, run_id: str, *, wall_clock: WallClock = utc_now) -> RunManifest:
    """Transform the Raw of a succeeded Compras.gov.br run (API or CSV) into Bronze."""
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
        builder = _Builder(run_id, in_scope)
        store = RawStore(data_root, SOURCE, run_id)
        if (manifest.stream or "").startswith("csv_"):
            _transform_csv(data_root, store, builder)
        else:
            _transform_api(store, builder)
        artifacts = _write_outputs(data_root, run_id, builder)
    # Every failure (contract, malformed CSV, I/O...) is recorded before it propagates.
    except Exception as exc:
        manifest.bronze = StageResult(
            status=RunStatus.FAILED, started_at=started_at, finished_at=wall_clock()
        )
        manifest.error_summary = ErrorSummary(
            stage="bronze", category=type(exc).__name__, message=str(exc)[:500]
        )
        manifests.save(manifest)
        raise

    quarantine_ref = artifacts.pop()
    present = [e for e in ENTITIES if builder.outputs[e].counters.rows_read]
    manifest.bronze_artifacts = artifacts
    manifest.entities = {entity: builder.outputs[entity].counters for entity in present}
    manifest.quarantine = QuarantineSummary(
        rows=len(builder.quarantine),
        by_entity=dict(sorted(Counter(r["entity"] for r in builder.quarantine).items())),
        by_rule=dict(sorted(Counter(r["rule"] for r in builder.quarantine).items())),
        artifact=quarantine_ref,
    )
    drift: dict[str, dict[str, int]] = {
        entity: dict(sorted(builder.outputs[entity].drift.items())) for entity in present
    }
    drift["envelopes"] = dict(sorted(builder.envelope_drift.items()))
    drift.update({k: v for k, v in manifest.schema_drift.items() if k == "csv_header"})
    manifest.schema_drift = {name: fields for name, fields in drift.items() if fields}
    manifest.bronze = StageResult(
        status=RunStatus.SUCCEEDED, started_at=started_at, finished_at=wall_clock()
    )
    manifests.save(manifest)
    for entity in present:
        counters = builder.outputs[entity].counters
        logger.info(
            "comprasgov.bronze_entity",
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
