"""`procintel silver build`: Bronze inputs -> Spark -> Silver staging -> gates -> promotion.

Layout (under DATA_ROOT)::

    silver/_staging/run_id=<id>/entity=<entity>/      # written by Spark, never read as Silver
    silver/run_id=<id>/entity=<entity>/               # promoted only when every gate passes
    silver/_rejected/run_id=<id>/entity=<entity>/     # kept for diagnosis when a gate fails
    quality/silver/run_id=<id>/report.json            # always written
    quality/silver/run_id=<id>/diagnostics/           # conflicts and fills (Parquet)
    manifests/silver/runs/<id>.json                   # always written

A Silver run is immutable once promoted. There is no "current" Silver dataset: publishing to
the serving database is a later stage.
"""

import json
import logging
import shutil
import time
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from typing import Any, Literal

import pyarrow as pa
from pydantic import BaseModel, ConfigDict, Field

from procurement_intel.ingestion.cnpj import SOURCE as CNPJ
from procurement_intel.ingestion.cnpj.bronze import ScanManifest, load_scan
from procurement_intel.ingestion.cnpj.bronze import bronze_schema as cnpj_schema
from procurement_intel.ingestion.cnpj.layout import DATASETS as CNPJ_DATASETS
from procurement_intel.ingestion.comprasgov import SOURCE as COMPRASGOV
from procurement_intel.ingestion.comprasgov.bronze import ENTITIES as COMPRAS_ENTITIES
from procurement_intel.ingestion.comprasgov.bronze import bronze_schema as compras_schema
from procurement_intel.ingestion.files import atomic_write_json
from procurement_intel.ingestion.http import WallClock, utc_now
from procurement_intel.ingestion.pncp import SOURCE as PNCP
from procurement_intel.ingestion.pncp.bronze import ENTITIES as PNCP_ENTITIES
from procurement_intel.ingestion.pncp.bronze import bronze_schema as pncp_schema
from procurement_intel.ingestion.run import ErrorSummary, RunStatus, validate_run_id
from procurement_intel.silver import ID_SCHEME, SCHEMA_VERSION
from procurement_intel.silver.inputs import (
    CATALOG_STREAMS,
    IneligibleInputError,
    InputRun,
    resolve_inputs,
)

logger = logging.getLogger(__name__)

BRONZE_SCHEMAS = {
    **{(PNCP, entity): pncp_schema(entity) for entity in PNCP_ENTITIES},
    **{(COMPRASGOV, entity): compras_schema(entity) for entity in COMPRAS_ENTITIES},
    **{(CNPJ, dataset.entity): cnpj_schema(dataset) for dataset in CNPJ_DATASETS},
}


class SilverOutput(BaseModel):
    model_config = ConfigDict(extra="forbid")

    path: str
    rows: int
    logical_digest: str


class SilverManifest(BaseModel):
    """Persistent record of one Silver build (format version 1)."""

    model_config = ConfigDict(extra="forbid")

    format_version: Literal[1] = 1
    silver_run_id: str
    kind: Literal["production", "sample"]
    status: RunStatus
    schema_version: str = SCHEMA_VERSION
    id_scheme: str = ID_SCHEME
    started_at: datetime
    finished_at: datetime | None = None
    inputs: list[dict[str, Any]] = Field(default_factory=list)
    outputs: dict[str, SilverOutput] = Field(default_factory=dict)
    report: str | None = None
    location: str | None = None
    gates_failed: list[str] = Field(default_factory=list)
    error_summary: ErrorSummary | None = None


@dataclass(frozen=True)
class SilverRequest:
    run_id: str
    inputs: Sequence[tuple[str, str]]
    sample: bool = False
    cnpj_scan: str | None = None  # registry scan joined into company/establishment


def silver_root(data_root: Path) -> Path:
    return data_root / "silver"


def manifest_path(data_root: Path, run_id: str) -> Path:
    return data_root / "manifests" / "silver" / "runs" / f"{run_id}.json"


def report_path(data_root: Path, run_id: str) -> Path:
    return data_root / "quality" / "silver" / f"run_id={run_id}" / "report.json"


def diagnostics_dir(data_root: Path, run_id: str) -> Path:
    return report_path(data_root, run_id).parent / "diagnostics"


def load_manifest(data_root: Path, run_id: str) -> SilverManifest | None:
    path = manifest_path(data_root, validate_run_id(run_id))
    if not path.exists():
        return None
    return SilverManifest.model_validate_json(path.read_bytes())


def spark_ddl(schema: pa.Schema) -> str:
    def spark_type(dtype: pa.DataType) -> str:
        if pa.types.is_string(dtype):
            return "string"
        if pa.types.is_int64(dtype):
            return "bigint"
        if pa.types.is_boolean(dtype):
            return "boolean"
        if pa.types.is_decimal(dtype):
            return f"decimal({dtype.precision},{dtype.scale})"
        if pa.types.is_date32(dtype):
            return "date"
        if pa.types.is_timestamp(dtype):
            return "timestamp" if dtype.tz else "timestamp_ntz"
        raise TypeError(f"no Spark type for {dtype}")

    return ", ".join(f"`{field.name}` {spark_type(field.type)}" for field in schema)


def _input_record(run: InputRun) -> dict[str, Any]:
    return {
        "source": run.source,
        "run_id": run.run_id,
        "stream": run.stream,
        "mode": run.mode,
        "scope": run.scope,
        "raw_digest": run.raw_digest,
        "quarantine_rows": run.quarantine_rows,
        "bronze_files": {
            entity: [{"path": p, "sha256": s} for p, s in files]
            for entity, files in sorted(run.bronze.items())
        },
    }


def _registry_input(data_root: Path, scan_id: str | None, *, sample: bool) -> ScanManifest | None:
    """The CNPJ scan this build reads, vetted like any input (no partial or mixed use)."""
    if scan_id is None:
        return None
    scan = load_scan(data_root, scan_id)
    if scan is None:
        raise IneligibleInputError(f"cnpj:{scan_id}: no manifest")
    problems = []
    if scan.status is not RunStatus.SUCCEEDED:
        problems.append(f"scan is {scan.status.value}")
    if (scan.mode == "sample") != sample:
        problems.append(
            f"a {scan.mode} scan cannot feed a {'sample' if sample else 'production'} build"
        )
    if problems:
        raise IneligibleInputError(f"cnpj:{scan_id}: {'; '.join(problems)}")
    return scan


def _registry_record(scan: ScanManifest) -> dict[str, Any]:
    return {
        "source": CNPJ,
        "run_id": scan.scan_id,
        "stream": "registry",
        "mode": scan.mode,
        "scope": "referenced_cnpjs",
        "release": scan.release,
        "scope_digest": scan.scope_digest,
        "coverage": scan.coverage.model_dump() if scan.coverage else None,
        "quarantine_rows": scan.quarantine_rows,
        "bronze_files": {
            entity: [{"path": p, "sha256": h} for p, h in sorted(output.files.items())]
            for entity, output in sorted(scan.outputs.items())
        },
    }


def _catalog_complete(runs: Sequence[InputRun], *, sample: bool) -> dict[str, bool]:
    """A kind is declared complete only by a production, full-scope snapshot."""
    complete = {}
    for kind, stream in zip(("material", "service"), CATALOG_STREAMS, strict=True):
        complete[kind] = not sample and any(
            r.stream == stream and r.scope == "full" and r.mode != "sample" for r in runs
        )
    return complete


def build_silver_run(
    data_root: Path, request: SilverRequest, *, wall_clock: WallClock = utc_now
) -> SilverManifest:
    """Build, check and (only if every gate passes) promote one Silver run."""
    run_id = validate_run_id(request.run_id)
    kind: Literal["production", "sample"] = "sample" if request.sample else "production"
    final_dir = silver_root(data_root) / f"run_id={run_id}"
    staging_dir = silver_root(data_root) / "_staging" / f"run_id={run_id}"
    rejected_dir = silver_root(data_root) / "_rejected" / f"run_id={run_id}"
    if final_dir.exists():
        raise FileExistsError(f"Silver run {run_id} was already promoted (immutable)")
    for stale in (staging_dir, rejected_dir):
        if stale.exists():
            shutil.rmtree(stale)

    started_at = wall_clock()
    started = time.monotonic()
    manifest = SilverManifest(
        silver_run_id=run_id, kind=kind, status=RunStatus.RUNNING, started_at=started_at
    )
    atomic_write_json(manifest_path(data_root, run_id), manifest.model_dump(mode="json"))
    report: dict[str, Any] = {
        "silver_run_id": run_id,
        "kind": kind,
        "schema_version": SCHEMA_VERSION,
        "id_scheme": ID_SCHEME,
        "started_at": started_at.isoformat(),
    }
    try:
        runs = resolve_inputs(data_root, request.inputs, sample=request.sample)
        registry = _registry_input(data_root, request.cnpj_scan, sample=request.sample)
    except IneligibleInputError as exc:
        return _finish_failed(
            data_root, manifest, report, "inputs_eligible", str(exc), wall_clock=wall_clock
        )
    manifest.inputs = [_input_record(run) for run in runs]
    if registry is not None:
        manifest.inputs.append(_registry_record(registry))
    report["inputs"] = manifest.inputs

    # Spark is imported here so that the ingestion CLI never needs a JVM.
    from pyspark.sql import DataFrame

    from procurement_intel.silver.quality import Gate, evaluate, logical_digest
    from procurement_intel.silver.spark import spark_session
    from procurement_intel.silver.transform import build_silver

    work_dir = data_root / "tmp" / "spark" / run_id
    timings: dict[str, int] = {}
    mark = time.monotonic()

    def lap(name: str) -> None:
        nonlocal mark
        now = time.monotonic()
        timings[name] = round((now - mark) * 1000)
        mark = now

    try:
        with spark_session(work_dir) as spark:
            lap("spark_start")
            report["spark_version"] = spark.version
            bronze: dict[tuple[str, str], DataFrame] = {}
            for (source, entity), schema in BRONZE_SCHEMAS.items():
                ddl = spark_ddl(schema)
                if source == CNPJ:
                    output = registry.outputs.get(entity) if registry else None
                    paths = [str(data_root / p) for p in sorted(output.files)] if output else []
                else:
                    paths = [
                        str(data_root / path)
                        for run in runs
                        if run.source == source
                        for path, _ in run.bronze.get(entity, [])
                    ]
                bronze[(source, entity)] = (
                    spark.read.schema(ddl).parquet(*paths)
                    if paths
                    else spark.createDataFrame([], ddl)
                )
            frames = build_silver(bronze)
            for entity, df in frames.entities.items():
                df.write.mode("errorifexists").parquet(str(staging_dir / f"entity={entity}"))
            # Diagnostics are materialized next to the report (they are not Silver entities).
            diagnostics = diagnostics_dir(data_root, run_id)
            if diagnostics.exists():
                shutil.rmtree(diagnostics)
            for name, df in (
                ("identity_conflicts", frames.identity_conflicts),
                ("value_conflicts", frames.value_conflicts),
                ("complementary_fills", frames.fills),
            ):
                df.coalesce(1).write.parquet(str(diagnostics / name))
            lap("transform_and_stage")
            staged = {
                entity: spark.read.parquet(str(staging_dir / f"entity={entity}")).cache()
                for entity in frames.entities
            }
            gates, metrics = evaluate(
                staged,
                identity_conflicts=spark.read.parquet(str(diagnostics / "identity_conflicts")),
                value_conflicts=spark.read.parquet(str(diagnostics / "value_conflicts")),
                fills=spark.read.parquet(str(diagnostics / "complementary_fills")),
                catalog_complete=_catalog_complete(runs, sample=request.sample),
            )
            lap("quality_gates")
            digests = {entity: logical_digest(entity, df) for entity, df in staged.items()}
            rows = metrics["row_counts"]
            lap("logical_digests")
    # Any build error is recorded (manifest + report) and nothing is promoted.
    except Exception as exc:  # noqa: BLE001
        if staging_dir.exists():
            staging_dir.rename(_ensure_parent(rejected_dir))
        report["timings_ms"] = timings
        return _finish_failed(
            data_root,
            manifest,
            report,
            "build_completed",
            f"{type(exc).__name__}: {exc}",
            wall_clock=wall_clock,
            stage="silver_build",
            category="build_error",
        )
    finally:
        shutil.rmtree(work_dir, ignore_errors=True)

    registry_note = f" + cnpj:{registry.scan_id}" if registry else " (no CNPJ registry scan)"
    gates.insert(
        0, Gate("inputs_eligible", True, f"{len(runs)} eligible input runs{registry_note}")
    )
    quarantine = {run.label: run.quarantine_rows for run in runs}
    failed = [g.name for g in gates if not g.passed and g.severity == "gate"]
    report.update(metrics)
    report["quarantine_counts"] = {"by_input": quarantine, "total": sum(quarantine.values())}
    report["logical_digests"] = digests
    report["gates"] = [g.as_dict() for g in gates]
    report["gates_failed"] = failed
    manifest.gates_failed = failed
    if failed:
        location = rejected_dir
        manifest.status = RunStatus.FAILED
        manifest.error_summary = ErrorSummary(
            stage="silver_quality", category="gate_failed", message=", ".join(failed)
        )
    else:
        location = final_dir
        manifest.status = RunStatus.SUCCEEDED
    manifest.location = location.relative_to(data_root).as_posix()
    manifest.outputs = {
        entity: SilverOutput(
            path=(location / f"entity={entity}").relative_to(data_root).as_posix(),
            rows=rows[entity],
            logical_digest=digests[entity],
        )
        for entity in sorted(digests)
    }
    finished_at = wall_clock()
    report["status"] = manifest.status.value
    report["location"] = manifest.location
    report["finished_at"] = finished_at.isoformat()
    report["duration_ms"] = round((time.monotonic() - started) * 1000)
    report["timings_ms"] = timings
    manifest.finished_at = finished_at
    # The report is written before the data moves, so a promoted run always has one; the
    # manifest is written last and only then records where the data is.
    manifest.report = _write_report(data_root, run_id, report)
    try:
        staging_dir.rename(_ensure_parent(location))
    except OSError as exc:
        report["location"] = manifest.location = None
        manifest.outputs = {}
        return _finish_failed(
            data_root,
            manifest,
            report,
            "promotion",
            f"{type(exc).__name__}: {exc}",
            wall_clock=wall_clock,
            stage="silver_promotion",
            category="promotion_error",
        )
    _remove_if_empty(staging_dir.parent)
    atomic_write_json(manifest_path(data_root, run_id), manifest.model_dump(mode="json"))
    logger.log(
        logging.INFO if not failed else logging.ERROR,
        "silver.build_finished",
        extra={
            "run_id": run_id,
            "stage": "silver",
            "status": manifest.status.value,
            "kind": kind,
            "inputs": [run.label for run in runs],
            "gates_failed": failed,
            "rows": rows,
            "duration_ms": report["duration_ms"],
        },
    )
    return manifest


def _remove_if_empty(directory: Path) -> None:
    if directory.exists() and not any(directory.iterdir()):
        directory.rmdir()


def _ensure_parent(path: Path) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    return path


def _write_report(data_root: Path, run_id: str, report: dict[str, Any]) -> str:
    path = report_path(data_root, run_id)
    atomic_write_json(path, json.loads(json.dumps(report, default=str)))
    return path.relative_to(data_root).as_posix()


def _finish_failed(
    data_root: Path,
    manifest: SilverManifest,
    report: dict[str, Any],
    gate: str,
    message: str,
    *,
    wall_clock: WallClock,
    stage: str = "silver_inputs",
    category: str = "ineligible_input",
) -> SilverManifest:
    finished_at = wall_clock()
    manifest.status = RunStatus.FAILED
    manifest.gates_failed = [gate]
    manifest.error_summary = ErrorSummary(stage=stage, category=category, message=message[:500])
    manifest.finished_at = finished_at
    report.update(
        status="failed",
        gates=[{"name": gate, "passed": False, "severity": "gate", "detail": message}],
        gates_failed=[gate],
        finished_at=finished_at.isoformat(),
    )
    manifest.report = _write_report(data_root, manifest.silver_run_id, report)
    atomic_write_json(
        manifest_path(data_root, manifest.silver_run_id), manifest.model_dump(mode="json")
    )
    logger.error(
        "silver.build_failed",
        extra={
            "run_id": manifest.silver_run_id,
            "stage": stage,
            "error_category": category,
            "error": message[:500],
        },
    )
    return manifest
