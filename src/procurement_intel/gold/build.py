"""`procintel gold build`: one promoted Silver run -> dbt on DuckDB -> Gold Parquet marts.

Layout (under DATA_ROOT)::

    gold/_staging/run_id=<id>/<model>.parquet   # written by dbt (external materializations)
    gold/run_id=<id>/<model>.parquet            # promoted only if every model and test passed
    gold/_rejected/run_id=<id>/                 # kept for diagnosis otherwise
    quality/gold/run_id=<id>/run_results.json   # dbt's record of every model and test
    manifests/gold/runs/<id>.json

``dbt build`` runs models and data tests in dependency order, so a failing test stops its
downstream models; the run is then rejected as a whole. Nothing partial is ever promoted.
"""

import json
import logging
import os
import shutil
import time
from collections.abc import Iterator
from contextlib import contextmanager
from datetime import datetime
from pathlib import Path
from typing import Any, Literal

import pyarrow.parquet as pq
from pydantic import BaseModel, ConfigDict, Field

from procurement_intel.gold import GOLD_VERSION
from procurement_intel.ingestion.files import atomic_write_json, sha256_file
from procurement_intel.ingestion.http import WallClock, utc_now
from procurement_intel.ingestion.run import ErrorSummary, RunStatus, validate_run_id
from procurement_intel.silver.build import load_manifest as load_silver

logger = logging.getLogger(__name__)

# The dbt project of this repository; GOLD_PROJECT_DIR points elsewhere (e.g. in the pipeline
# image, where the package is installed rather than run from the source tree).
DEFAULT_PROJECT = Path(
    os.environ.get("GOLD_PROJECT_DIR", Path(__file__).resolve().parents[3] / "transform" / "gold")
)


class GoldOutput(BaseModel):
    model_config = ConfigDict(extra="forbid")

    path: str
    rows: int
    sha256: str


class DbtSummary(BaseModel):
    model_config = ConfigDict(extra="forbid")

    models: int = 0
    tests: int = 0
    failed: list[str] = Field(default_factory=list)
    skipped: list[str] = Field(default_factory=list)


class GoldManifest(BaseModel):
    """Persistent record of one Gold build (format version 1)."""

    model_config = ConfigDict(extra="forbid")

    format_version: Literal[1] = 1
    gold_run_id: str
    silver_run_id: str
    kind: Literal["production", "sample"]
    gold_version: str = GOLD_VERSION
    status: RunStatus
    started_at: datetime
    finished_at: datetime | None = None
    seconds: float | None = None
    location: str | None = None
    outputs: dict[str, GoldOutput] = Field(default_factory=dict)
    dbt: DbtSummary = Field(default_factory=DbtSummary)
    error_summary: ErrorSummary | None = None


def gold_root(data_root: Path) -> Path:
    return data_root / "gold"


def manifest_path(data_root: Path, run_id: str) -> Path:
    return data_root / "manifests" / "gold" / "runs" / f"{run_id}.json"


def load_gold(data_root: Path, run_id: str) -> GoldManifest | None:
    path = manifest_path(data_root, validate_run_id(run_id))
    return GoldManifest.model_validate_json(path.read_bytes()) if path.exists() else None


def _save(data_root: Path, manifest: GoldManifest) -> None:
    atomic_write_json(
        manifest_path(data_root, manifest.gold_run_id), manifest.model_dump(mode="json")
    )


@contextmanager
def _environment(values: dict[str, str]) -> Iterator[None]:
    previous = {key: os.environ.get(key) for key in values}
    os.environ.update(values)
    try:
        yield
    finally:
        for key, value in previous.items():
            if value is None:
                os.environ.pop(key, None)
            else:
                os.environ[key] = value


def _summarize(run_results: dict[str, Any]) -> DbtSummary:
    summary = DbtSummary()
    for result in run_results.get("results", []):
        unique_id: str = result.get("unique_id", "")
        status = result.get("status")
        if unique_id.startswith("model."):
            summary.models += 1
        elif unique_id.startswith("test."):
            summary.tests += 1
        if status in {"error", "fail", "runtime error"}:
            summary.failed.append(unique_id)
        elif status == "skipped":
            summary.skipped.append(unique_id)
    return summary


def normalise_empty_mart(path: Path) -> bool:
    """dbt-duckdb writes an empty external model as one row of nulls (to keep the column
    names); rewrite such a file as a real zero-row Parquet with the same schema. Returns
    whether the file was rewritten."""
    parquet = pq.ParquetFile(path)
    if parquet.metadata.num_rows != 1:
        return False
    table = parquet.read()
    if any(column.null_count != 1 for column in table.columns):
        return False
    pq.write_table(table.schema.empty_table(), path, compression="zstd")
    return True


def run_dbt(
    project: Path, *, silver_path: Path, output: Path, work: Path
) -> tuple[bool, dict[str, Any]]:
    """``dbt build`` in-process; returns (success, run_results)."""
    from dbt.cli.main import dbtRunner  # imported lazily: dbt is the ``gold`` extra

    # dbt resolves relative paths against the project directory: pass absolute ones only.
    output, work = output.resolve(), work.resolve()
    output.mkdir(parents=True, exist_ok=True)
    work.mkdir(parents=True, exist_ok=True)
    env = {
        "SILVER_RUN_PATH": str(silver_path.resolve()),
        "GOLD_OUTPUT_PATH": str(output),
        "GOLD_DUCKDB_PATH": str(work / "gold.duckdb"),
        "DBT_SEND_ANONYMOUS_USAGE_STATS": "false",
        "DO_NOT_TRACK": "1",
    }
    target = work / "target"
    args = [
        "build",
        "--project-dir",
        str(project),
        "--profiles-dir",
        str(project),
        "--target-path",
        str(target),
        "--log-path",
        str(work / "logs"),
        "--no-use-colors",
        # stdout carries procintel's JSON summary: dbt prints errors only, and keeps no log
        # file (every model and test result is in run_results.json).
        "--quiet",
        "--log-level-file",
        "none",
    ]
    with _environment(env):
        result = dbtRunner().invoke(args)
    results_file = target / "run_results.json"
    run_results: dict[str, Any] = (
        json.loads(results_file.read_text(encoding="utf-8")) if results_file.exists() else {}
    )
    return bool(result.success), run_results


def build_gold_run(
    data_root: Path,
    *,
    run_id: str,
    silver_run_id: str,
    project: Path = DEFAULT_PROJECT,
    wall_clock: WallClock = utc_now,
) -> GoldManifest:
    """Build, test and (only if everything passed) promote one Gold run."""
    validate_run_id(run_id)
    final_dir = gold_root(data_root) / f"run_id={run_id}"
    staging_dir = gold_root(data_root) / "_staging" / f"run_id={run_id}"
    rejected_dir = gold_root(data_root) / "_rejected" / f"run_id={run_id}"
    work = data_root / "tmp" / "gold" / run_id
    if final_dir.exists():
        raise FileExistsError(f"Gold run {run_id} was already promoted (immutable)")
    silver = load_silver(data_root, silver_run_id)
    if silver is None or silver.status is not RunStatus.SUCCEEDED or silver.location is None:
        raise ValueError(f"Silver run {silver_run_id} is not a promoted, succeeded run")
    for stale in (staging_dir, rejected_dir, work):
        shutil.rmtree(stale, ignore_errors=True)

    started = time.monotonic()
    manifest = GoldManifest(
        gold_run_id=run_id,
        silver_run_id=silver_run_id,
        kind=silver.kind,
        status=RunStatus.RUNNING,
        started_at=wall_clock(),
    )
    _save(data_root, manifest)
    try:
        success, run_results = run_dbt(
            project, silver_path=data_root / silver.location, output=staging_dir, work=work
        )
    except Exception as exc:  # noqa: BLE001 - any dbt crash is recorded, nothing promoted
        success, run_results = False, {}
        manifest.error_summary = ErrorSummary(
            stage="gold_build", category="dbt_error", message=f"{type(exc).__name__}: {exc}"
        )
    manifest.dbt = _summarize(run_results)
    if run_results:
        atomic_write_json(
            data_root / "quality" / "gold" / f"run_id={run_id}" / "run_results.json", run_results
        )
    if success and not manifest.dbt.failed:
        location = final_dir
        manifest.status = RunStatus.SUCCEEDED
    else:
        location = rejected_dir
        manifest.status = RunStatus.FAILED
        if manifest.error_summary is None:
            manifest.error_summary = ErrorSummary(
                stage="gold_build",
                category="dbt_failed",
                message=", ".join(manifest.dbt.failed) or "dbt build did not succeed",
            )
    if staging_dir.exists():
        for mart in staging_dir.glob("*.parquet"):
            if normalise_empty_mart(mart):
                logger.info("gold.empty_mart", extra={"gold_run_id": run_id, "mart": mart.stem})
        location.parent.mkdir(parents=True, exist_ok=True)
        staging_dir.rename(location)
        manifest.location = location.relative_to(data_root).as_posix()
        manifest.outputs = {
            path.stem: GoldOutput(
                path=path.relative_to(data_root).as_posix(),
                rows=pq.ParquetFile(path).metadata.num_rows,
                sha256=sha256_file(path),
            )
            for path in sorted(location.glob("*.parquet"))
        }
    shutil.rmtree(work, ignore_errors=True)
    manifest.finished_at = wall_clock()
    manifest.seconds = round(time.monotonic() - started, 3)
    _save(data_root, manifest)
    logger.info(
        "gold.build_finished",
        extra={"gold_run_id": run_id, "status": manifest.status.value, **manifest.dbt.model_dump()},
    )
    return manifest
