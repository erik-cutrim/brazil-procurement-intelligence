"""`procintel refresh`: the daily batch, from the sources to a new publication.

Steps, in order (each one is the same CLI command an operator would run):

1. PNCP and Compras.gov.br: incremental ingestion from each watermark (``--from`` only to
   bootstrap a source that has none), Bronze and the per-run quality check;
2. CNPJ: the latest release (files already downloaded are reused by ETag), then a scan for
   every CNPJ the eligible procurement runs reference;
3. Silver from every eligible run plus that scan, Gold, the embeddings of the configured
   model, and the publication.

A step that fails stops the refresh: nothing after it runs and the live publication stays
as it was. A source with nothing new (its window is already covered) is skipped, not a
failure. One refresh at a time per DATA_ROOT (an exclusive lock file).
"""

import json
import logging
import os
import time
from collections.abc import Callable, Generator, Sequence
from contextlib import contextmanager
from dataclasses import dataclass, field
from datetime import date, datetime
from pathlib import Path
from typing import Any, Literal

from procurement_intel.ingestion.files import atomic_write_json
from procurement_intel.ingestion.http import WallClock, utc_now
from procurement_intel.ingestion.run import ManifestStore
from procurement_intel.ingestion.state import StateStore

logger = logging.getLogger(__name__)

type Runner = Callable[[Sequence[str]], int]


class RefreshLockedError(Exception):
    """Another refresh holds the lock for this DATA_ROOT."""


@dataclass
class StepResult:
    name: str
    argv: list[str]
    exit_code: int | None
    seconds: float
    skipped: str | None = None


@dataclass
class RefreshOptions:
    bootstrap_from: date  # first publication day for a source without a watermark
    embedding_model: str | None = "e5-small"
    vector_index: Literal["exact", "hnsw"] = "exact"
    pncp_max_requests: int = 60_000
    compras_max_requests: int = 30_000
    sources: tuple[str, ...] = ("pncp", "comprasgov")


@dataclass
class RefreshReport:
    refresh_id: str
    started_at: datetime
    status: Literal["succeeded", "failed"] = "failed"
    finished_at: datetime | None = None
    steps: list[StepResult] = field(default_factory=list)
    runs: dict[str, str] = field(default_factory=dict)

    def as_dict(self) -> dict[str, Any]:
        return {
            "refresh_id": self.refresh_id,
            "status": self.status,
            "started_at": self.started_at.isoformat(),
            "finished_at": self.finished_at.isoformat() if self.finished_at else None,
            "runs": self.runs,
            "steps": [step.__dict__ for step in self.steps],
        }


@contextmanager
def refresh_lock(data_root: Path) -> Generator[None]:
    path = data_root / "locks" / "refresh.lock"
    path.parent.mkdir(parents=True, exist_ok=True)
    try:
        fd = os.open(path, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600)
    except FileExistsError:
        raise RefreshLockedError(
            f"{path} exists: another refresh is running (or crashed; remove the file after "
            "checking that no procintel process is alive)"
        ) from None
    try:
        os.write(fd, f"{os.getpid()}\n".encode())
        os.close(fd)
        yield
    finally:
        path.unlink(missing_ok=True)


def _latest_release(data_root: Path) -> str | None:
    directory = data_root / "manifests" / "source=cnpj" / "releases"
    releases = []
    for path in directory.glob("*.json") if directory.exists() else []:
        if json.loads(path.read_text(encoding="utf-8")).get("status") == "succeeded":
            releases.append(path.stem)
    return max(releases) if releases else None


def run_refresh(
    data_root: Path,
    options: RefreshOptions,
    runner: Runner,
    *,
    wall_clock: WallClock = utc_now,
) -> RefreshReport:
    """Run every step through ``runner`` (``cli.main`` in production)."""
    stamp = wall_clock().strftime("%Y%m%dT%H%M%SZ")
    report = RefreshReport(refresh_id=f"refresh-{stamp}", started_at=wall_clock())

    def step(name: str, argv: list[str], *, skipped: str | None = None) -> bool:
        if skipped:
            report.steps.append(StepResult(name, argv, None, 0.0, skipped))
            return True
        started = time.monotonic()
        logger.info("refresh.step_started", extra={"step": name})
        code = runner(argv)
        report.steps.append(StepResult(name, argv, code, round(time.monotonic() - started, 3)))
        logger.info("refresh.step_finished", extra={"step": name, "exit_code": code})
        return code == 0

    def finish() -> RefreshReport:
        report.finished_at = wall_clock()
        atomic_write_json(
            data_root / "manifests" / "refresh" / f"{report.refresh_id}.json", report.as_dict()
        )
        return report

    with refresh_lock(data_root):
        for source, cli_source, budget in (
            ("pncp", "pncp", options.pncp_max_requests),
            ("comprasgov", "compras", options.compras_max_requests),
        ):
            if source not in options.sources:
                continue
            run_id = f"{source}-{stamp}"
            store = ManifestStore(data_root, source)
            argv = ["ingest", cli_source, "--incremental", "--run-id", run_id]
            argv += ["--max-requests", str(budget)]
            if not StateStore(data_root, source).watermark_path.exists():
                argv += ["--from", options.bootstrap_from.isoformat()]
            if not step(f"{source} ingest", argv):
                return finish()
            if not store.path(run_id).exists():  # window already covered: nothing to ingest
                step(f"{source} bronze", [], skipped="nothing new to ingest")
                continue
            quality = ["quality", "check", "--run-id", run_id, "--source", source]
            if not (
                step(f"{source} bronze", ["bronze", cli_source, "--run-id", run_id])
                and step(f"{source} quality", quality)
            ):
                return finish()
            report.runs[source] = run_id

        if not step("cnpj release", ["ingest", "cnpj"]):
            return finish()
        release = _latest_release(data_root)
        if release is None:
            step("cnpj scan", [], skipped="no downloaded release")
            return finish()
        scan_id = f"cnpj-{stamp}"
        if not step("cnpj scan", ["bronze", "cnpj", "--release", release, "--scan-id", scan_id]):
            return finish()
        report.runs["cnpj"] = scan_id

        silver_id, gold_id = f"silver-{stamp}", f"gold-{stamp}"
        silver = [
            "silver",
            "build",
            "--all-eligible",
            "--run-id",
            silver_id,
            "--cnpj-scan",
            scan_id,
        ]
        if not step("silver", silver):
            return finish()
        report.runs["silver"] = silver_id
        if not step("gold", ["gold", "build", "--silver-run", silver_id, "--run-id", gold_id]):
            return finish()
        report.runs["gold"] = gold_id
        publish = ["publish", "--gold-run", gold_id, "--vector-index", options.vector_index]
        if options.embedding_model:
            if not step(
                "embed", ["embed", "--gold-run", gold_id, "--model", options.embedding_model]
            ):
                return finish()
            publish += ["--embedding-model", options.embedding_model]
        if not step("publish", publish):
            return finish()
        report.status = "succeeded"
        return finish()
