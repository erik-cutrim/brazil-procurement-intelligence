"""`procintel pipeline sample`: the whole PNCP pipeline offline, from committed synthetic fixtures.

Deterministic by construction: fixed run id, fixed clock, no real sleeps, seeded jitter and
a transport that can only answer from fixtures. Output goes to its own data root, never to
the production one, and a sample run never moves any watermark.
"""

import asyncio
import json
import random
import shutil
from dataclasses import dataclass
from datetime import UTC, date, datetime
from pathlib import Path

from procurement_intel.ingestion.config import IngestionSettings
from procurement_intel.ingestion.fixtures import FixtureTransport
from procurement_intel.ingestion.pncp.bronze import build_bronze
from procurement_intel.ingestion.pncp.pipeline import IngestRequest, run_ingest
from procurement_intel.ingestion.pncp.quality import Check, check_run
from procurement_intel.ingestion.run import RunManifest, RunMode

SAMPLE_RUN_ID = "sample"
SAMPLE_CLOCK = datetime(2026, 9, 19, 12, 0, tzinfo=UTC)
MARKER = ".procintel-sample"


@dataclass(frozen=True)
class SampleResult:
    manifest: RunManifest
    checks: list[Check]


class _FixedClock:
    def __init__(self, start: datetime) -> None:
        self.now = start
        self.monotonic_now = 0.0

    def wall(self) -> datetime:
        return self.now

    def monotonic(self) -> float:
        return self.monotonic_now

    async def sleep(self, seconds: float) -> None:
        self.monotonic_now += seconds


def _prepare_root(data_root: Path) -> None:
    """Start from an empty sample root; refuse to wipe a directory we did not create."""
    if data_root.exists() and any(data_root.iterdir()):
        if not (data_root / MARKER).exists():
            raise FileExistsError(f"{data_root} is not empty and is not a sample directory")
        shutil.rmtree(data_root)
    data_root.mkdir(parents=True, exist_ok=True)
    (data_root / MARKER).write_text("created by procintel pipeline sample\n", encoding="utf-8")


def run_sample(fixtures_dir: Path, data_root: Path) -> SampleResult:
    config = json.loads((fixtures_dir / "routes.json").read_text(encoding="utf-8"))["sample"]
    _prepare_root(data_root)
    settings = IngestionSettings(
        data_root=data_root,
        pncp_page_size=config["page_size"],
        pncp_items_page_size=config["items_page_size"],
        http_min_interval_seconds=0,
    )
    clock = _FixedClock(SAMPLE_CLOCK)
    request = IngestRequest(
        run_id=SAMPLE_RUN_ID,
        mode=RunMode.SAMPLE,
        date_from=date.fromisoformat(config["date_from"]),
        date_to=date.fromisoformat(config["date_to"]),
    )
    manifest = asyncio.run(
        run_ingest(
            settings,
            request,
            transport=FixtureTransport(fixtures_dir),
            sleep=clock.sleep,
            wall_clock=clock.wall,
            monotonic=clock.monotonic,
            rng=random.Random(0),  # noqa: S311
        )
    )
    if manifest.status.value == "succeeded":
        manifest = build_bronze(data_root, SAMPLE_RUN_ID, wall_clock=clock.wall)
    return SampleResult(manifest=manifest, checks=check_run(data_root, SAMPLE_RUN_ID))
