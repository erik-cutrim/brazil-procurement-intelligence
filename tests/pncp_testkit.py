"""Helpers shared by the PNCP tests: fake clock, settings, fixture copies and runners."""

import asyncio
import json
import random
import shutil
from datetime import UTC, date, datetime
from pathlib import Path
from typing import Any

from procurement_intel.ingestion.config import IngestionSettings
from procurement_intel.ingestion.fixtures import FixtureTransport
from procurement_intel.ingestion.pncp.pipeline import IngestRequest, run_ingest
from procurement_intel.ingestion.run import RunManifest, RunMode

FIXTURES = Path(__file__).parent / "fixtures" / "pncp"
SAMPLE = FIXTURES / "sample"
SAMPLE_DAY = date(2026, 9, 18)


class FakeClock:
    """Wall clock + monotonic clock + sleep that only advances virtual time (no real waiting)."""

    def __init__(self, start: datetime = datetime(2026, 9, 19, 12, 0, tzinfo=UTC)) -> None:
        self.now = start
        self.monotonic_now = 0.0
        self.sleeps: list[float] = []

    def wall(self) -> datetime:
        return self.now

    def monotonic(self) -> float:
        return self.monotonic_now

    async def sleep(self, seconds: float) -> None:
        self.sleeps.append(seconds)
        self.monotonic_now += seconds


def settings_for(data_root: Path, **overrides: Any) -> IngestionSettings:
    values: dict[str, Any] = {
        "data_root": data_root,
        "pncp_page_size": 10,
        "pncp_items_page_size": 2,
        "http_min_interval_seconds": 0,
    }
    values.update(overrides)
    return IngestionSettings(**values)


def request_for(run_id: str, mode: RunMode = RunMode.RANGE, **overrides: Any) -> IngestRequest:
    values: dict[str, Any] = {
        "run_id": run_id,
        "mode": mode,
        "date_from": SAMPLE_DAY,
        "date_to": SAMPLE_DAY,
    }
    values.update(overrides)
    return IngestRequest(**values)


def copy_fixtures(tmp_path: Path, name: str = "fixtures") -> Path:
    target = tmp_path / name
    shutil.copytree(SAMPLE, target)
    return target


def set_responses(
    fixtures: Path, path_suffix: str, params: dict[str, str], responses: list[dict[str, Any]]
) -> None:
    """Replace the responses of one route of a copied fixture directory."""
    routes_file = fixtures / "routes.json"
    spec = json.loads(routes_file.read_text(encoding="utf-8"))
    for route in spec["routes"]:
        if route["path"].endswith(path_suffix) and route["params"] == params:
            route["responses"] = responses
            break
    else:
        raise KeyError(f"no route {path_suffix} {params}")
    routes_file.write_text(json.dumps(spec, ensure_ascii=False, indent=2), encoding="utf-8")


def add_route(
    fixtures: Path, path: str, params: dict[str, str], responses: list[dict[str, Any]]
) -> None:
    routes_file = fixtures / "routes.json"
    spec = json.loads(routes_file.read_text(encoding="utf-8"))
    spec["routes"].append({"path": path, "params": params, "responses": responses})
    routes_file.write_text(json.dumps(spec, ensure_ascii=False, indent=2), encoding="utf-8")


def ingest(
    settings: IngestionSettings,
    request: IngestRequest,
    fixtures: Path = SAMPLE,
    clock: FakeClock | None = None,
) -> tuple[RunManifest, FixtureTransport]:
    clock = clock or FakeClock()
    transport = FixtureTransport(fixtures)
    manifest = asyncio.run(
        run_ingest(
            settings,
            request,
            transport=transport,
            sleep=clock.sleep,
            wall_clock=clock.wall,
            monotonic=clock.monotonic,
            rng=random.Random(0),  # noqa: S311
        )
    )
    return manifest, transport


def listing_params(modalidade: int, page: int) -> dict[str, str]:
    return {
        "dataInicial": "20260918",
        "dataFinal": "20260918",
        "tamanhoPagina": "10",
        "codigoModalidadeContratacao": str(modalidade),
        "pagina": str(page),
    }
