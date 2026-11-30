"""`procintel pipeline sample`: the whole implemented pipeline, offline, from committed
synthetic fixtures.

    PNCP fixtures            -> PNCP Raw -> Bronze -> checks
    Compras.gov.br fixtures  -> Raw (API: Lei 14.133, legacy, CATMAT, CATSER; CSV imports)
                             -> Bronze -> checks
    all sample runs          -> Spark canonical Silver -> quality gates -> report

Deterministic by construction: fixed run ids, a fixed clock, no real sleeps, seeded jitter,
a transport that can only answer from fixtures, and a data root of its own. Every run is
recorded with mode ``sample``: it never moves a watermark and can never feed a production
Silver build.
"""

import asyncio
import random
from dataclasses import dataclass
from datetime import date
from pathlib import Path

from procurement_intel.gold.build import GoldManifest, build_gold_run
from procurement_intel.ingestion.cnpj.bronze import ScanManifest, build_scan
from procurement_intel.ingestion.cnpj.sample import SAMPLE_RELEASE, stage_sample_release
from procurement_intel.ingestion.cnpj.scope import referenced_cnpjs
from procurement_intel.ingestion.comprasgov import SOURCE as COMPRASGOV
from procurement_intel.ingestion.comprasgov.bronze import build_bronze as build_compras_bronze
from procurement_intel.ingestion.comprasgov.csv_import import CsvImportRequest, import_csv
from procurement_intel.ingestion.comprasgov.pipeline import (
    CatalogRequest,
    LegacyRequest,
    ModernRequest,
    run_catalog_ingest,
    run_legacy_ingest,
    run_modern_ingest,
)
from procurement_intel.ingestion.comprasgov.quality import check_run as check_compras
from procurement_intel.ingestion.config import IngestionSettings
from procurement_intel.ingestion.fixtures import FixtureTransport
from procurement_intel.ingestion.pncp import SOURCE as PNCP
from procurement_intel.ingestion.pncp.sample import SAMPLE_CLOCK, SAMPLE_RUN_ID, run_sample
from procurement_intel.ingestion.quality import Check
from procurement_intel.ingestion.run import RunManifest, RunMode, RunStatus
from procurement_intel.silver.build import SilverManifest, SilverRequest, build_silver_run

CSV_FILES = {
    "contratacoes": "comprasGOV-diario-VW_FT_PNCP_COMPRA-sample.csv",
    "itens": "comprasGOV-diario-VW_FT_PNCP_COMPRA_ITEM-sample.csv",
    "resultados": "comprasGOV-diario-VW_DM_PNCP_ITEM_RESULTADO-sample.csv",
}


@dataclass(frozen=True)
class SampleRun:
    source: str
    manifest: RunManifest
    checks: list[Check]

    @property
    def ok(self) -> bool:
        return self.manifest.status is RunStatus.SUCCEEDED and all(c.ok for c in self.checks)


@dataclass(frozen=True)
class FullSampleResult:
    runs: list[SampleRun]
    silver: SilverManifest | None
    cnpj_scan: ScanManifest | None = None
    gold: GoldManifest | None = None

    @property
    def ok(self) -> bool:
        return (
            all(run.ok for run in self.runs)
            and self.gold is not None
            and self.gold.status is RunStatus.SUCCEEDED
            and self.cnpj_scan is not None
            and self.cnpj_scan.status is RunStatus.SUCCEEDED
            and self.silver is not None
            and self.silver.status is RunStatus.SUCCEEDED
        )


class _Clock:
    def __init__(self) -> None:
        self.monotonic_now = 0.0

    @staticmethod
    def wall() -> object:
        return SAMPLE_CLOCK

    def monotonic(self) -> float:
        return self.monotonic_now

    async def sleep(self, seconds: float) -> None:
        self.monotonic_now += seconds


def _compras_runs(settings: IngestionSettings, fixtures: Path, csv_dir: Path) -> list[RunManifest]:
    import json

    config = json.loads((fixtures / "routes.json").read_text(encoding="utf-8"))["sample"]
    clock = _Clock()

    def options() -> dict[str, object]:
        return {
            "transport": FixtureTransport(fixtures),
            "sleep": clock.sleep,
            "wall_clock": lambda: SAMPLE_CLOCK,
            "monotonic": clock.monotonic,
            "rng": random.Random(0),  # noqa: S311
        }

    manifests = [
        asyncio.run(
            run_modern_ingest(
                settings,
                ModernRequest(
                    run_id="sample-modern",
                    mode=RunMode.SAMPLE,
                    date_from=date.fromisoformat(config["date_from"]),
                    date_to=date.fromisoformat(config["date_to"]),
                ),
                **options(),  # type: ignore[arg-type]
            )
        ),
        asyncio.run(
            run_legacy_ingest(
                settings,
                LegacyRequest(
                    run_id="sample-legacy",
                    mode=RunMode.SAMPLE,
                    date_from=date.fromisoformat(config["legacy_date_from"]),
                    date_to=date.fromisoformat(config["legacy_date_to"]),
                ),
                **options(),  # type: ignore[arg-type]
            )
        ),
    ]
    for kind in ("material", "service"):
        manifests.append(
            asyncio.run(
                run_catalog_ingest(
                    settings,
                    CatalogRequest(run_id=f"sample-catalog-{kind}", kind=kind, mode=RunMode.SAMPLE),
                    **options(),  # type: ignore[arg-type]
                )
            )
        )
    for dataset, filename in CSV_FILES.items():
        manifests.append(
            import_csv(
                settings,
                CsvImportRequest(
                    run_id=f"sample-csv-{dataset}",
                    dataset=dataset,
                    file=csv_dir / filename,
                    mode=RunMode.SAMPLE,
                ),
                wall_clock=lambda: SAMPLE_CLOCK,
            )
        )
    return manifests


def run_full_sample(
    *,
    pncp_fixtures: Path,
    compras_fixtures: Path,
    compras_csv: Path,
    data_root: Path,
    cnpj_fixtures: Path,
) -> FullSampleResult:
    pncp = run_sample(pncp_fixtures, data_root)  # prepares (and owns) the sample data root
    runs = [SampleRun(PNCP, pncp.manifest, pncp.checks)]
    config_page = 10  # the fixtures answer pages of 10 records (the official minimum)
    settings = IngestionSettings(
        data_root=data_root,
        comprasgov_page_size=config_page,
        comprasgov_catalog_page_size=config_page,
        http_min_interval_seconds=0,
    )
    for manifest in _compras_runs(settings, compras_fixtures, compras_csv):
        if manifest.status is RunStatus.SUCCEEDED:
            manifest = build_compras_bronze(
                data_root, manifest.run_id, wall_clock=lambda: SAMPLE_CLOCK
            )
        runs.append(SampleRun(COMPRASGOV, manifest, check_compras(data_root, manifest.run_id)))
    if not all(run.ok for run in runs):
        return FullSampleResult(runs=runs, silver=None)
    # CNPJ registry: a synthetic release, scanned for the CNPJs the sample runs reference.
    stage_sample_release(cnpj_fixtures, data_root)
    scope = referenced_cnpjs(
        data_root,
        [
            (run.source, ref.entity, ref.path)
            for run in runs
            for ref in run.manifest.bronze_artifacts
            if ref.entity
        ],
    )
    scan = build_scan(
        data_root,
        scan_id=SAMPLE_RUN_ID,
        release=SAMPLE_RELEASE,
        scope=scope,
        inputs=[f"{run.source}:{run.manifest.run_id}" for run in runs],
        sample=True,
        wall_clock=lambda: SAMPLE_CLOCK,
    )
    if scan.status is not RunStatus.SUCCEEDED:
        return FullSampleResult(runs=runs, silver=None, cnpj_scan=scan)
    silver = build_silver_run(
        data_root,
        SilverRequest(
            run_id=SAMPLE_RUN_ID,
            inputs=[(run.source, run.manifest.run_id) for run in runs],
            sample=True,
            cnpj_scan=scan.scan_id,
        ),
        wall_clock=lambda: SAMPLE_CLOCK,
    )
    if silver.status is not RunStatus.SUCCEEDED:
        return FullSampleResult(runs=runs, silver=silver, cnpj_scan=scan)
    gold = build_gold_run(
        data_root,
        run_id=SAMPLE_RUN_ID,
        silver_run_id=silver.silver_run_id,
        wall_clock=lambda: SAMPLE_CLOCK,
    )
    return FullSampleResult(runs=runs, silver=silver, cnpj_scan=scan, gold=gold)
