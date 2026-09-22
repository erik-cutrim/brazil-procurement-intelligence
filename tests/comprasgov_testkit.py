"""Helpers shared by the Compras.gov.br tests: settings, runners and fixture edits (no network)."""

import asyncio
import json
import random
import shutil
from collections.abc import Iterable
from datetime import date
from pathlib import Path
from typing import Any

import pyarrow.parquet as pq
from pncp_testkit import FakeClock

from procurement_intel.ingestion.comprasgov.bronze import bronze_dir
from procurement_intel.ingestion.comprasgov.endpoints import MODALIDADES
from procurement_intel.ingestion.comprasgov.pipeline import (
    CatalogRequest,
    LegacyRequest,
    ModernRequest,
    run_catalog_ingest,
    run_legacy_ingest,
    run_modern_ingest,
)
from procurement_intel.ingestion.config import IngestionSettings
from procurement_intel.ingestion.contracts import procurement_control
from procurement_intel.ingestion.fixtures import FixtureTransport
from procurement_intel.ingestion.run import RunManifest, RunMode

FIXTURES = Path(__file__).parent / "fixtures" / "comprasgov"
SAMPLE = FIXTURES / "sample"
CSV = FIXTURES / "csv"
DAY = date(2026, 9, 18)
LEGACY_DAY = date(2023, 12, 4)
ID1 = "09001206000122026"
CTRL1 = "99000000000101-1-000012/2026"
LISTING = "/modulo-contratacoes/1_consultarContratacoes_PNCP_14133"
ITEMS = "/modulo-contratacoes/2.1_consultarItensContratacoes_PNCP_14133_Id"
RESULTS = "/modulo-contratacoes/3.1_consultarResultadoItensContratacoes_PNCP_14133_Id"
CSV_FILES = {
    "contratacoes": CSV / "comprasGOV-diario-VW_FT_PNCP_COMPRA-sample.csv",
    "itens": CSV / "comprasGOV-diario-VW_FT_PNCP_COMPRA_ITEM-sample.csv",
    "resultados": CSV / "comprasGOV-diario-VW_DM_PNCP_ITEM_RESULTADO-sample.csv",
}
EQUIVALENCE = {
    "contratacoes": CSV / "equivalence-VW_FT_PNCP_COMPRA.csv",
    "itens": CSV / "equivalence-VW_FT_PNCP_COMPRA_ITEM.csv",
    "resultados": CSV / "equivalence-VW_DM_PNCP_ITEM_RESULTADO.csv",
}


def settings_for(data_root: Path, **overrides: Any) -> IngestionSettings:
    values: dict[str, Any] = {
        "data_root": data_root,
        "comprasgov_page_size": 10,
        "comprasgov_catalog_page_size": 10,
        "http_min_interval_seconds": 0,
    }
    values.update(overrides)
    return IngestionSettings(**values)


def listing_params(modalidade: int, page: int = 1, day: date = DAY) -> dict[str, str]:
    return {
        "pagina": str(page),
        "tamanhoPagina": "10",
        "dataPublicacaoPncpInicial": day.isoformat(),
        "dataPublicacaoPncpFinal": date.fromordinal(day.toordinal() + 1).isoformat(),
        "codigoModalidade": str(modalidade),
    }


def copy_fixtures(tmp_path: Path, name: str = "compras-fixtures") -> Path:
    target = tmp_path / name
    shutil.copytree(SAMPLE, target)
    return target


def published_id(day: date) -> str:
    """idCompra of the one procurement `publication_fixtures` publishes on `day`."""
    return f"09001206{100 + day.day:05d}2026"


def _page(records: list[dict[str, Any]]) -> dict[str, Any]:
    return {
        "resultado": records,
        "totalRegistros": len(records),
        "totalPaginas": 1,
        "paginasRestantes": 0,
    }


def publication_fixtures(target: Path, days: Iterable[date], published: Iterable[date]) -> Path:
    """A Lei 14.133 source for `days` x every documented modalidade: each `published` day has
    one procurement (modalidade 6, one item, no result); every other listing is empty."""
    target.mkdir(parents=True)
    shutil.copy(SAMPLE / "empty.json", target / "empty.json")
    procurement = json.loads((SAMPLE / "contratacoes_m6_p1.json").read_text(encoding="utf-8"))
    item = json.loads((SAMPLE / "itens_p1.json").read_text(encoding="utf-8"))
    published_days = set(published)
    routes: list[dict[str, Any]] = []
    for day in days:
        for code in sorted(MODALIDADES):
            body = "empty.json"
            if code == 6 and day in published_days:
                id_compra, seq = published_id(day), 100 + day.day
                control = procurement_control("99000000000101", 2026, seq)
                stamp = f"{day.isoformat()}T10:00:00"
                record = {
                    **procurement["resultado"][0],
                    "idCompra": id_compra,
                    "numeroControlePNCP": control,
                    "sequencialCompraPncp": seq,
                    "numeroCompra": f"SINT{seq:04d}/2026",
                    "existeResultado": False,
                    "valorTotalHomologado": None,
                    "dataInclusaoPncp": stamp,
                    "dataAtualizacaoPncp": stamp,
                    "dataPublicacaoPncp": stamp,
                    "dataAberturaPropostaPncp": stamp,
                }
                child = {
                    **item["resultado"][0],
                    "idCompra": id_compra,
                    "idCompraItem": f"{id_compra}00001",
                    "idContratacaoPNCP": control,
                    "numeroControlePNCPCompra": control,
                    "temResultado": False,
                    "dataInclusaoPncp": stamp,
                    "dataAtualizacaoPncp": stamp,
                }
                body = f"contratacoes_{day.isoformat()}.json"
                (target / body).write_text(json.dumps(_page([record])), encoding="utf-8")
                items_body = f"itens_{id_compra}.json"
                (target / items_body).write_text(json.dumps(_page([child])), encoding="utf-8")
                routes.append(
                    {
                        "path": ITEMS,
                        "params": {"tipo": "idCompra", "codigo": id_compra},
                        "responses": [{"status": 200, "body": items_body}],
                    }
                )
            routes.append(
                {
                    "path": LISTING,
                    "params": listing_params(code, day=day),
                    "responses": [{"status": 200, "body": body}],
                }
            )
    (target / "routes.json").write_text(json.dumps({"routes": routes}), encoding="utf-8")
    return target


def bronze_content(data_root: Path, run_id: str) -> dict[str, list[tuple[str, str]]]:
    """(source_key, record_hash) per Bronze entity of one run: equal for runs that read the
    same source data."""
    content: dict[str, list[tuple[str, str]]] = {}
    for path in sorted(bronze_dir(data_root).glob(f"entity=*/part-{run_id}.parquet")):
        table = pq.read_table(path, columns=["source_key", "record_hash"])
        content[path.parent.name.removeprefix("entity=")] = sorted(
            zip(
                table.column("source_key").to_pylist(),
                table.column("record_hash").to_pylist(),
                strict=True,
            )
        )
    return content


def _options(fixtures: Path, clock: FakeClock | None) -> tuple[FixtureTransport, dict[str, Any]]:
    clock = clock or FakeClock()
    transport = FixtureTransport(fixtures)
    return transport, {
        "transport": transport,
        "sleep": clock.sleep,
        "wall_clock": clock.wall,
        "monotonic": clock.monotonic,
        "rng": random.Random(0),  # noqa: S311
    }


def modern(
    settings: IngestionSettings,
    run_id: str = "m1",
    *,
    fixtures: Path = SAMPLE,
    clock: FakeClock | None = None,
    **request: Any,
) -> tuple[RunManifest, FixtureTransport]:
    values: dict[str, Any] = {"mode": RunMode.RANGE, "date_from": DAY, "date_to": DAY}
    values.update(request)
    transport, options = _options(fixtures, clock)
    manifest = asyncio.run(
        run_modern_ingest(settings, ModernRequest(run_id=run_id, **values), **options)
    )
    return manifest, transport


def legacy(
    settings: IngestionSettings,
    run_id: str = "l1",
    *,
    fixtures: Path = SAMPLE,
    **request: Any,
) -> tuple[RunManifest, FixtureTransport]:
    values: dict[str, Any] = {"date_from": LEGACY_DAY, "date_to": LEGACY_DAY}
    values.update(request)
    transport, options = _options(fixtures, None)
    manifest = asyncio.run(
        run_legacy_ingest(settings, LegacyRequest(run_id=run_id, **values), **options)
    )
    return manifest, transport


def catalog(
    settings: IngestionSettings,
    run_id: str = "c1",
    *,
    fixtures: Path = SAMPLE,
    **request: Any,
) -> tuple[RunManifest, FixtureTransport]:
    values: dict[str, Any] = {"kind": "material"}
    values.update(request)
    transport, options = _options(fixtures, None)
    manifest = asyncio.run(
        run_catalog_ingest(settings, CatalogRequest(run_id=run_id, **values), **options)
    )
    return manifest, transport
