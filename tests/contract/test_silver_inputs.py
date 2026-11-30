"""Silver input eligibility on real Bronze runs (no Spark needed)."""

from pathlib import Path

import pytest
from comprasgov_testkit import catalog, copy_fixtures, modern, settings_for
from pncp_testkit import add_route

from procurement_intel.ingestion.comprasgov.bronze import build_bronze
from procurement_intel.ingestion.run import RunMode
from procurement_intel.silver.inputs import (
    IneligibleInputError,
    discover_eligible,
    parse_input,
    resolve_inputs,
)


def test_full_scope_runs_are_eligible_for_production(tmp_path: Path) -> None:
    manifest, _ = modern(settings_for(tmp_path), "full")
    build_bronze(tmp_path, manifest.run_id)
    (run,) = resolve_inputs(tmp_path, [("comprasgov", "full")], sample=False)
    assert run.stream == "modern"
    assert run.bronze["modern_procurements"]


def test_limited_page_capped_and_unbuilt_runs_are_not(tmp_path: Path) -> None:
    limited, _ = modern(settings_for(tmp_path), "limited", limit=1)
    build_bronze(tmp_path, limited.run_id)
    capped, _ = catalog(settings_for(tmp_path), "capped", max_pages=1)
    build_bronze(tmp_path, capped.run_id)
    modern(settings_for(tmp_path), "no-bronze")
    for run_id, reason in (
        ("limited", "partial run"),
        ("capped", "partial run"),
        ("no-bronze", "Bronze was not built"),
    ):
        with pytest.raises(IneligibleInputError, match=reason):
            resolve_inputs(tmp_path, [("comprasgov", run_id)], sample=False)
    eligible, skipped = discover_eligible(tmp_path)
    assert eligible == []
    assert set(skipped) == {"comprasgov:limited", "comprasgov:capped", "comprasgov:no-bronze"}


def test_an_explicit_code_snapshot_is_complete_for_its_declared_scope(tmp_path: Path) -> None:
    fixtures = copy_fixtures(tmp_path)
    add_route(
        fixtures,
        "/modulo-servico/6_consultarItemServico",
        {"pagina": "1", "tamanhoPagina": "10", "codigoServico": "25000"},
        [{"status": 200, "body": "catser_p1.json"}],
    )
    root = tmp_path / "data"
    snapshot, _ = catalog(
        settings_for(root), "codes", fixtures=fixtures, kind="service", codes=(25000,)
    )
    assert snapshot.scope == "limited"
    build_bronze(root, snapshot.run_id)
    (run,) = resolve_inputs(root, [("comprasgov", "codes")], sample=False)
    assert run.stream == "catalog_service"


def test_sample_and_production_never_mix(tmp_path: Path) -> None:
    manifest, _ = modern(settings_for(tmp_path), "fixture-run", mode=RunMode.SAMPLE)
    build_bronze(tmp_path, manifest.run_id)
    with pytest.raises(IneligibleInputError, match="never feed a production build"):
        resolve_inputs(tmp_path, [("comprasgov", "fixture-run")], sample=False)
    with pytest.raises(IneligibleInputError, match="not a sample data root"):
        resolve_inputs(tmp_path, [("comprasgov", "fixture-run")], sample=True)


def test_input_specs_are_validated() -> None:
    assert parse_input("pncp:run-1") == ("pncp", "run-1")
    for bad in ("run-1", "other:run", "pncp:"):
        with pytest.raises(IneligibleInputError):
            parse_input(bad)
    with pytest.raises(IneligibleInputError, match="no input runs"):
        resolve_inputs(Path("unused"), [], sample=False)
