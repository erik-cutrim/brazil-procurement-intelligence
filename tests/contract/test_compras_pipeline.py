"""Compras.gov.br ingestion (API streams) against fixtures: no network, no real sleeps."""

import json
from datetime import date
from pathlib import Path
from typing import Any

import pytest
from comprasgov_testkit import (
    DAY,
    ID1,
    ITEMS,
    LISTING,
    RESULTS,
    catalog,
    copy_fixtures,
    legacy,
    listing_params,
    modern,
    settings_for,
)
from pncp_testkit import FakeClock, add_route, set_responses

from procurement_intel.ingestion.comprasgov import SOURCE
from procurement_intel.ingestion.comprasgov.endpoints import MODALIDADES, ComprasEndpoints
from procurement_intel.ingestion.config import IngestionSettings
from procurement_intel.ingestion.engine import InvalidRequestError
from procurement_intel.ingestion.raw import RawStore
from procurement_intel.ingestion.run import RunMode, RunStatus
from procurement_intel.ingestion.state import StateStore


def write_body(fixtures: Path, name: str, payload: dict[str, Any]) -> None:
    (fixtures / name).write_text(json.dumps(payload, ensure_ascii=False), encoding="utf-8")


def test_modern_run_discovers_by_modalidade_and_enriches_by_id(tmp_path: Path) -> None:
    manifest, transport = modern(settings_for(tmp_path))
    assert manifest.status is RunStatus.SUCCEEDED
    assert manifest.stream == "modern"
    assert manifest.scope == "full"
    # One listing per documented modalidade, then items and results of the valid procurement.
    assert manifest.discovery.units_total == len(MODALIDADES) == 13
    assert manifest.requests.logical_requests == 13 + 2
    assert manifest.discovery.procurements_listed == 2
    assert manifest.discovery.procurements_enriched == 1
    assert manifest.discovery.procurements_not_enriched_invalid == 1
    calls = {path for (path, _), n in transport.calls.items() if n}
    assert {LISTING, ITEMS, RESULTS} == calls
    assert manifest.effective_from == manifest.effective_to == DAY
    assert [m.codigo for m in manifest.modalidades] == sorted(MODALIDADES)


def test_listing_final_date_is_sent_exclusive(tmp_path: Path) -> None:
    endpoints = ComprasEndpoints(
        base_url="https://dadosabertos.compras.gov.br", page_size=10, catalog_page_size=10
    )
    spec = endpoints.contratacoes(DAY, DAY, 6, 1)
    params = spec.params_dict()
    assert params["dataPublicacaoPncpInicial"] == "2026-09-18"
    assert params["dataPublicacaoPncpFinal"] == "2026-09-19"
    legacy_spec = endpoints.licitacoes(DAY, DAY, 1).params_dict()
    assert legacy_spec["data_publicacao_final"] == "2026-09-18"
    assert legacy_spec["pertence14133"] == "false"


def test_pagination_follows_paginas_restantes(tmp_path: Path) -> None:
    fixtures = copy_fixtures(tmp_path)
    page1 = json.loads((fixtures / "contratacoes_m6_p1.json").read_text(encoding="utf-8"))
    write_body(fixtures, "m6_p1_of_2.json", {**page1, "totalPaginas": 2, "paginasRestantes": 1})
    set_responses(
        fixtures, LISTING, listing_params(6), [{"status": 200, "body": "m6_p1_of_2.json"}]
    )
    add_route(fixtures, LISTING, listing_params(6, 2), [{"status": 200, "body": "empty.json"}])
    manifest, transport = modern(settings_for(tmp_path / "data"), fixtures=fixtures)
    assert manifest.status is RunStatus.SUCCEEDED
    assert transport.calls[(LISTING, tuple(sorted(listing_params(6, 2).items())))] == 1


def test_a_page_larger_than_requested_fails_the_run(tmp_path: Path) -> None:
    fixtures = copy_fixtures(tmp_path)
    page = json.loads((fixtures / "contratacoes_m6_p1.json").read_text(encoding="utf-8"))
    oversized = {**page, "resultado": page["resultado"] * 6, "totalRegistros": 12}
    write_body(fixtures, "oversized.json", oversized)
    set_responses(fixtures, LISTING, listing_params(6), [{"status": 200, "body": "oversized.json"}])
    manifest, _ = modern(settings_for(tmp_path / "data"), fixtures=fixtures)
    assert manifest.status is RunStatus.FAILED
    assert manifest.error_summary is not None
    assert manifest.error_summary.category == "source_contract"


def test_transient_statuses_are_retried_without_real_sleeping(tmp_path: Path) -> None:
    fixtures = copy_fixtures(tmp_path)
    set_responses(
        fixtures,
        ITEMS,
        {"tipo": "idCompra", "codigo": ID1},
        [
            {"status": 429, "headers": {"Retry-After": "3"}},
            {"status": 503},
            {"status": 200, "body": "itens_p1.json"},
        ],
    )
    clock = FakeClock()
    manifest, _ = modern(settings_for(tmp_path / "data"), fixtures=fixtures, clock=clock)
    assert manifest.status is RunStatus.SUCCEEDED
    assert manifest.requests.retries == 2
    assert manifest.requests.responses_by_status["429"] == 1
    assert 3.0 in clock.sleeps  # Retry-After honoured, in virtual time


def test_definitive_child_status_fails_keeps_evidence_and_is_asked_again(tmp_path: Path) -> None:
    fixtures = copy_fixtures(tmp_path)
    set_responses(
        fixtures,
        RESULTS,
        {"tipo": "idCompra", "codigo": ID1},
        [{"status": 404, "body": "empty.json"}],
    )
    settings = settings_for(tmp_path / "data")
    manifest, _ = modern(settings, "resume-me", fixtures=fixtures, mode=RunMode.INCREMENTAL)
    assert manifest.status is RunStatus.FAILED
    assert manifest.error_summary is not None
    assert manifest.error_summary.category == "http_status_definitive"
    assert manifest.discovery.child_fetch_failures == 1
    assert manifest.watermark_advanced is False
    store = RawStore(settings.data_root, SOURCE, "resume-me")
    assert [a.http_status for a in store.error_artifacts()] == [404]
    assert StateStore(settings.data_root, SOURCE).load_watermark() is None

    # The source recovers: the same run id resumes, reuses stored answers, asks the
    # rejected request again and completes.
    set_responses(
        fixtures,
        RESULTS,
        {"tipo": "idCompra", "codigo": ID1},
        [{"status": 200, "body": "resultados_p1.json"}],
    )
    resumed, transport = modern(settings, "resume-me", fixtures=fixtures, mode=RunMode.INCREMENTAL)
    assert resumed.status is RunStatus.SUCCEEDED
    # Completed units are skipped; the interrupted unit re-reads its stored listing page and
    # items from Raw (2 reused) and asks the rejected results request again.
    assert resumed.requests.raw_reused == 2
    assert transport.calls[(RESULTS, (("codigo", ID1), ("tipo", "idCompra")))] == 1
    assert (LISTING, tuple(sorted(listing_params(1).items()))) not in transport.calls
    assert resumed.watermark_advanced is True


def test_incomplete_id_answer_fails(tmp_path: Path) -> None:
    fixtures = copy_fixtures(tmp_path)
    items = json.loads((fixtures / "itens_p1.json").read_text(encoding="utf-8"))
    write_body(fixtures, "partial_items.json", {**items, "totalRegistros": 3})
    set_responses(
        fixtures,
        ITEMS,
        {"tipo": "idCompra", "codigo": ID1},
        [{"status": 200, "body": "partial_items.json"}],
    )
    manifest, _ = modern(settings_for(tmp_path / "data"), fixtures=fixtures)
    assert manifest.status is RunStatus.FAILED
    assert manifest.error_summary is not None and "2 of 3" in manifest.error_summary.message


def test_request_budget_fails_and_resume_reuses_raw(tmp_path: Path) -> None:
    settings = settings_for(tmp_path)
    first, _ = modern(settings, "budget", max_requests=10)
    assert first.status is RunStatus.FAILED
    assert first.error_summary is not None
    assert first.error_summary.category == "request_budget_exhausted"
    assert first.discovery.units_completed < first.discovery.units_total
    second, _ = modern(settings, "budget", max_requests=10)
    assert second.status is RunStatus.SUCCEEDED
    assert second.discovery.units_completed == second.discovery.units_total == 13
    # Counters accumulate across attempts: every request was sent exactly once overall.
    assert second.requests.http_attempts == 15


def test_run_parameters_are_fingerprinted(tmp_path: Path) -> None:
    settings = settings_for(tmp_path)
    modern(settings, "same")
    with pytest.raises(InvalidRequestError, match="different parameters"):
        modern(settings, "same", limit=1)


def test_request_fingerprint_depends_on_every_parameter() -> None:
    endpoints = ComprasEndpoints(
        base_url="https://dadosabertos.compras.gov.br", page_size=10, catalog_page_size=10
    )
    a = endpoints.contratacoes(DAY, DAY, 6, 1).fingerprint
    assert a == endpoints.contratacoes(DAY, DAY, 6, 1).fingerprint
    assert a != endpoints.contratacoes(DAY, DAY, 5, 1).fingerprint
    assert a != endpoints.contratacoes(DAY, DAY, 6, 2).fingerprint


def test_only_complete_incremental_runs_move_the_watermark(tmp_path: Path) -> None:
    settings = settings_for(tmp_path)
    state = StateStore(settings.data_root, SOURCE)
    for run_id, request in (
        ("range", {"mode": RunMode.RANGE}),
        ("sample", {"mode": RunMode.SAMPLE}),
        ("limited", {"mode": RunMode.INCREMENTAL, "limit": 1}),
        ("filtered", {"mode": RunMode.INCREMENTAL, "modalidades": (6,)}),
    ):
        manifest, _ = modern(settings, run_id, **request)
        assert manifest.status is RunStatus.SUCCEEDED
        assert manifest.watermark_advanced is False
        assert state.load_watermark() is None
    manifest, _ = modern(settings, "full", mode=RunMode.INCREMENTAL)
    assert manifest.watermark_advanced is True
    watermark = state.load_watermark()
    assert watermark is not None and watermark.value == DAY


def test_limited_run_enriches_at_most_the_limit(tmp_path: Path) -> None:
    manifest, _ = modern(settings_for(tmp_path), limit=1)
    assert manifest.scope == "limited"
    assert manifest.discovery.procurements_enriched == 1


def test_undocumented_modalidade_is_refused_before_any_request(tmp_path: Path) -> None:
    with pytest.raises(InvalidRequestError, match=r"Manual v2\.0"):
        modern(settings_for(tmp_path), modalidades=(99,))


def test_legacy_slice_uses_pertence14133_false_and_id_items(tmp_path: Path) -> None:
    manifest, _ = legacy(settings_for(tmp_path))
    assert manifest.status is RunStatus.SUCCEEDED
    assert manifest.stream == "legacy"
    assert manifest.requests.logical_requests == 2
    assert manifest.watermark_advanced is False
    with pytest.raises(InvalidRequestError, match="ranges only"):
        legacy(settings_for(tmp_path), "inc", mode=RunMode.INCREMENTAL)


def test_catalog_snapshot_pages_until_the_end(tmp_path: Path) -> None:
    manifest, _ = catalog(settings_for(tmp_path))
    assert manifest.status is RunStatus.SUCCEEDED
    assert manifest.stream == "catalog_material"
    assert manifest.mode is RunMode.SNAPSHOT
    assert manifest.scope == "full"
    assert manifest.discovery.listing_pages == 2
    assert manifest.discovery.records_listed == 2
    assert manifest.discovery.procurements_listed == 0


def test_partial_catalog_snapshot_is_limited(tmp_path: Path) -> None:
    fixtures = copy_fixtures(tmp_path)
    add_route(
        fixtures,
        "/modulo-servico/6_consultarItemServico",
        {"pagina": "1", "tamanhoPagina": "10", "codigoServico": "25000"},
        [{"status": 200, "body": "catser_p1.json"}],
    )
    by_code, _ = catalog(
        settings_for(tmp_path / "a"), fixtures=fixtures, kind="service", codes=(25000,)
    )
    assert by_code.status is RunStatus.SUCCEEDED
    assert by_code.scope == "limited"
    assert by_code.parameters.catalog_codes == [25000]
    capped, _ = catalog(settings_for(tmp_path / "b"), max_pages=1)
    assert capped.scope == "limited"
    assert capped.discovery.listing_pages == 1


def test_production_api_only(tmp_path: Path) -> None:
    with pytest.raises(ValueError, match="production"):
        IngestionSettings(comprasgov_base_url="https://dadosabertos-hml.compras.gov.br")
    with pytest.raises(ValueError, match="production"):
        IngestionSettings(comprasgov_base_url="http://dadosabertos.compras.gov.br")


def test_incremental_window_respects_the_publication_lag() -> None:
    from procurement_intel.ingestion.engine import incremental_range

    window = incremental_range(
        watermark=date(2026, 9, 10),
        bootstrap_from=None,
        date_to=None,
        overlap_days=2,
        today=date(2026, 9, 22),
        lag_days=8,
    )
    assert window == (date(2026, 9, 9), date(2026, 9, 14))


def test_an_empty_page_inside_the_announced_range_fails_the_run(tmp_path: Path) -> None:
    fixtures = copy_fixtures(tmp_path)
    page1 = json.loads((fixtures / "contratacoes_m6_p1.json").read_text(encoding="utf-8"))
    write_body(fixtures, "m6_p1_of_3.json", {**page1, "totalPaginas": 3, "paginasRestantes": 2})
    empty_middle = {"resultado": [], "totalRegistros": 25, "totalPaginas": 3, "paginasRestantes": 1}
    write_body(fixtures, "m6_empty_p2.json", empty_middle)
    set_responses(
        fixtures, LISTING, listing_params(6), [{"status": 200, "body": "m6_p1_of_3.json"}]
    )
    add_route(
        fixtures, LISTING, listing_params(6, 2), [{"status": 200, "body": "m6_empty_p2.json"}]
    )
    settings = settings_for(tmp_path / "data")
    manifest, _ = modern(settings, fixtures=fixtures, mode=RunMode.INCREMENTAL)
    assert manifest.status is RunStatus.FAILED
    assert manifest.error_summary is not None
    assert manifest.error_summary.category == "source_contract"
    assert "empty page 2 of 3" in manifest.error_summary.message
    assert manifest.watermark_advanced is False
