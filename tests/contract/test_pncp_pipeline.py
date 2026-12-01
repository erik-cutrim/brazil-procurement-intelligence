"""End-to-end ingestion behaviour against fixture responses (offline, deterministic)."""

import json
from datetime import date
from pathlib import Path

import pytest
from pncp_testkit import (
    add_route,
    copy_fixtures,
    ingest,
    listing_params,
    request_for,
    set_responses,
    settings_for,
)
from pyarrow import parquet as pq

from procurement_intel.ingestion.pncp.bronze import build_bronze
from procurement_intel.ingestion.pncp.pipeline import InvalidRequestError
from procurement_intel.ingestion.raw import RawStore
from procurement_intel.ingestion.run import RunMode, RunStatus
from procurement_intel.ingestion.state import StateStore

DAY = date(2026, 9, 18)


def logical_content(data_root: Path, run_id: str) -> dict[str, list[tuple[str, str]]]:
    """(source_key, record_hash) per entity: equal for runs that saw the same source data."""
    content: dict[str, list[tuple[str, str]]] = {}
    for path in sorted((data_root / "bronze").glob(f"**/part-{run_id}.parquet")):
        entity = path.parts[-3].removeprefix("entity=")
        table = pq.read_table(path, columns=["source_key", "record_hash"])
        rows = zip(
            table.column("source_key").to_pylist(),
            table.column("record_hash").to_pylist(),
            strict=True,
        )
        content.setdefault(entity, []).extend(rows)
    return {entity: sorted(rows) for entity, rows in content.items()}


def test_full_run_discovers_by_modalidade_and_enriches(tmp_path: Path) -> None:
    manifest, transport = ingest(settings_for(tmp_path), request_for("r1"))

    assert manifest.status is RunStatus.SUCCEEDED
    assert [(m.codigo, m.nome) for m in manifest.modalidades] == [
        (3, "Concurso"),
        (6, "Pregão - Eletrônico"),
        (8, "Dispensa"),
    ]
    d = manifest.discovery
    assert (d.units_total, d.units_completed, d.listing_pages) == (3, 3, 3)
    assert (
        d.procurements_listed,
        d.procurements_enriched,
        d.procurements_not_enriched_invalid,
    ) == (5, 4, 1)
    assert d.contracts_404_as_empty == 1
    assert manifest.requests.retries == 2  # one 429 (Retry-After) and one 500 in the fixtures
    assert manifest.requests.responses_by_status == {
        "200": 14,
        "204": 4,
        "404": 1,
        "429": 1,
        "500": 1,
    }
    assert (manifest.effective_from, manifest.effective_to) == (DAY, DAY)
    assert manifest.raw is not None and manifest.raw.artifacts == 19  # 21 attempts - 2 retries
    # Every fixture route was exercised exactly as specified (no extra calls).
    assert sum(transport.calls.values()) == 21


def test_listing_4xx_fails_the_run(tmp_path: Path) -> None:
    fixtures = copy_fixtures(tmp_path)
    set_responses(fixtures, "/contratacoes/publicacao", listing_params(8, 2), [{"status": 400}])
    manifest, _ = ingest(settings_for(tmp_path / "data"), request_for("r1"), fixtures)

    assert manifest.status is RunStatus.FAILED
    assert manifest.error_summary is not None
    assert manifest.error_summary.category == "http_status_definitive"


def test_unexpected_child_4xx_fails_the_run_and_keeps_raw_evidence(tmp_path: Path) -> None:
    fixtures = copy_fixtures(tmp_path)
    set_responses(fixtures, "/compras/2026/11/itens/1/resultados", {}, [{"status": 422}])
    data = tmp_path / "data"
    manifest, transport = ingest(
        settings_for(data), request_for("r1", RunMode.INCREMENTAL), fixtures
    )

    assert manifest.status is RunStatus.FAILED
    assert manifest.error_summary is not None
    assert manifest.error_summary.category == "http_status_definitive"
    assert "resultados returned HTTP 422" in manifest.error_summary.message
    assert manifest.discovery.child_fetch_failures == 1
    # A definitive 4xx is not retried over HTTP.
    assert (
        transport.calls[
            ("/api/pncp/v1/orgaos/99000000000101/compras/2026/11/itens/1/resultados", ())
        ]
        == 1
    )
    # Incomplete coverage never moves the watermark.
    assert manifest.watermark_advanced is False
    assert StateStore(data, "pncp").load_watermark() is None
    # The rejected response is preserved as evidence, outside the reusable artifacts.
    store = RawStore(data, "pncp", "r1")
    errors = store.error_artifacts()
    assert [(e.endpoint_family, e.http_status) for e in errors] == [("resultados", 422)]
    assert "/errors/endpoint=resultados/" in errors[0].body_path
    assert all(a.http_status != 422 for a in store.artifacts())
    assert manifest.raw is not None and manifest.raw.error_artifacts == 1
    # A failed run cannot reach Bronze.
    with pytest.raises(ValueError, match="failed"):
        build_bronze(data, "r1")


def test_resume_after_child_4xx_asks_the_source_again(tmp_path: Path) -> None:
    reference = tmp_path / "reference"
    ingest(settings_for(reference), request_for("continuous"))
    build_bronze(reference, "continuous")

    broken = copy_fixtures(tmp_path, "broken")
    set_responses(broken, "/compras/2026/11/itens/1/resultados", {}, [{"status": 422}])
    data = tmp_path / "data"
    failed, _ = ingest(settings_for(data), request_for("r1", RunMode.INCREMENTAL), broken)
    assert failed.status is RunStatus.FAILED

    resumed, transport = ingest(settings_for(data), request_for("r1", RunMode.INCREMENTAL))
    assert resumed.status is RunStatus.SUCCEEDED
    route = ("/api/pncp/v1/orgaos/99000000000101/compras/2026/11/itens/1/resultados", ())
    assert transport.calls[route] == 1  # the rejected request was asked again
    assert resumed.watermark_advanced is True
    store = RawStore(data, "pncp", "r1")
    assert len(store.error_artifacts()) == 1  # the evidence of the failed attempt is kept
    build_bronze(data, "r1")
    assert logical_content(data, "r1") == logical_content(reference, "continuous")


def test_transient_child_failure_reports_its_real_category(tmp_path: Path) -> None:
    fixtures = copy_fixtures(tmp_path)
    set_responses(fixtures, "/compras/2026/11/itens/1/resultados", {}, [{"status": 503}])
    manifest, _ = ingest(
        settings_for(tmp_path / "data", http_max_attempts=2), request_for("r1"), fixtures
    )

    assert manifest.status is RunStatus.FAILED
    assert manifest.error_summary is not None
    assert manifest.error_summary.category == "http_status"  # not "internal"


def test_malformed_envelope_fails_the_run(tmp_path: Path) -> None:
    fixtures = copy_fixtures(tmp_path)
    (fixtures / "broken.json").write_text('{"data": "not a list"}')
    set_responses(
        fixtures,
        "/contratacoes/publicacao",
        listing_params(6, 1),
        [{"status": 200, "body": "broken.json"}],
    )
    manifest, _ = ingest(settings_for(tmp_path / "data"), request_for("r1"), fixtures)

    assert manifest.status is RunStatus.FAILED
    assert (
        manifest.error_summary is not None and manifest.error_summary.category == "source_contract"
    )


def test_transient_errors_exhausting_retries_fail_the_run(tmp_path: Path) -> None:
    fixtures = copy_fixtures(tmp_path)
    set_responses(fixtures, "/contratacoes/publicacao", listing_params(8, 1), [{"status": 503}])
    manifest, _ = ingest(
        settings_for(tmp_path / "data", http_max_attempts=3), request_for("r1"), fixtures
    )

    assert manifest.status is RunStatus.FAILED
    assert manifest.error_summary is not None and manifest.error_summary.category == "http_status"
    assert manifest.requests.responses_by_status["503"] == 3  # max_attempts
    assert manifest.requests.retries == 4  # 2 on the 503s + the 429/500 of the modalidade-6 unit


def test_resume_after_interruption_matches_a_continuous_run(tmp_path: Path) -> None:
    # Continuous reference run.
    reference = tmp_path / "reference"
    ingest(settings_for(reference), request_for("continuous"))
    build_bronze(reference, "continuous")

    # Interrupted run: page 2 of modalidade 8 keeps failing after page 1 was fully processed.
    data = tmp_path / "data"
    broken = copy_fixtures(tmp_path, "broken")
    set_responses(broken, "/contratacoes/publicacao", listing_params(8, 2), [{"status": 503}])
    failed, _ = ingest(settings_for(data, http_max_attempts=2), request_for("resumable"), broken)
    assert failed.status is RunStatus.FAILED
    checkpoint = StateStore(data, "pncp").load_checkpoint("resumable")
    assert checkpoint is not None
    assert checkpoint.completed_units == [
        "modalidade=3|2026-09-18..2026-09-18",
        "modalidade=6|2026-09-18..2026-09-18",
    ]
    assert (checkpoint.current_unit, checkpoint.last_completed_page) == (
        "modalidade=8|2026-09-18..2026-09-18",
        1,
    )
    raw_before = len(RawStore(data, "pncp", "resumable").artifacts())

    # Resume with the same run id once the source recovers.
    resumed, transport = ingest(settings_for(data), request_for("resumable"))
    assert resumed.status is RunStatus.SUCCEEDED
    called = {path for (path, params), n in transport.calls.items() if n}
    assert not any(p.endswith("/compras/2026/11/itens") for p in called)  # page-1 work not redone
    assert not any("99000000000303" in p for p in called)  # completed unit not redone
    raw_after = RawStore(data, "pncp", "resumable").artifacts()
    assert len(raw_after) == 19 and len(raw_after) > raw_before
    assert len({a.request_fingerprint for a in raw_after}) == len(raw_after)

    build_bronze(data, "resumable")
    assert logical_content(data, "resumable") == logical_content(reference, "continuous")


def test_rerunning_a_succeeded_run_is_a_no_op(tmp_path: Path) -> None:
    settings = settings_for(tmp_path)
    first, _ = ingest(settings, request_for("r1"))
    again, transport = ingest(settings, request_for("r1"))

    assert again == first
    assert sum(transport.calls.values()) == 0


def test_run_id_reuse_with_another_max_requests_is_rejected(tmp_path: Path) -> None:
    settings = settings_for(tmp_path)
    first, _ = ingest(settings, request_for("r1", max_requests=100))
    assert first.parameters.max_requests == 100
    with pytest.raises(InvalidRequestError, match="different parameters"):
        ingest(settings, request_for("r1", max_requests=200))


def test_run_id_reuse_with_other_parameters_is_rejected(tmp_path: Path) -> None:
    settings = settings_for(tmp_path)
    ingest(settings, request_for("r1"))
    with pytest.raises(InvalidRequestError, match="different parameters"):
        ingest(settings, request_for("r1", limit=1))


def test_incremental_success_advances_the_watermark(tmp_path: Path) -> None:
    manifest, _ = ingest(settings_for(tmp_path), request_for("inc", RunMode.INCREMENTAL))

    assert manifest.status is RunStatus.SUCCEEDED
    assert manifest.watermark_advanced is True
    assert (manifest.watermark_before, manifest.watermark_after) == (None, DAY)
    watermark = StateStore(tmp_path, "pncp").load_watermark()
    assert watermark is not None and (watermark.value, watermark.run_id) == (DAY, "inc")


@pytest.mark.parametrize(
    ("mode", "overrides"),
    [
        (RunMode.INCREMENTAL, {"limit": 2}),
        (RunMode.INCREMENTAL, {"modalidades": (8,)}),
        (RunMode.RANGE, {}),
        (RunMode.SAMPLE, {}),
    ],
)
def test_partial_range_and_sample_runs_never_move_the_watermark(
    tmp_path: Path, mode: RunMode, overrides: dict[str, object]
) -> None:
    manifest, _ = ingest(settings_for(tmp_path), request_for("r1", mode, **overrides))

    assert manifest.status is RunStatus.SUCCEEDED
    assert manifest.watermark_advanced is False
    assert StateStore(tmp_path, "pncp").load_watermark() is None


def test_failed_incremental_run_does_not_move_the_watermark(tmp_path: Path) -> None:
    fixtures = copy_fixtures(tmp_path)
    set_responses(fixtures, "/contratacoes/publicacao", listing_params(8, 2), [{"status": 503}])
    data = tmp_path / "data"
    manifest, _ = ingest(
        settings_for(data, http_max_attempts=2), request_for("inc", RunMode.INCREMENTAL), fixtures
    )

    assert manifest.status is RunStatus.FAILED
    assert manifest.watermark_advanced is False
    assert StateStore(data, "pncp").load_watermark() is None


def test_limit_stops_after_n_procurements(tmp_path: Path) -> None:
    manifest, transport = ingest(settings_for(tmp_path), request_for("r1", limit=2))

    assert manifest.scope == "limited"
    assert manifest.discovery.procurements_enriched == 2
    assert manifest.effective_to is None  # no window fully covered
    called = {path for (path, _), n in transport.calls.items() if n}
    assert not any(p.endswith("/compras/2026/7/itens") for p in called)


def test_modalidade_filter_uses_the_domain_table(tmp_path: Path) -> None:
    manifest, _ = ingest(settings_for(tmp_path), request_for("r1", modalidades=(6,)))
    assert [m.codigo for m in manifest.modalidades] == [6]
    assert manifest.discovery.procurements_enriched == 1

    unknown, _ = ingest(settings_for(tmp_path / "other"), request_for("r2", modalidades=(99,)))
    assert unknown.status is RunStatus.FAILED
    assert unknown.error_summary is not None and unknown.error_summary.category == "invalid_request"


def test_inactive_modalidades_are_skipped(tmp_path: Path) -> None:
    fixtures = copy_fixtures(tmp_path)
    domain = (
        (fixtures / "modalidades.json")
        .read_text()
        .replace('"statusAtivo": true', '"statusAtivo": false', 1)
    )
    (fixtures / "modalidades.json").write_text(domain)
    manifest, _ = ingest(settings_for(tmp_path / "data"), request_for("r1"), fixtures)

    assert [m.codigo for m in manifest.modalidades] == [6, 8]


def test_contracts_404_on_a_later_page_fails_the_run(tmp_path: Path) -> None:
    fixtures = copy_fixtures(tmp_path)
    page_one = json.loads((fixtures / "contratos_p4.json").read_text())
    page_one.update(totalPaginas=2, paginasRestantes=1, totalRegistros=2)
    (fixtures / "contratos_p4_two_pages.json").write_text(json.dumps(page_one))
    contracts = "/api/pncp/v1/orgaos/99000000000303/contratos/contratacao/2026/3"
    set_responses(
        fixtures,
        contracts,
        {"pagina": "1", "tamanhoPagina": "10"},
        [{"status": 200, "body": "contratos_p4_two_pages.json"}],
    )
    add_route(fixtures, contracts, {"pagina": "2", "tamanhoPagina": "10"}, [{"status": 404}])
    data = tmp_path / "data"
    manifest, _ = ingest(settings_for(data), request_for("r1"), fixtures)
    # Only a 404 on the first contracts page means "no contracts" (covered by the full-run
    # test); on page 2 it is an unexpected status and fails the run.
    assert manifest.status is RunStatus.FAILED
    assert manifest.error_summary is not None
    assert manifest.error_summary.category == "http_status_definitive"
    assert "contratos returned HTTP 404 for 99000000000303-1-000003/2026" in (
        manifest.error_summary.message
    )


def test_malformed_envelope_error_does_not_leak_payload(tmp_path: Path) -> None:
    fixtures = copy_fixtures(tmp_path)
    marker = "PESSOA-SENSIVEL-12345678901"
    broken = {"data": [{"niFornecedor": marker, "nomeRazaoSocialFornecedor": marker}]}
    (fixtures / "broken.json").write_text(json.dumps(broken))
    set_responses(
        fixtures,
        "/contratacoes/publicacao",
        listing_params(6, 1),
        [{"status": 200, "body": "broken.json"}],
    )
    data = tmp_path / "data"
    manifest, _ = ingest(settings_for(data), request_for("r1"), fixtures)

    assert manifest.error_summary is not None
    assert "totalRegistros: missing" in manifest.error_summary.message
    assert marker not in manifest.error_summary.message
    manifest_file = data / "manifests/source=pncp/runs/r1.json"
    assert marker not in manifest_file.read_text()


UNREGISTERED_ITEMS = "/api/pncp/v1/orgaos/99000000000101/compras/2026/11/itens"


def test_items_of_an_unregistered_procurement_are_counted_not_fatal(tmp_path: Path) -> None:
    fixtures = copy_fixtures(tmp_path)
    body = {"status": "404", "message": "Contratação não cadastrada.", "path": "/x/itens"}
    (fixtures / "itens_unregistered.json").write_text(json.dumps(body, ensure_ascii=False))
    set_responses(
        fixtures,
        UNREGISTERED_ITEMS,
        {"pagina": "1", "tamanhoPagina": "2"},
        [{"status": 404, "body": "itens_unregistered.json"}],
    )
    manifest, _ = ingest(settings_for(tmp_path / "data"), request_for("r1"), fixtures)
    # The listing is complete, so the window is covered; the procurement has no children.
    assert manifest.status is RunStatus.SUCCEEDED
    assert manifest.discovery.items_unregistered == 1
    assert manifest.discovery.items_unregistered_keys == ["99000000000101-1-000011/2026"]


def test_any_other_items_404_still_fails_the_run(tmp_path: Path) -> None:
    fixtures = copy_fixtures(tmp_path)
    body = {"status": "404", "message": "Recurso não encontrado."}
    (fixtures / "itens_other_404.json").write_text(json.dumps(body, ensure_ascii=False))
    set_responses(
        fixtures,
        UNREGISTERED_ITEMS,
        {"pagina": "1", "tamanhoPagina": "2"},
        [{"status": 404, "body": "itens_other_404.json"}],
    )
    manifest, _ = ingest(settings_for(tmp_path / "data"), request_for("r1"), fixtures)
    assert manifest.status is RunStatus.FAILED
    assert manifest.discovery.items_unregistered == 0
