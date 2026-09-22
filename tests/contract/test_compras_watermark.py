"""Compras.gov.br Lei 14.133 watermark: it moves only up to the newest publication day with
records. The publication lag behind today is an observation, not a guarantee, so days that
were empty in every modalidade at the end of a window may simply not be published yet: they
never move the watermark and are read again by the next run. No network, no real sleeps."""

from datetime import UTC, date, datetime, timedelta
from pathlib import Path

import pytest
from comprasgov_testkit import (
    ITEMS,
    LISTING,
    bronze_content,
    listing_params,
    modern,
    publication_fixtures,
    published_id,
    settings_for,
)
from pncp_testkit import SAMPLE_DAY, ingest, request_for, set_responses
from pncp_testkit import copy_fixtures as copy_pncp_fixtures
from pncp_testkit import listing_params as pncp_listing_params
from pncp_testkit import settings_for as pncp_settings_for

from procurement_intel.ingestion.comprasgov import SOURCE
from procurement_intel.ingestion.comprasgov.bronze import build_bronze
from procurement_intel.ingestion.config import IngestionSettings
from procurement_intel.ingestion.engine import incremental_range
from procurement_intel.ingestion.fixtures import FixtureTransport
from procurement_intel.ingestion.run import RunManifest, RunMode, RunStatus
from procurement_intel.ingestion.state import Checkpoint, StateStore

D0, D1, D2, D3 = (date(2026, 9, 9) + timedelta(days=n) for n in range(4))
DAYS = (D0, D1, D2, D3)
NOW = datetime(2026, 9, 19, 12, 0, tzinfo=UTC)


def seeded(data_root: Path, **overrides: object) -> IngestionSettings:
    """Settings whose Compras.gov.br watermark already stands at D0."""
    settings = settings_for(data_root, **overrides)
    StateStore(data_root, SOURCE).advance_watermark(
        D0, run_id="seed", now=NOW, expected_before=None
    )
    return settings


def watermark(settings: IngestionSettings) -> date | None:
    current = StateStore(settings.data_root, SOURCE).load_watermark()
    return current.value if current else None


def incremental(
    settings: IngestionSettings,
    run_id: str,
    fixtures: Path,
    date_from: date = D1,
    date_to: date = D3,
) -> tuple[RunManifest, FixtureTransport]:
    return modern(
        settings,
        run_id,
        fixtures=fixtures,
        mode=RunMode.INCREMENTAL,
        date_from=date_from,
        date_to=date_to,
    )


def listing_calls(transport: FixtureTransport, day: date, modalidade: int = 6) -> int:
    return transport.calls[(LISTING, tuple(sorted(listing_params(modalidade, day=day).items())))]


def test_trailing_empty_days_do_not_move_the_watermark(tmp_path: Path) -> None:
    settings = seeded(tmp_path / "data")
    source = publication_fixtures(tmp_path / "source", DAYS, published=[D1])

    manifest, transport = incremental(settings, "a", source)

    assert manifest.status is RunStatus.SUCCEEDED
    # D2 and D3 were queried (every modalidade) and stay recorded as queried...
    assert listing_calls(transport, D3, modalidade=1) == 1
    assert (manifest.parameters.date_to, manifest.effective_to) == (D3, D3)
    # ...but only D1 is confirmed, so the watermark stops there.
    assert manifest.watermark_candidate == D1
    assert (manifest.watermark_before, manifest.watermark_after) == (D0, D1)
    assert manifest.watermark_advanced is True
    assert manifest.watermark_note == (
        "publication confirmed through 2026-09-10 only: "
        "2026-09-11..2026-09-12 is read again by the next run"
    )
    assert watermark(settings) == D1


def test_a_run_with_only_empty_days_succeeds_without_moving_the_watermark(
    tmp_path: Path,
) -> None:
    settings = seeded(tmp_path / "data")
    source = publication_fixtures(tmp_path / "source", DAYS, published=[])

    manifest, _ = incremental(settings, "b", source)

    assert manifest.status is RunStatus.SUCCEEDED
    assert manifest.error_summary is None
    assert (manifest.parameters.date_from, manifest.parameters.date_to) == (D1, D3)
    assert (manifest.effective_from, manifest.effective_to) == (D1, D3)
    assert manifest.watermark_candidate is None
    assert (manifest.watermark_before, manifest.watermark_after) == (D0, D0)
    assert manifest.watermark_advanced is False
    assert manifest.watermark_note is not None
    assert manifest.watermark_note.startswith("no confirmed publication horizon")
    assert watermark(settings) == D0


def test_an_empty_day_before_a_day_with_records_is_covered(tmp_path: Path) -> None:
    settings = seeded(tmp_path / "data")
    source = publication_fixtures(tmp_path / "source", DAYS, published=[D1, D3])

    manifest, _ = incremental(settings, "c", source)

    assert manifest.status is RunStatus.SUCCEEDED
    assert manifest.watermark_candidate == D3
    assert (manifest.watermark_after, manifest.watermark_advanced) == (D3, True)
    assert manifest.watermark_note is None
    assert watermark(settings) == D3


def test_days_published_late_are_read_again_and_then_move_the_watermark(
    tmp_path: Path,
) -> None:
    settings = seeded(tmp_path / "data")
    first, _ = incremental(
        settings, "run-1", publication_fixtures(tmp_path / "early", DAYS, published=[D1])
    )
    assert (first.watermark_after, watermark(settings)) == (D1, D1)

    # The next incremental window starts from the confirmed day (minus overlap), so D2 and
    # D3 are asked again; by then the source has published them.
    window = incremental_range(
        watermark=D1,
        bootstrap_from=None,
        date_to=None,
        overlap_days=settings.comprasgov_overlap_days,
        today=D3 + timedelta(days=settings.comprasgov_publication_lag_days),
        lag_days=settings.comprasgov_publication_lag_days,
    )
    assert window == (D0, D3)
    caught_up = publication_fixtures(tmp_path / "late", DAYS, published=[D1, D2, D3])
    second, transport = incremental(settings, "run-2", caught_up, *window)

    assert second.status is RunStatus.SUCCEEDED
    assert listing_calls(transport, D2) == listing_calls(transport, D3) == 1
    assert second.watermark_candidate == D3
    assert (second.watermark_before, second.watermark_after) == (D1, D3)
    assert watermark(settings) == D3

    # No duplicate logical records: each procurement once per run, and the one read by
    # both runs (overlap) is the same record (same key, same record hash).
    for run_id in ("run-1", "run-2"):
        assert build_bronze(settings.data_root, run_id).status is RunStatus.SUCCEEDED
    one = bronze_content(settings.data_root, "run-1")["modern_procurements"]
    two = bronze_content(settings.data_root, "run-2")["modern_procurements"]
    assert [key for key, _ in one] == [published_id(D1)]
    assert [key for key, _ in two] == sorted(published_id(day) for day in (D1, D2, D3))
    assert set(one) <= set(two)
    both = set(one) | set(two)
    assert len({key for key, _ in both}) == len(both) == 3


def test_a_failure_after_a_day_with_records_keeps_the_watermark(tmp_path: Path) -> None:
    settings = seeded(tmp_path / "data", http_max_attempts=2)
    source = publication_fixtures(tmp_path / "source", DAYS, published=[D1, D2])
    set_responses(source, LISTING, listing_params(1, day=D3), [{"status": 503}])

    manifest, _ = incremental(settings, "e", source)

    assert manifest.status is RunStatus.FAILED
    assert manifest.error_summary is not None
    assert manifest.watermark_candidate is None
    assert (manifest.watermark_before, manifest.watermark_after) == (D0, D0)
    assert manifest.watermark_advanced is False
    assert watermark(settings) == D0
    # The evidence already seen is kept for a resume, never used by the failed run.
    checkpoint = StateStore(settings.data_root, SOURCE).load_checkpoint("e")
    assert checkpoint is not None and checkpoint.publication_confirmed_to == D2


@pytest.mark.parametrize(
    ("path", "params"),
    [
        # After every unit of D1 and D2 completed: a resume never reads them again, so the
        # confirmed day must come from the checkpoint.
        (LISTING, listing_params(1, day=D3)),
        # While enriching D2's procurement: a resume re-reads its stored listing page.
        (ITEMS, {"tipo": "idCompra", "codigo": published_id(D2)}),
    ],
)
def test_a_resumed_run_matches_a_continuous_one(
    tmp_path: Path, path: str, params: dict[str, str]
) -> None:
    reference = seeded(tmp_path / "reference")
    continuous, _ = incremental(
        reference, "f", publication_fixtures(tmp_path / "healthy", DAYS, published=[D1, D2])
    )
    assert continuous.status is RunStatus.SUCCEEDED

    settings = seeded(tmp_path / "data", http_max_attempts=2)
    broken = publication_fixtures(tmp_path / "broken", DAYS, published=[D1, D2])
    set_responses(broken, path, params, [{"status": 503}])
    failed, _ = incremental(settings, "f", broken)
    assert failed.status is RunStatus.FAILED
    assert watermark(settings) == D0

    resumed, transport = incremental(settings, "f", tmp_path / "healthy")
    assert resumed.status is RunStatus.SUCCEEDED
    assert listing_calls(transport, D1) == 0  # completed units are not read again
    assert resumed.watermark_candidate == continuous.watermark_candidate == D2
    assert resumed.watermark_after == continuous.watermark_after == D2
    assert watermark(settings) == watermark(reference) == D2
    assert resumed.watermark_note == continuous.watermark_note
    assert resumed.raw is not None and continuous.raw is not None
    assert resumed.raw.digest == continuous.raw.digest
    build_bronze(settings.data_root, "f")
    build_bronze(reference.data_root, "f")
    assert bronze_content(settings.data_root, "f") == bronze_content(reference.data_root, "f")


def test_pncp_keeps_moving_the_watermark_to_the_end_of_the_window(tmp_path: Path) -> None:
    # The rule is Compras.gov.br's (unguaranteed replication lag): PNCP publishes directly,
    # and an incremental run whose every listing is empty still covers its window.
    fixtures = copy_pncp_fixtures(tmp_path, "pncp")
    for code in (3, 6, 8):
        set_responses(
            fixtures, "/contratacoes/publicacao", pncp_listing_params(code, 1), [{"status": 204}]
        )
    manifest, _ = ingest(
        pncp_settings_for(tmp_path / "data"), request_for("p", RunMode.INCREMENTAL), fixtures
    )
    assert manifest.status is RunStatus.SUCCEEDED
    assert manifest.discovery.procurements_listed == 0
    assert manifest.watermark_candidate == SAMPLE_DAY
    assert (manifest.watermark_after, manifest.watermark_advanced) == (SAMPLE_DAY, True)
    assert manifest.watermark_note is None


def test_manifests_and_checkpoints_without_the_new_fields_still_load(tmp_path: Path) -> None:
    settings = seeded(tmp_path / "data")
    manifest, _ = incremental(
        settings, "old", publication_fixtures(tmp_path / "source", DAYS, published=[D1])
    )
    stage2 = manifest.model_dump(mode="json")
    for field in ("watermark_candidate", "watermark_note"):
        del stage2[field]
    assert RunManifest.model_validate(stage2).watermark_candidate is None
    checkpoint = StateStore(settings.data_root, SOURCE).load_checkpoint("old")
    assert checkpoint is not None
    stored = checkpoint.model_dump(mode="json")
    del stored["publication_confirmed_to"]
    assert Checkpoint.model_validate(stored).publication_confirmed_to is None
