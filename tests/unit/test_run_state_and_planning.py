from datetime import UTC, date, datetime
from pathlib import Path

import pytest

from procurement_intel.ingestion.pncp.pipeline import (
    IngestRequest,
    InvalidRequestError,
    incremental_range,
    split_windows,
    unit_key,
    validate_range,
)
from procurement_intel.ingestion.run import (
    ManifestStore,
    RunManifest,
    RunMode,
    RunParameters,
    RunStatus,
    new_run_id,
    validate_run_id,
)
from procurement_intel.ingestion.state import Checkpoint, StateStore, WatermarkConflictError

NOW = datetime(2026, 9, 19, 12, 0, tzinfo=UTC)
TODAY = date(2026, 9, 22)


def test_date_range_validation() -> None:
    validate_range(date(2026, 9, 1), date(2026, 9, 1), today=TODAY)
    with pytest.raises(InvalidRequestError, match="after"):
        validate_range(date(2026, 9, 2), date(2026, 9, 1), today=TODAY)
    with pytest.raises(InvalidRequestError, match="future"):
        validate_range(date(2026, 9, 1), date(2026, 9, 23), today=TODAY)


def test_windows_cover_the_range_without_gaps() -> None:
    windows = split_windows(date(2026, 9, 1), date(2026, 9, 5), 2)
    assert windows == [
        (date(2026, 9, 1), date(2026, 9, 2)),
        (date(2026, 9, 3), date(2026, 9, 4)),
        (date(2026, 9, 5), date(2026, 9, 5)),
    ]
    assert unit_key(8, windows[0]) == "modalidade=8|2026-09-01..2026-09-02"


def test_incremental_requires_bootstrap_without_watermark() -> None:
    with pytest.raises(InvalidRequestError, match="--from"):
        incremental_range(
            watermark=None, bootstrap_from=None, date_to=None, overlap_days=2, today=TODAY
        )
    window = incremental_range(
        watermark=None, bootstrap_from=date(2026, 9, 15), date_to=None, overlap_days=2, today=TODAY
    )
    assert window == (date(2026, 9, 15), date(2026, 9, 21))  # up to yesterday


def test_incremental_restarts_with_overlap_after_the_watermark() -> None:
    window = incremental_range(
        watermark=date(2026, 9, 18), bootstrap_from=None, date_to=None, overlap_days=2, today=TODAY
    )
    assert window == (date(2026, 9, 17), date(2026, 9, 21))
    no_overlap = incremental_range(
        watermark=date(2026, 9, 18), bootstrap_from=None, date_to=None, overlap_days=0, today=TODAY
    )
    assert no_overlap == (date(2026, 9, 19), date(2026, 9, 21))


def test_incremental_up_to_date_and_bootstrap_misuse() -> None:
    assert (
        incremental_range(
            watermark=date(2026, 9, 21),
            bootstrap_from=None,
            date_to=None,
            overlap_days=0,
            today=TODAY,
        )
        is None
    )
    with pytest.raises(InvalidRequestError, match="first watermark"):
        incremental_range(
            watermark=date(2026, 9, 18),
            bootstrap_from=date(2026, 9, 1),
            date_to=None,
            overlap_days=2,
            today=TODAY,
        )


def test_scope_is_limited_by_limit_or_modalidade_filter() -> None:
    base = {"run_id": "r", "mode": RunMode.INCREMENTAL, "date_from": TODAY, "date_to": TODAY}
    assert IngestRequest(**base).scope == "full"  # type: ignore[arg-type]
    assert IngestRequest(**base, limit=3).scope == "limited"  # type: ignore[arg-type]
    assert IngestRequest(**base, modalidades=(8,)).scope == "limited"  # type: ignore[arg-type]


@pytest.mark.parametrize("bad", ["../etc", "a/b", "", ".hidden", "x" * 101, "run id"])
def test_run_ids_cannot_escape_the_data_root(bad: str) -> None:
    with pytest.raises(ValueError, match="invalid run id"):
        validate_run_id(bad)


def test_generated_run_ids_are_valid() -> None:
    run_id = new_run_id("pncp", NOW)
    assert run_id.startswith("pncp-20260919T120000Z-")
    assert validate_run_id(run_id) == run_id


def test_manifest_roundtrip_is_versioned(tmp_path: Path) -> None:
    store = ManifestStore(tmp_path, "pncp")
    manifest = RunManifest(
        run_id="r1",
        source="pncp",
        mode=RunMode.RANGE,
        scope="full",
        parameters=RunParameters(date_from=TODAY, date_to=TODAY),
        plan_fingerprint="f",
        status=RunStatus.RUNNING,
        started_at=NOW,
    )
    store.save(manifest)

    assert store.path("r1") == tmp_path / "manifests/source=pncp/runs/r1.json"
    assert store.load("r1") == manifest
    assert '"format_version": 1' in store.path("r1").read_text()
    assert store.load("missing") is None


def test_checkpoint_roundtrip(tmp_path: Path) -> None:
    state = StateStore(tmp_path, "pncp")
    checkpoint = Checkpoint(
        run_id="r1",
        source="pncp",
        plan_fingerprint="f",
        completed_units=["u1"],
        current_unit="u2",
        last_completed_page=3,
        enriched_keys=["k"],
        updated_at=NOW,
    )
    state.save_checkpoint(checkpoint)

    assert state.load_checkpoint("r1") == checkpoint
    assert state.load_checkpoint("other") is None


def test_watermark_only_moves_forward(tmp_path: Path) -> None:
    state = StateStore(tmp_path, "pncp")
    first = state.advance_watermark(date(2026, 9, 18), run_id="r1", now=NOW, expected_before=None)
    assert first is not None and first.value == date(2026, 9, 18)

    backwards = state.advance_watermark(
        date(2026, 9, 10), run_id="r2", now=NOW, expected_before=date(2026, 9, 18)
    )
    assert backwards is None
    loaded = state.load_watermark()
    assert loaded is not None and loaded.value == date(2026, 9, 18) and loaded.run_id == "r1"


def test_watermark_conflict_is_detected(tmp_path: Path) -> None:
    state = StateStore(tmp_path, "pncp")
    state.advance_watermark(date(2026, 9, 18), run_id="r1", now=NOW, expected_before=None)
    with pytest.raises(WatermarkConflictError):
        state.advance_watermark(date(2026, 9, 20), run_id="r2", now=NOW, expected_before=None)
