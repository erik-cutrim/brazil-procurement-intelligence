"""The daily refresh: step order, bootstrap, skips, stop on failure, single run."""

import json
from collections.abc import Sequence
from datetime import UTC, date, datetime
from pathlib import Path

import pytest

from procurement_intel.refresh import (
    RefreshLockedError,
    RefreshOptions,
    refresh_lock,
    run_refresh,
)

NOW = datetime(2026, 12, 1, 3, 0, tzinfo=UTC)
STAMP = "20261201T030000Z"


class FakeCli:
    """Records each command; ingestion commands leave the files a real run would."""

    def __init__(self, root: Path, *, fail: str | None = None, empty: str | None = None) -> None:
        self.root = root
        self.fail = fail
        self.empty = empty
        self.calls: list[list[str]] = []

    def __call__(self, argv: Sequence[str]) -> int:
        argv = list(argv)
        self.calls.append(argv)
        if self.fail and argv[0] == self.fail:
            return 1
        if argv[:1] == ["ingest"] and argv[1] in {"pncp", "compras"}:
            source = "pncp" if argv[1] == "pncp" else "comprasgov"
            if source != self.empty:
                run_id = argv[argv.index("--run-id") + 1]
                path = self.root / "manifests" / f"source={source}" / "runs" / f"{run_id}.json"
                path.parent.mkdir(parents=True, exist_ok=True)
                path.write_text("{}")
        if argv[:2] == ["ingest", "cnpj"]:
            path = self.root / "manifests" / "source=cnpj" / "releases" / "2026-11.json"
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text(json.dumps({"status": "succeeded"}))
        return 0


def options() -> RefreshOptions:
    return RefreshOptions(bootstrap_from=date(2026, 11, 24))


def test_full_refresh_runs_every_step_in_order(tmp_path: Path) -> None:
    cli = FakeCli(tmp_path)
    report = run_refresh(tmp_path, options(), cli, wall_clock=lambda: NOW)
    assert report.status == "succeeded"
    assert [c[:2] for c in cli.calls] == [
        ["ingest", "pncp"],
        ["bronze", "pncp"],
        ["quality", "check"],
        ["ingest", "compras"],
        ["bronze", "compras"],
        ["quality", "check"],
        ["ingest", "cnpj"],
        ["bronze", "cnpj"],
        ["silver", "build"],
        ["gold", "build"],
        ["embed", "--gold-run"],
        ["publish", "--gold-run"],
    ]
    # No watermark yet: both sources bootstrap from the given day.
    assert cli.calls[0][-2:] == ["--from", "2026-11-24"]
    assert cli.calls[7][2:4] == ["--release", "2026-11"]
    assert cli.calls[-1] == [
        "publish",
        "--gold-run",
        f"gold-{STAMP}",
        "--vector-index",
        "exact",
        "--embedding-model",
        "e5-small",
    ]
    assert report.runs == {
        "pncp": f"pncp-{STAMP}",
        "comprasgov": f"comprasgov-{STAMP}",
        "cnpj": f"cnpj-{STAMP}",
        "silver": f"silver-{STAMP}",
        "gold": f"gold-{STAMP}",
    }
    saved = tmp_path / "manifests" / "refresh" / f"refresh-{STAMP}.json"
    assert json.loads(saved.read_text())["status"] == "succeeded"
    assert not (tmp_path / "locks" / "refresh.lock").exists()


def test_a_source_with_nothing_new_is_skipped(tmp_path: Path) -> None:
    watermark = tmp_path / "manifests" / "source=comprasgov" / "watermark.json"
    watermark.parent.mkdir(parents=True)
    watermark.write_text("{}")
    cli = FakeCli(tmp_path, empty="comprasgov")
    report = run_refresh(tmp_path, options(), cli, wall_clock=lambda: NOW)
    assert report.status == "succeeded"
    compras_ingest = next(c for c in cli.calls if c[:2] == ["ingest", "compras"])
    assert "--from" not in compras_ingest  # it has a watermark
    assert ["bronze", "compras"] not in [c[:2] for c in cli.calls]
    assert any(s.skipped == "nothing new to ingest" for s in report.steps)


def test_a_failed_step_stops_before_publication(tmp_path: Path) -> None:
    cli = FakeCli(tmp_path, fail="gold")
    report = run_refresh(tmp_path, options(), cli, wall_clock=lambda: NOW)
    assert report.status == "failed"
    assert cli.calls[-1][:2] == ["gold", "build"]
    assert "gold" not in report.runs
    assert not (tmp_path / "locks" / "refresh.lock").exists()


def test_one_refresh_at_a_time(tmp_path: Path) -> None:
    with refresh_lock(tmp_path), pytest.raises(RefreshLockedError, match="another refresh"):
        run_refresh(tmp_path, options(), FakeCli(tmp_path), wall_clock=lambda: NOW)
