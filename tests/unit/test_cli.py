import json
from pathlib import Path

import pytest
from pncp_testkit import SAMPLE

from procurement_intel.cli import main


def run(argv: list[str], capsys: pytest.CaptureFixture[str]) -> tuple[int, str]:
    code = main(argv)
    return code, capsys.readouterr().out


def test_pipeline_sample_then_quality_check(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    data_root = tmp_path / "sample"
    code, out = run(
        ["pipeline", "sample", "--fixtures-dir", str(SAMPLE), "--data-root", str(data_root)],
        capsys,
    )
    assert code == 0
    assert json.loads(out)["quality"]["passed"] is True

    monkeypatch.setenv("DATA_ROOT", str(data_root))
    code, out = run(["quality", "check", "--run-id", "sample"], capsys)
    assert code == 0
    assert json.loads(out)["failed"] == []


def test_quality_check_of_an_unknown_run_fails(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    monkeypatch.setenv("DATA_ROOT", str(tmp_path))
    code, out = run(["quality", "check", "--run-id", "nope"], capsys)
    assert code == 1
    assert json.loads(out)["failed"] == ["manifest_present"]


@pytest.mark.parametrize(
    "argv",
    [
        ["ingest", "pncp"],  # neither a range nor --incremental
        ["ingest", "pncp", "--incremental", "--limit", "1"],
        ["ingest", "pncp", "--from", "2026-09-10", "--to", "2026-09-01"],
        ["ingest", "pncp", "--from", "2026-09-10", "--to", "2999-01-01"],
        ["ingest", "pncp", "--incremental"],  # no watermark and no bootstrap --from
        ["ingest", "pncp", "--from", "2026-09-01", "--to", "2026-09-01", "--run-id", "../x"],
        ["bronze", "pncp", "--run-id", "missing"],
    ],
)
def test_invalid_requests_exit_2_without_network(
    argv: list[str], tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("DATA_ROOT", str(tmp_path))
    # Any network access would hit this unroutable URL and fail differently.
    monkeypatch.setenv("PNCP_CONSULTA_BASE_URL", "http://127.0.0.1:9")
    monkeypatch.setenv("PNCP_API_BASE_URL", "http://127.0.0.1:9")
    assert main(argv) == 2
