import json
from pathlib import Path

import httpx2
import pytest

from procurement_intel.cli import main


def run(argv: list[str], capsys: pytest.CaptureFixture[str]) -> tuple[int, str]:
    code = main(argv)
    return code, capsys.readouterr().out


def test_pipeline_sample_then_quality_checks(
    sample_root: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    # `sample_root` ran `procintel pipeline sample` (exit 0) once for the session.
    monkeypatch.setenv("DATA_ROOT", str(sample_root))
    code, out = run(["quality", "check", "--run-id", "sample"], capsys)
    assert code == 0
    assert json.loads(out)["failed"] == []
    for run_id in ("sample-modern", "sample-legacy", "sample-csv-itens", "sample-catalog-service"):
        code, out = run(["quality", "check", "--source", "comprasgov", "--run-id", run_id], capsys)
        assert code == 0, out
    code, out = run(["silver", "quality", "--run-id", "sample"], capsys)
    assert code == 0
    payload = json.loads(out)
    assert payload["status"] == "succeeded"
    assert payload["gates_failed"] == []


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
        ["ingest", "compras"],
        ["ingest", "compras", "--incremental", "--modalidade", "6"],
        ["ingest", "compras", "--from", "2026-09-10", "--to", "2026-09-01"],
        ["ingest", "compras", "--from", "2026-09-01", "--to", "2026-09-01", "--modalidade", "99"],
        ["ingest", "compras-legacy", "--from", "2023-12-05", "--to", "2023-12-04"],
        ["import", "compras-csv", "--dataset", "itens", "--file", "missing.csv"],
        ["bronze", "compras", "--run-id", "missing"],
        ["silver", "build", "--input", "nosource:run"],
        ["silver", "quality", "--run-id", "missing"],
    ],
)
def test_invalid_requests_exit_2_without_network(
    argv: list[str], tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("DATA_ROOT", str(tmp_path))
    # Any network access would hit this unroutable URL and fail differently.
    monkeypatch.setenv("PNCP_CONSULTA_BASE_URL", "http://127.0.0.1:9")
    monkeypatch.setenv("PNCP_API_BASE_URL", "http://127.0.0.1:9")

    async def no_network(*args: object, **kwargs: object) -> None:
        raise AssertionError("an invalid request must never reach the network")

    monkeypatch.setattr(httpx2.AsyncClient, "send", no_network)
    assert main(argv) == 2
