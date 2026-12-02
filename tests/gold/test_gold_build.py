"""Gold build: dbt models and data tests over the sample Silver run, promotion gate."""

import shutil
from pathlib import Path
from typing import Any

import duckdb
import pytest

from procurement_intel.gold.build import DEFAULT_PROJECT, build_gold_run, load_gold
from procurement_intel.ingestion.run import RunStatus

MARTS = {
    "agg_monthly",
    "award_price_position",
    "dim_buyer",
    "dim_supplier",
    "fct_award",
    "fct_contract",
    "fct_procurement",
    "fct_procurement_item",
    "price_reference",
    "search_document",
    "signal",
    "source_provenance",
}


def rows(root: Path, mart: str, run_id: str = "sample") -> list[dict[str, Any]]:
    path = root / "gold" / f"run_id={run_id}" / f"{mart}.parquet"
    relation = duckdb.sql(f"select * from read_parquet('{path}')")  # noqa: S608 - test path
    return [dict(zip(relation.columns, row, strict=True)) for row in relation.fetchall()]


def test_sample_gold_is_promoted_with_every_mart_and_test(sample_root: Path) -> None:
    manifest = load_gold(sample_root, "sample")
    assert manifest is not None
    assert manifest.status is RunStatus.SUCCEEDED
    assert manifest.silver_run_id == "sample"
    assert set(manifest.outputs) == MARTS
    assert manifest.dbt.failed == []
    assert manifest.dbt.models >= len(MARTS)
    assert manifest.dbt.tests >= 30
    assert (sample_root / "quality" / "gold" / "run_id=sample" / "run_results.json").exists()


def test_procurement_mart_links_to_the_official_portal(sample_root: Path) -> None:
    procurements = {p["pncp_control_number"]: p for p in rows(sample_root, "fct_procurement")}
    merged = procurements["99000000000101-1-000012/2026"]
    assert merged["portal_url"] == "https://pncp.gov.br/app/editais/99000000000101/2026/12"
    assert merged["buyer_entity_name"] == "ORGAO PUBLICO SINTETICO A"
    assert merged["items_count"] == 2


def test_inactive_supplier_signal_is_explained_from_registry_facts(sample_root: Path) -> None:
    signals = rows(sample_root, "signal")
    inactive = [s for s in signals if s["signal_type"] == "inactive_supplier"]
    assert inactive
    assert all(s["severity"] == "high" for s in inactive)
    assert all("INAPTA desde 02/01/2025" in s["explanation"] for s in inactive)
    # Three comparables are too few for a price signal (minimum 5).
    assert not [s for s in signals if s["signal_type"] == "price_outlier"]


def test_price_groups_keep_units_apart(sample_root: Path) -> None:
    groups = rows(sample_root, "price_reference")
    keys = [(g["basis"], g["group_key"], g["unit_normalized"]) for g in groups]
    assert len(keys) == len(set(keys))
    assert all(g["unit_normalized"] for g in groups)


def test_a_failing_data_test_rejects_the_whole_run(sample_root: Path, tmp_path: Path) -> None:
    project = tmp_path / "gold-project"
    shutil.copytree(DEFAULT_PROJECT, project, ignore=shutil.ignore_patterns("target", "logs"))
    (project / "tests" / "always_fails.sql").write_text("select 1 as failure\n")
    manifest = build_gold_run(
        sample_root, run_id="gold-gate-check", silver_run_id="sample", project=project
    )
    assert manifest.status is RunStatus.FAILED
    assert any("always_fails" in failed for failed in manifest.dbt.failed)
    assert manifest.location == "gold/_rejected/run_id=gold-gate-check"
    assert not (sample_root / "gold" / "run_id=gold-gate-check").exists()


def test_unknown_silver_run_is_refused(sample_root: Path) -> None:
    with pytest.raises(ValueError, match="not a promoted, succeeded run"):
        build_gold_run(sample_root, run_id="gold-x", silver_run_id="nope")


def test_relative_data_root_still_records_dbt_results(
    sample_root: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.chdir(sample_root.parent)
    manifest = build_gold_run(
        Path(sample_root.name), run_id="gold-relative", silver_run_id="sample"
    )
    assert manifest.status is RunStatus.SUCCEEDED
    assert manifest.dbt.models >= len(MARTS)
    assert (sample_root / "quality" / "gold" / "run_id=gold-relative" / "run_results.json").exists()


def test_an_empty_mart_is_a_zero_row_parquet(tmp_path: Path) -> None:
    import pyarrow as pa
    import pyarrow.parquet as pq

    from procurement_intel.gold.build import normalise_empty_mart

    schema = pa.schema([("contract_id", pa.string()), ("global_value", pa.decimal128(38, 10))])
    marker = tmp_path / "fct_contract.parquet"  # what dbt-duckdb writes for an empty model
    pq.write_table(pa.table({"contract_id": [None], "global_value": [None]}, schema=schema), marker)
    assert normalise_empty_mart(marker)
    rewritten = pq.read_table(marker)
    assert rewritten.num_rows == 0
    assert rewritten.schema == schema
    real = tmp_path / "real.parquet"
    pq.write_table(pa.table({"contract_id": ["k"], "global_value": [None]}, schema=schema), real)
    assert not normalise_empty_mart(real)
