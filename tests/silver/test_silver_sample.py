"""The offline sample pipeline end to end: PNCP + Compras.gov.br -> Spark canonical Silver."""

import json
import shutil
from decimal import Decimal
from pathlib import Path
from typing import Any

import pyarrow.parquet as pq
import pytest
from comprasgov_testkit import CSV_FILES, settings_for

from procurement_intel.ingestion.comprasgov.bronze import build_bronze
from procurement_intel.ingestion.comprasgov.csv_import import CsvImportRequest, import_csv
from procurement_intel.ingestion.run import ManifestStore, RunMode, RunStatus
from procurement_intel.silver.build import SilverRequest, build_silver_run, load_manifest
from procurement_intel.silver.inputs import SAMPLE_MARKER

SAMPLE_INPUTS = [
    ("pncp", "sample"),
    ("comprasgov", "sample-modern"),
    ("comprasgov", "sample-legacy"),
    ("comprasgov", "sample-catalog-material"),
    ("comprasgov", "sample-catalog-service"),
    ("comprasgov", "sample-csv-contratacoes"),
    ("comprasgov", "sample-csv-itens"),
    ("comprasgov", "sample-csv-resultados"),
]
CTRL = "99000000000101-1-000012/2026"


def table(root: Path, entity: str, run_id: str = "sample") -> list[dict[str, Any]]:
    rows: list[dict[str, Any]] = pq.read_table(
        root / "silver" / f"run_id={run_id}" / f"entity={entity}"
    ).to_pylist()
    return rows


def report(root: Path, run_id: str = "sample") -> dict[str, Any]:
    path = root / "quality" / "silver" / f"run_id={run_id}" / "report.json"
    loaded: dict[str, Any] = json.loads(path.read_text(encoding="utf-8"))
    return loaded


def test_sample_silver_passes_every_gate_and_reports_everything(sample_root: Path) -> None:
    manifest = load_manifest(sample_root, "sample")
    assert manifest is not None
    assert manifest.status is RunStatus.SUCCEEDED
    assert manifest.kind == "sample"
    assert manifest.location == "silver/run_id=sample"
    assert not (sample_root / "silver" / "_staging" / "run_id=sample").exists()
    data = report(sample_root)
    for key in (
        "status",
        "silver_run_id",
        "inputs",
        "schema_version",
        "row_counts",
        "source_counts",
        "cross_source_matches",
        "duplicate_canonical_ids",
        "orphans",
        "missing_required_provenance",
        "identity_conflicts",
        "non_identity_conflicts",
        "quarantine_counts",
        "catalog_linkage",
        "non_corporate_suppliers",
        "logical_digests",
        "spark_version",
        "started_at",
        "finished_at",
    ):
        assert key in data, key
    assert data["status"] == "succeeded"
    assert data["gates_failed"] == []
    assert data["spark_version"] == "4.0.4"
    assert all(i["mode"] == "sample" for i in data["inputs"])
    assert {i["run_id"] for i in data["inputs"]} == {run for _, run in SAMPLE_INPUTS}
    assert data["quarantine_counts"]["total"] > 0  # PNCP and Compras quarantined records


def test_same_pncp_control_number_is_one_procurement_with_two_provenance_rows(
    sample_root: Path,
) -> None:
    procurements = {p["canonical_key"]: p for p in table(sample_root, "procurement")}
    merged = procurements[f"pncp:{CTRL}"]
    assert merged["source_count"] == 2
    assert merged["source_system"] == "pncp"
    provenance = [
        p
        for p in table(sample_root, "source_provenance")
        if p["canonical_id"] == merged["procurement_id"]
    ]
    assert sorted(p["source_system"] for p in provenance) == ["comprasgov", "pncp"]
    assert {p["source_run_id"] for p in provenance} == {"sample", "sample-modern"}
    assert all(p["raw_artifact"] and p["raw_sha256"] for p in provenance)


def test_items_and_results_merge_only_by_explicit_keys(sample_root: Path) -> None:
    items = {i["canonical_key"]: i for i in table(sample_root, "procurement_item")}
    assert items[f"pncp:{CTRL}#item=1"]["source_count"] == 2
    assert items[f"pncp:{CTRL}#item=2"]["source_count"] == 2
    awards = {a["canonical_key"]: a for a in table(sample_root, "award_result")}
    assert awards[f"pncp:{CTRL}#item=2#result=1"]["source_count"] == 2
    assert awards[f"pncp:{CTRL}#item=2#result=2"]["source_count"] == 2
    data = report(sample_root)
    assert data["cross_source_matches"]["procurement"]["pncp_and_comprasgov"] == 1
    assert data["cross_source_matches"]["procurement_item"]["pncp_and_comprasgov"] == 2
    assert data["cross_source_matches"]["award_result"]["pncp_and_comprasgov"] == 2


def test_legacy_without_cross_reference_stays_separate(sample_root: Path) -> None:
    procurements = {p["canonical_key"]: p for p in table(sample_root, "procurement")}
    legacy = procurements["comprasgov:legacy:99003005000012023"]
    assert legacy["source_count"] == 1
    assert legacy["pncp_control_number"] is None
    assert legacy["modality_code_system"] == "siasg_legacy"
    buyers = {b["canonical_key"] for b in table(sample_root, "buyer")}
    assert "comprasgov:uasg:990030" in buyers
    assert report(sample_root)["cross_source_matches"]["procurement"]["legacy_standalone"] == 1


def test_pncp_precedence_complement_and_conflict(sample_root: Path) -> None:
    items = {i["canonical_key"]: i for i in table(sample_root, "procurement_item")}
    stapler = items[f"pncp:{CTRL}#item=2"]
    assert str(stapler["estimated_unit_price"]) == "47.5000000000"  # PNCP kept, not 47.9
    paper = items[f"pncp:{CTRL}#item=1"]
    assert paper["catalog_code"] == "M:150000"  # only Compras had the catalogue code
    procurement = next(
        p for p in table(sample_root, "procurement") if p["canonical_key"] == f"pncp:{CTRL}"
    )
    assert procurement["opening_at"] is not None  # PNCP null, filled by Compras
    assert procurement["closing_at"] is not None  # likewise
    data = report(sample_root)
    assert data["non_identity_conflicts"]["by_entity_field"] == {
        "procurement_item.estimated_unit_price": 1
    }
    assert data["complementary_fills"] == {
        "procurement.closing_at": 1,
        "procurement.opening_at": 1,
        "procurement_item.catalog_code": 1,
    }


def test_catalog_linkage_is_exact_and_reported(sample_root: Path) -> None:
    linkage = report(sample_root)["catalog_linkage"]
    assert linkage["items_with_catalog_code"] == 4
    assert linkage["items_linked_to_catalog"] == 3
    assert linkage["items_referencing_missing_code"] == {"material": 0, "service": 1}
    assert linkage["items_without_catalog_code"] == 4
    assert linkage["snapshot_declared_complete"] == {"material": False, "service": False}
    gates = {g["name"]: g for g in report(sample_root)["gates"]}
    assert gates["catalog_references_partial_snapshot"]["severity"] == "warning"


def test_natural_persons_are_not_a_searchable_dimension(sample_root: Path) -> None:
    suppliers = table(sample_root, "supplier")
    assert all(s["canonical_key"].startswith("cnpj:") for s in suppliers)
    assert {s["cnpj"] for s in suppliers} == {
        "99000000000404",
        "99000000000505",
        "99000000000606",
        "99000000000808",
    }
    pf_awards = [a for a in table(sample_root, "award_result") if a["supplier_type"] == "PF"]
    assert len(pf_awards) == 2 and all(a["supplier_id"] is None for a in pf_awards)
    assert report(sample_root)["non_corporate_suppliers"]["awards_to_natural_persons"] == 2
    for entity_dir in (sample_root / "silver" / "run_id=sample").iterdir():
        text = json.dumps(pq.read_table(entity_dir).to_pylist(), default=str)
        assert "99999999999" not in text, entity_dir.name
        assert "PESSOA FISICA" not in text, entity_dir.name


def test_supplier_seen_by_both_sources_is_one_legal_person(sample_root: Path) -> None:
    suppliers = {s["canonical_key"]: s for s in table(sample_root, "supplier")}
    assert suppliers["cnpj:99000000000404"]["source_count"] == 2


def test_contracts_come_from_pncp_only(sample_root: Path) -> None:
    contracts = table(sample_root, "contract")
    assert len(contracts) == 2
    assert all(c["source_system"] == "pncp" and c["source_count"] == 1 for c in contracts)
    provenance = [
        p for p in table(sample_root, "source_provenance") if p["entity_type"] == "contract"
    ]
    assert {p["source_entity"] for p in provenance} == {"contracts"}


def test_same_inputs_give_the_same_logical_dataset(sample_root: Path) -> None:
    rerun = build_silver_run(
        sample_root,
        SilverRequest(run_id="sample-rerun", inputs=SAMPLE_INPUTS, sample=True, cnpj_scan="sample"),
    )
    assert rerun.status is RunStatus.SUCCEEDED
    first = load_manifest(sample_root, "sample")
    assert first is not None
    assert {k: v.logical_digest for k, v in rerun.outputs.items()} == {
        k: v.logical_digest for k, v in first.outputs.items()
    }
    ids = sorted(p["procurement_id"] for p in table(sample_root, "procurement"))
    assert ids == sorted(
        p["procurement_id"] for p in table(sample_root, "procurement", "sample-rerun")
    )


def test_production_build_refuses_sample_runs(sample_root: Path) -> None:
    manifest = build_silver_run(
        sample_root, SilverRequest(run_id="prod-from-sample", inputs=SAMPLE_INPUTS)
    )
    assert manifest.status is RunStatus.FAILED
    assert manifest.gates_failed == ["inputs_eligible"]
    assert manifest.error_summary is not None
    assert "sample/fixture runs never feed a production build" in manifest.error_summary.message
    assert not (sample_root / "silver" / "run_id=prod-from-sample").exists()


def test_partial_and_failed_runs_are_ineligible(sample_root: Path, tmp_path: Path) -> None:
    root = tmp_path / "data"
    shutil.copytree(sample_root, root)
    manifests = ManifestStore(root, "pncp")
    manifest = manifests.load("sample")
    assert manifest is not None
    manifest.status = RunStatus.FAILED
    manifests.save(manifest)
    result = build_silver_run(root, SilverRequest(run_id="x", inputs=SAMPLE_INPUTS, sample=True))
    assert result.status is RunStatus.FAILED
    assert (
        result.error_summary is not None
        and "pncp:sample: ingestion is failed" in result.error_summary.message
    )

    manifest.status = RunStatus.SUCCEEDED
    manifest.mode = RunMode.RANGE
    manifest.scope = "limited"
    manifests.save(manifest)
    result = build_silver_run(root, SilverRequest(run_id="y", inputs=[("pncp", "sample")]))
    assert result.status is RunStatus.FAILED
    assert result.error_summary is not None and "partial run" in result.error_summary.message


def test_a_failed_gate_never_promotes_the_run(sample_root: Path, tmp_path: Path) -> None:
    # Two Compras records claiming the same PNCP control number: an identity conflict.
    root = tmp_path / "conflict"
    root.mkdir()
    (root / SAMPLE_MARKER).write_text("test\n", encoding="utf-8")
    lines = CSV_FILES["contratacoes"].read_text(encoding="utf-8").splitlines()
    current = lines[2]
    twin = current.replace("09002106000212026", "09002106000992026", 1)
    conflicting = tmp_path / "conflicting.csv"
    conflicting.write_text("\n".join([lines[0], current, twin]) + "\n", encoding="utf-8")
    import_csv(
        settings_for(root),
        CsvImportRequest(
            run_id="twins", dataset="contratacoes", file=conflicting, mode=RunMode.SAMPLE
        ),
    )
    build_bronze(root, "twins")
    manifest = build_silver_run(
        root, SilverRequest(run_id="blocked", inputs=[("comprasgov", "twins")], sample=True)
    )
    assert manifest.status is RunStatus.FAILED
    assert "identity_conflicts" in manifest.gates_failed
    assert not (root / "silver" / "run_id=blocked").exists()
    assert (root / "silver" / "_rejected" / "run_id=blocked").exists()
    data = report(root, "blocked")
    assert data["identity_conflicts"]["by_rule"] == {"duplicate_source_records": 1}
    assert data["status"] == "failed"


def test_promoted_runs_are_immutable(sample_root: Path) -> None:
    with pytest.raises(FileExistsError, match="immutable"):
        build_silver_run(
            sample_root, SilverRequest(run_id="sample", inputs=SAMPLE_INPUTS, sample=True)
        )


def test_a_build_error_is_recorded_and_nothing_is_promoted(
    sample_root: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import procurement_intel.silver.transform as transform

    def explode(bronze: object) -> object:
        raise RuntimeError("synthetic failure inside the Spark job")

    monkeypatch.setattr(transform, "build_silver", explode)
    manifest = build_silver_run(
        sample_root, SilverRequest(run_id="boom", inputs=SAMPLE_INPUTS, sample=True)
    )
    assert manifest.status is RunStatus.FAILED
    assert manifest.gates_failed == ["build_completed"]
    assert manifest.error_summary is not None
    assert manifest.error_summary.category == "build_error"
    assert not (sample_root / "silver" / "run_id=boom").exists()
    assert report(sample_root, "boom")["status"] == "failed"


def test_descriptive_fields_follow_source_precedence(sample_root: Path) -> None:
    procurements = {p["canonical_key"]: p for p in table(sample_root, "procurement")}
    merged = procurements[f"pncp:{CTRL}"]
    assert merged["object_description"] == "Aquisição sintética de material de teste nº 12"
    assert merged["estimated_total_value"] == Decimal("1200")
    assert merged["awarded_total_value"] == Decimal("1150")
    assert merged["dispute_mode_name"] == "Não se aplica"
    # Equal amounts written differently by each source (1200 vs 1200.00) are not conflicts.
    conflicts = pq.read_table(
        sample_root / "quality" / "silver" / "run_id=sample" / "diagnostics" / "value_conflicts"
    ).to_pylist()
    assert not [
        c
        for c in conflicts
        if c["canonical_key"] == f"pncp:{CTRL}" and c["field"] == "estimated_total_value"
    ]
    contracts = table(sample_root, "contract")
    assert {c["object_description"] for c in contracts} == {
        "Objeto sintético de contrato para testes"
    }
    buyers = {b["canonical_key"]: b for b in table(sample_root, "buyer")}
    # Units seen in procurements carry their municipality; contract-only units do not.
    assert buyers["unit:99000000000101:90011"]["municipality_name"] == "Brasília"
    assert buyers["unit:99000000000101:90011"]["sphere_code"] == "M"
    assert buyers["unit:99000000000101:90001"]["municipality_name"] is None
    assert {b["ibge_code"] for k, b in buyers.items() if k.startswith("unit:")} == {"5300108"}
