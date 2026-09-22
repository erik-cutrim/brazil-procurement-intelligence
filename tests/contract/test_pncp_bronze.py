"""Bronze output: Parquet/ZSTD, schema, types, provenance, determinism, quarantine."""

import json
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from pncp_testkit import SAMPLE, ingest, request_for, settings_for

from procurement_intel.ingestion.files import sha256_file
from procurement_intel.ingestion.pncp.bronze import (
    ENTITIES,
    QUARANTINE_SCHEMA,
    REQUIRED_PROVENANCE,
    bronze_schema,
    build_bronze,
)
from procurement_intel.ingestion.pncp.quality import check_run
from procurement_intel.ingestion.pncp.sample import run_sample
from procurement_intel.ingestion.run import RunManifest


@pytest.fixture
def built(tmp_path: Path) -> tuple[Path, RunManifest]:
    ingest(settings_for(tmp_path), request_for("r1"))
    return tmp_path, build_bronze(tmp_path, "r1")


def entity_table(data_root: Path, entity: str) -> pa.Table:
    return pq.read_table(
        next((data_root / "bronze").glob(f"source=pncp/entity={entity}/*/part-r1.parquet"))
    )


def test_one_zstd_parquet_per_entity_and_month(built: tuple[Path, RunManifest]) -> None:
    data_root, manifest = built
    paths = sorted(a.path for a in manifest.bronze_artifacts)
    assert paths == [
        "bronze/source=pncp/entity=contracts/publication_month=2026-09/part-r1.parquet",
        "bronze/source=pncp/entity=item_results/publication_month=2026-09/part-r1.parquet",
        "bronze/source=pncp/entity=procurement_items/publication_month=2026-09/part-r1.parquet",
        "bronze/source=pncp/entity=procurements/publication_month=2026-09/part-r1.parquet",
    ]
    quarantine = manifest.quarantine.artifact
    assert quarantine is not None
    assert quarantine.path == "quarantine/source=pncp/run_id=r1/quarantine.parquet"
    for artifact in [*manifest.bronze_artifacts, quarantine]:
        metadata = pq.ParquetFile(data_root / artifact.path).metadata
        codecs = {
            metadata.row_group(g).column(c).compression
            for g in range(metadata.num_row_groups)
            for c in range(metadata.num_columns)
        }
        assert codecs == {"ZSTD"}
        assert sha256_file(data_root / artifact.path) == artifact.sha256


def test_schemas_and_types(built: tuple[Path, RunManifest]) -> None:
    data_root, _ = built
    for entity in ENTITIES:
        assert entity_table(data_root, entity).schema.equals(bronze_schema(entity))
    schema = bronze_schema("procurements")
    assert schema.field("valorTotalEstimado").type == pa.decimal128(38, 10)
    assert schema.field("dataPublicacaoPncp").type == pa.timestamp("us")
    assert schema.field("fetched_at").type == pa.timestamp("us", tz="UTC")
    assert schema.field("orgaoEntidade_cnpj").type == pa.string()
    assert bronze_schema("item_results").field("dataResultado").type == pa.date32()


def test_row_counts_match_the_manifest(built: tuple[Path, RunManifest]) -> None:
    data_root, manifest = built
    expected = {"procurements": 4, "procurement_items": 5, "item_results": 4, "contracts": 2}
    for entity, rows in expected.items():
        assert entity_table(data_root, entity).num_rows == rows
        assert manifest.entities[entity].rows_written == rows
    assert manifest.entities["procurements"].rows_quarantined == 1
    assert manifest.entities["procurement_items"].rows_quarantined == 1


def test_provenance_is_complete(built: tuple[Path, RunManifest]) -> None:
    data_root, _ = built
    for entity in ENTITIES:
        table = entity_table(data_root, entity)
        for column in REQUIRED_PROVENANCE:
            assert table.column(column).null_count == 0, (entity, column)
        assert set(table.column("source_system").to_pylist()) == {"pncp"}
        assert set(table.column("run_id").to_pylist()) == {"r1"}
        for path, digest in zip(
            table.column("raw_artifact").to_pylist(),
            table.column("raw_sha256").to_pylist(),
            strict=True,
        ):
            assert sha256_file(data_root / path) == digest


def test_values_are_exact_and_source_aligned(built: tuple[Path, RunManifest]) -> None:
    data_root, _ = built
    procurements = entity_table(data_root, "procurements").to_pylist()
    p4 = next(r for r in procurements if r["source_key"] == "99000000000303-1-000003/2026")
    assert str(p4["valorTotalHomologado"].normalize()) == "91250.4"
    assert p4["modalidadeId"] == 6 and p4["modalidadeNome"] == "Pregão - Eletrônico"
    assert p4["pncp_control_number"] == p4["numeroControlePNCP"] == p4["procurement_control_number"]

    p1 = next(r for r in procurements if r["source_key"].startswith("99000000000101-1-000011"))
    assert json.loads(p1["source_extra_json"])["campoExperimental"].startswith("additive")

    results = entity_table(data_root, "item_results").to_pylist()
    assert {r["parent_source_key"] for r in results} >= {"99000000000101-1-000012/2026#item=2"}


def test_no_silver_merge(built: tuple[Path, RunManifest]) -> None:
    data_root, _ = built
    entities = sorted(
        p.name.removeprefix("entity=") for p in (data_root / "bronze/source=pncp").iterdir()
    )
    assert entities == sorted(ENTITIES)
    # Source fields keep PNCP names; there are no cross-source or business columns.
    columns = set(bronze_schema("contracts").names)
    assert {"numeroControlePNCP", "niFornecedor", "valorGlobal"} <= columns
    assert not any(name.startswith(("cnpj_", "silver_", "supplier_")) for name in columns)


def test_quarantine_file_and_counts(built: tuple[Path, RunManifest]) -> None:
    data_root, manifest = built
    assert manifest.quarantine.artifact is not None
    table = pq.read_table(data_root / manifest.quarantine.artifact.path)
    assert table.schema.equals(QUARANTINE_SCHEMA)
    rows = table.to_pylist()
    assert [(r["entity"], r["rule"], r["field"]) for r in rows] == [
        ("procurement_items", "decimal_parsing", "quantidade"),
        ("procurements", "missing", "objetoCompra"),
    ]
    assert rows[1]["source_key"] == "99000000000202-1-000008/2026"
    assert all(r["raw_artifact"] and r["run_id"] == "r1" for r in rows)
    assert manifest.quarantine.rows == 2
    assert manifest.schema_drift == {"procurements": {"campoExperimental": 1}}


def test_rebuilding_bronze_is_idempotent(built: tuple[Path, RunManifest]) -> None:
    data_root, first = built
    files_before = sorted(p.relative_to(data_root) for p in data_root.rglob("*.parquet"))
    second = build_bronze(data_root, "r1")
    files_after = sorted(p.relative_to(data_root) for p in data_root.rglob("*.parquet"))

    assert files_after == files_before
    assert [a.sha256 for a in second.bronze_artifacts] == [a.sha256 for a in first.bronze_artifacts]


def test_bronze_requires_a_succeeded_ingestion(tmp_path: Path) -> None:
    with pytest.raises(FileNotFoundError):
        build_bronze(tmp_path, "missing")


def test_quality_checks_pass_and_detect_tampering(built: tuple[Path, RunManifest]) -> None:
    data_root, manifest = built
    assert all(check.ok for check in check_run(data_root, "r1"))

    victim = data_root / manifest.bronze_artifacts[0].path
    victim.write_bytes(victim.read_bytes()[:-8] + b"\x00" * 8)
    failed = {c.name for c in check_run(data_root, "r1") if not c.ok}
    assert "bronze_files" in failed


def test_sample_pipeline_is_deterministic(tmp_path: Path) -> None:
    first = run_sample(SAMPLE, tmp_path / "one")
    second = run_sample(SAMPLE, tmp_path / "two")

    assert all(check.ok for check in first.checks)
    assert first.manifest.raw == second.manifest.raw
    assert [a.sha256 for a in first.manifest.bronze_artifacts] == [
        a.sha256 for a in second.manifest.bronze_artifacts
    ]
    assert first.manifest.watermark_advanced is False


def test_sample_refuses_to_wipe_unrelated_directories(tmp_path: Path) -> None:
    (tmp_path / "precious.txt").write_text("keep me")
    with pytest.raises(FileExistsError):
        run_sample(SAMPLE, tmp_path)
    assert (tmp_path / "precious.txt").exists()


def test_limited_run_bronze_holds_only_processed_procurements(tmp_path: Path) -> None:
    ingest(settings_for(tmp_path), request_for("lim", limit=2))
    manifest = build_bronze(tmp_path, "lim")

    procurements = manifest.entities["procurements"]
    # m6 page -> P4; m8 page 1 -> P1 (limit reached); P2 was listed but not processed.
    assert (procurements.rows_written, procurements.rows_out_of_scope) == (2, 1)
    items = pq.read_table(
        next(tmp_path.glob("bronze/**/entity=procurement_items/*/part-lim.parquet"))
    )
    assert set(items.column("procurement_control_number").to_pylist()) == {
        "99000000000303-1-000003/2026",
        "99000000000101-1-000011/2026",
    }
    assert all(check.ok for check in check_run(tmp_path, "lim"))


def test_documented_nested_contract_fields_are_not_drift(built: tuple[Path, RunManifest]) -> None:
    _, manifest = built
    assert "contracts" not in manifest.schema_drift  # tipoContrato.descricao/statusAtivo documented
