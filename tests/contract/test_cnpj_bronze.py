"""CNPJ release scan: scope filter, minimisation, quarantine, provenance, coverage."""

from pathlib import Path
from typing import Any

import pyarrow.parquet as pq
import pytest

from procurement_intel.ingestion.cnpj.bronze import build_scan, load_scan, scan_dir
from procurement_intel.ingestion.cnpj.layout import DATASETS
from procurement_intel.ingestion.cnpj.pipeline import release_dir
from procurement_intel.ingestion.cnpj.sample import SAMPLE_RELEASE, stage_sample_release
from procurement_intel.ingestion.cnpj.scope import Scope
from procurement_intel.ingestion.run import RunStatus

FIXTURES = Path(__file__).parents[1] / "fixtures" / "cnpj" / "sample"
SCOPE = Scope(frozenset({"99000000000101", "99000000000404", "99000000000505", "99000000000606"}))


@pytest.fixture
def data_root(tmp_path: Path) -> Path:
    root = tmp_path / "data"
    stage_sample_release(FIXTURES, root)
    return root


def rows(root: Path, scan_id: str, entity: str) -> list[dict[str, Any]]:
    loaded: list[dict[str, Any]] = pq.read_table(
        scan_dir(root, scan_id) / f"entity={entity}"
    ).to_pylist()
    return loaded


def scan(root: Path, scan_id: str = "scan-1") -> Any:
    return build_scan(
        root,
        scan_id=scan_id,
        release=SAMPLE_RELEASE,
        scope=SCOPE,
        inputs=["pncp:sample"],
        sample=True,
    )


def test_scan_keeps_only_scope_and_head_offices(data_root: Path) -> None:
    manifest = scan(data_root)
    assert manifest.status is RunStatus.SUCCEEDED
    companies = rows(data_root, "scan-1", "companies")
    assert [c["cnpj_basico"] for c in companies] == ["99000000"]
    # A quoted field may contain the separator.
    assert companies[0]["razao_social"] == "EMPRESA PUBLICA SINTETICA; UNIDADE CENTRAL"
    establishments = {
        r["cnpj_basico"] + r["cnpj_ordem"] + r["cnpj_dv"]: r
        for r in rows(data_root, "scan-1", "establishments")
    }
    # In scope (0001 is also the head office); the unreferenced branch and other roots go.
    assert set(establishments) == {"99000000000101", "99000000000404", "99000000000505"}
    assert [s["cnpj_basico"] for s in rows(data_root, "scan-1", "simples")] == ["99000000"]


def test_domain_tables_are_kept_whole_and_decoded_as_latin1(data_root: Path) -> None:
    scan(data_root)
    cnaes = {r["codigo"]: r["descricao"] for r in rows(data_root, "scan-1", "cnaes")}
    assert cnaes["8411600"] == "Administração pública em geral"
    assert len(rows(data_root, "scan-1", "municipalities")) == 2


def test_contact_and_address_columns_never_reach_bronze(data_root: Path) -> None:
    scan(data_root)
    columns = set(rows(data_root, "scan-1", "establishments")[0])
    assert not columns & {
        "logradouro",
        "numero",
        "complemento",
        "bairro",
        "cep",
        "telefone_1",
        "correio_eletronico",
        "fax",
    }
    assert {"release", "raw_file", "raw_sha256", "zip_member", "record_hash"} <= columns


def test_malformed_lines_are_quarantined_and_counted(data_root: Path) -> None:
    manifest = scan(data_root)
    assert manifest.quarantine_rows == 1
    assert manifest.files["Estabelecimentos3.zip"].rows_invalid == 1
    assert manifest.files["Estabelecimentos3.zip"].rows_read == 5
    quarantine = pq.read_table(
        data_root / "quarantine" / "source=cnpj" / "scan_id=scan-1" / "quarantine.parquet"
    ).to_pylist()
    assert quarantine[0]["raw_file"] == "Estabelecimentos3.zip"
    assert quarantine[0]["actual_fields"] == 5
    assert "text" not in quarantine[0]  # only a hash of the line is kept


def test_coverage_reports_cnpjs_absent_from_the_registry(data_root: Path) -> None:
    manifest = scan(data_root)
    assert manifest.coverage is not None
    assert manifest.coverage.cnpjs_requested == 4
    assert manifest.coverage.cnpjs_with_establishment == 3
    assert manifest.coverage.missing_cnpjs == ["99000000000606"]
    assert manifest.coverage.roots_with_company == 1


def test_scan_is_deterministic(data_root: Path) -> None:
    scan(data_root, "scan-1")
    scan(data_root, "scan-2")
    for dataset in DATASETS:
        first = rows(data_root, "scan-1", dataset.entity)
        second = rows(data_root, "scan-2", dataset.entity)
        assert [r["record_hash"] for r in first] == [r["record_hash"] for r in second]


def test_tampered_raw_file_fails_the_scan(data_root: Path) -> None:
    zip_path = release_dir(data_root, SAMPLE_RELEASE) / "Simples.zip"
    zip_path.write_bytes(zip_path.read_bytes() + b"tampered")
    manifest = scan(data_root)
    assert manifest.status is RunStatus.FAILED
    assert manifest.error_summary is not None
    assert "SHA-256" in manifest.error_summary.message
    loaded = load_scan(data_root, "scan-1")
    assert loaded is not None
    assert loaded.status is RunStatus.FAILED
