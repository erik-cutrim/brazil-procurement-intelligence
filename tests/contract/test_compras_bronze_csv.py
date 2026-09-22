"""Compras.gov.br Bronze (API and CSV) and the bounded CSV import path."""

import csv
import io
import json
from collections.abc import Callable
from datetime import UTC, datetime
from pathlib import Path

import pyarrow.parquet as pq
import pytest
from comprasgov_testkit import (
    CSV_FILES,
    EQUIVALENCE,
    ID1,
    ITEMS,
    catalog,
    copy_fixtures,
    legacy,
    modern,
    settings_for,
)
from pncp_testkit import set_responses

from procurement_intel.ingestion.comprasgov import SOURCE
from procurement_intel.ingestion.comprasgov.bronze import (
    PROVENANCE_COLUMNS,
    bronze_dir,
    build_bronze,
)
from procurement_intel.ingestion.comprasgov.csv_import import (
    DATASETS,
    CsvFormatError,
    CsvImportRequest,
    import_csv,
)
from procurement_intel.ingestion.comprasgov.quality import check_run
from procurement_intel.ingestion.engine import InvalidRequestError
from procurement_intel.ingestion.files import sha256_file
from procurement_intel.ingestion.raw import RawStore
from procurement_intel.ingestion.run import ManifestStore, RunManifest, RunMode, RunStatus
from procurement_intel.ingestion.state import StateStore

NOW = datetime(2026, 9, 19, 12, 0, tzinfo=UTC)
PROVENANCE = {name for name, _ in PROVENANCE_COLUMNS}


def rows(data_root: Path, entity: str, run_id: str) -> dict[str, dict[str, object]]:
    path = bronze_dir(data_root) / f"entity={entity}" / f"part-{run_id}.parquet"
    return {row["source_key"]: row for row in pq.read_table(path).to_pylist()}


def import_file(
    data_root: Path, dataset: str, path: Path, run_id: str, source_url: str | None = None
) -> RunManifest:
    return import_csv(
        settings_for(data_root),
        CsvImportRequest(run_id=run_id, dataset=dataset, file=path, source_url=source_url),
        wall_clock=lambda: NOW,
    )


def test_api_bronze_uses_natural_keys_and_quarantines_identity_breaks(tmp_path: Path) -> None:
    manifest, _ = modern(settings_for(tmp_path))
    bronze = build_bronze(tmp_path, manifest.run_id)
    assert bronze.bronze is not None and bronze.bronze.status is RunStatus.SUCCEEDED
    procurements = rows(tmp_path, "modern_procurements", "m1")
    assert list(procurements) == [ID1]
    assert procurements[ID1]["pncp_control_number"] == "99000000000101-1-000012/2026"
    items = rows(tmp_path, "modern_items", "m1")
    assert sorted(items) == [f"{ID1}00001", f"{ID1}00002"]
    assert {row["parent_source_key"] for row in items.values()} == {ID1}
    results = rows(tmp_path, "modern_results", "m1")
    assert sorted(results) == [f"{ID1}00002#resultado=1", f"{ID1}00002#resultado=2"]
    assert bronze.quarantine.rows == 1
    assert bronze.quarantine.by_entity == {"modern_procurements": 1}
    quarantine = pq.read_table(tmp_path / bronze.quarantine.artifact.path).to_pylist()  # type: ignore[union-attr]
    assert quarantine[0]["source_key"] == "09001306000132026"
    assert all(c.ok for c in check_run(tmp_path, "m1")), check_run(tmp_path, "m1")


def test_bronze_rows_carry_full_provenance(tmp_path: Path) -> None:
    manifest, _ = modern(settings_for(tmp_path))
    build_bronze(tmp_path, manifest.run_id)
    row = rows(tmp_path, "modern_items", "m1")[f"{ID1}00001"]
    assert row["source_system"] == SOURCE
    assert row["access_method"] == "api"
    assert row["endpoint_family"] == "contratacao_itens"
    assert row["request_fingerprint"] and row["raw_sha256"] and row["record_hash"]
    assert str(row["raw_artifact"]).startswith("raw/source=comprasgov/run_id=m1/")
    assert row["source_row_number"] is None


def test_legacy_and_catalog_keys(tmp_path: Path) -> None:
    run, _ = legacy(settings_for(tmp_path))
    build_bronze(tmp_path, run.run_id)
    assert list(rows(tmp_path, "legacy_procurements", "l1")) == ["99003005000012023"]
    assert sorted(rows(tmp_path, "legacy_items", "l1")) == [
        "9900300500001202300001",
        "9900300500001202300002",
    ]
    snapshot, _ = catalog(settings_for(tmp_path))
    build_bronze(tmp_path, snapshot.run_id)
    assert sorted(rows(tmp_path, "catalog_material_items", "c1")) == ["M:150000", "M:150001"]


def test_child_of_another_parent_is_quarantined(tmp_path: Path) -> None:
    fixtures = copy_fixtures(tmp_path)
    items = json.loads((fixtures / "itens_p1.json").read_text(encoding="utf-8"))
    items["resultado"][0]["idCompra"] = "09999906000992026"
    (fixtures / "itens_other.json").write_text(json.dumps(items), encoding="utf-8")
    set_responses(
        fixtures,
        ITEMS,
        {"tipo": "idCompra", "codigo": ID1},
        [{"status": 200, "body": "itens_other.json"}],
    )
    data_root = tmp_path / "data"
    manifest, _ = modern(settings_for(data_root), fixtures=fixtures)
    bronze = build_bronze(data_root, manifest.run_id)
    assert bronze.quarantine.by_rule.get("context_mismatch") == 1


def test_schema_drift_is_reported_and_preserved(tmp_path: Path) -> None:
    fixtures = copy_fixtures(tmp_path)
    items = json.loads((fixtures / "itens_p1.json").read_text(encoding="utf-8"))
    items["resultado"][0]["campoNovoSintetico"] = "valor"
    items["novoCampoEnvelope"] = 1
    (fixtures / "itens_drift.json").write_text(json.dumps(items), encoding="utf-8")
    set_responses(
        fixtures,
        ITEMS,
        {"tipo": "idCompra", "codigo": ID1},
        [{"status": 200, "body": "itens_drift.json"}],
    )
    data_root = tmp_path / "data"
    manifest, _ = modern(settings_for(data_root), fixtures=fixtures)
    bronze = build_bronze(data_root, manifest.run_id)
    assert bronze.schema_drift["modern_items"] == {"campoNovoSintetico": 1}
    assert bronze.schema_drift["envelopes"] == {"contratacao_itens.novoCampoEnvelope": 1}
    row = rows(data_root, "modern_items", "m1")[f"{ID1}00001"]
    assert json.loads(str(row["source_extra_json"]))["campoNovoSintetico"] == "valor"


def test_rebuild_is_byte_identical(tmp_path: Path) -> None:
    manifest, _ = modern(settings_for(tmp_path))
    first = build_bronze(tmp_path, manifest.run_id, wall_clock=lambda: NOW)
    again = build_bronze(tmp_path, manifest.run_id, wall_clock=lambda: NOW)
    assert [a.sha256 for a in first.bronze_artifacts] == [a.sha256 for a in again.bronze_artifacts]


def test_only_succeeded_runs_reach_bronze(tmp_path: Path) -> None:
    manifest, _ = modern(settings_for(tmp_path), max_requests=3)
    assert manifest.status is RunStatus.FAILED
    with pytest.raises(ValueError, match="succeeded"):
        build_bronze(tmp_path, manifest.run_id)


def test_limited_run_keeps_only_enriched_procurements(tmp_path: Path) -> None:
    manifest, _ = modern(settings_for(tmp_path), limit=1)
    bronze = build_bronze(tmp_path, manifest.run_id)
    assert bronze.entities["modern_procurements"].rows_written == 1
    assert all(c.ok for c in check_run(tmp_path, manifest.run_id))


def test_csv_import_copies_the_file_with_forensic_provenance(tmp_path: Path) -> None:
    source = CSV_FILES["itens"]
    url = "https://repositorio.dados.gov.br/seges/comprasgov/diario/comprasGOV-diario-VW_FT_PNCP_COMPRA_ITEM-latest.csv"
    manifest = import_file(tmp_path, "itens", source, "csv-i", source_url=url)
    assert manifest.status is RunStatus.SUCCEEDED
    assert manifest.stream == "csv_itens"
    assert manifest.mode is RunMode.IMPORT
    (artifact,) = RawStore(tmp_path, SOURCE, "csv-i").file_artifacts()
    assert artifact.sha256 == sha256_file(source) == sha256_file(tmp_path / artifact.body_path)
    assert artifact.size_bytes == source.stat().st_size
    assert artifact.source_url == url
    assert artifact.filename == source.name
    assert artifact.imported_at == NOW
    assert artifact.access_method == "csv"
    assert StateStore(tmp_path, SOURCE).load_watermark() is None
    bronze = build_bronze(tmp_path, "csv-i")
    row = next(iter(rows(tmp_path, "modern_items", "csv-i").values()))
    assert row["access_method"] == "csv"
    assert row["endpoint_family"] == "csv:itens"
    assert row["request_fingerprint"] is None
    assert row["source_row_number"] == 2
    assert row["raw_sha256"] == artifact.sha256
    assert json.loads(str(row["source_extra_json"]))["csv.srk_pncp_item_compra"] == "70000211"
    assert bronze.entities["modern_items"].rows_written == 1
    assert all(c.ok for c in check_run(tmp_path, "csv-i")), check_run(tmp_path, "csv-i")


def test_superseded_csv_rows_are_counted_not_written(tmp_path: Path) -> None:
    import_file(tmp_path, "contratacoes", CSV_FILES["contratacoes"], "csv-c")
    bronze = build_bronze(tmp_path, "csv-c")
    counters = bronze.entities["modern_procurements"]
    assert (counters.rows_read, counters.rows_written, counters.rows_superseded) == (2, 1, 1)
    assert all(c.ok for c in check_run(tmp_path, "csv-c"))


def rewrite_csv(
    source: Path, target: Path, *, drop: str | None = None, add: str | None = None
) -> None:
    reader = csv.DictReader(io.StringIO(source.read_text(encoding="utf-8")))
    header = [c for c in reader.fieldnames or [] if c != drop] + ([add] if add else [])
    out = io.StringIO()
    writer = csv.DictWriter(out, fieldnames=header, lineterminator="\n", extrasaction="ignore")
    writer.writeheader()
    for row in reader:
        if add:
            row[add] = "extra"
        writer.writerow(row)
    target.write_text(out.getvalue(), encoding="utf-8")


def test_header_mismatch_fails_the_import_and_keeps_the_evidence(tmp_path: Path) -> None:
    broken = tmp_path / "broken.csv"
    rewrite_csv(CSV_FILES["resultados"], broken, drop="sequencial_resultado")
    manifest = import_file(tmp_path / "data", "resultados", broken, "bad")
    assert manifest.status is RunStatus.FAILED
    assert manifest.error_summary is not None
    assert manifest.error_summary.category == "csv_header_mismatch"
    assert "sequencial_resultado" in manifest.error_summary.message
    assert RawStore(tmp_path / "data", SOURCE, "bad").file_artifacts()  # evidence kept
    with pytest.raises(ValueError, match="succeeded"):
        build_bronze(tmp_path / "data", "bad")


def test_unknown_csv_column_is_drift_and_preserved(tmp_path: Path) -> None:
    extended = tmp_path / "extended.csv"
    rewrite_csv(CSV_FILES["resultados"], extended, add="coluna_nova")
    manifest = import_file(tmp_path / "data", "resultados", extended, "wide")
    assert manifest.status is RunStatus.SUCCEEDED
    assert manifest.schema_drift == {"csv_header": {"coluna_nova": 1}}
    bronze = build_bronze(tmp_path / "data", "wide")
    assert bronze.schema_drift["modern_results"] == {"coluna_nova": 1}
    row = next(iter(rows(tmp_path / "data", "modern_results", "wide").values()))
    assert json.loads(str(row["source_extra_json"]))["csv.coluna_nova"] == "extra"


def test_only_the_official_repository_is_accepted_as_origin(tmp_path: Path) -> None:
    with pytest.raises(InvalidRequestError, match="repositorio"):
        import_file(
            tmp_path, "itens", CSV_FILES["itens"], "x", source_url="https://example.org/f.csv"
        )


def test_reusing_an_import_run_id_with_another_file_is_refused(tmp_path: Path) -> None:
    import_file(tmp_path, "itens", CSV_FILES["itens"], "same")
    with pytest.raises(InvalidRequestError, match="different parameters"):
        import_file(tmp_path, "itens", EQUIVALENCE["itens"], "same")


def test_mappings_cover_the_official_headers_exactly() -> None:
    for dataset, path in CSV_FILES.items():
        header = next(csv.reader(io.StringIO(path.read_text(encoding="utf-8"))))
        assert sorted(header) == sorted(DATASETS[dataset].required), dataset
        model_fields = set(DATASETS[dataset].model.model_fields)
        known = set(DATASETS[dataset].model.KNOWN_FIELDS)
        assert set(DATASETS[dataset].columns.values()) <= model_fields | known


@pytest.mark.parametrize(
    ("dataset", "entity"),
    [
        ("contratacoes", "modern_procurements"),
        ("itens", "modern_items"),
        ("resultados", "modern_results"),
    ],
)
def test_api_and_csv_give_the_same_bronze_record(tmp_path: Path, dataset: str, entity: str) -> None:
    api, _ = modern(settings_for(tmp_path))
    build_bronze(tmp_path, api.run_id)
    import_file(tmp_path, dataset, EQUIVALENCE[dataset], f"eq-{dataset}")
    build_bronze(tmp_path, f"eq-{dataset}")
    from_api = rows(tmp_path, entity, api.run_id)
    from_csv = rows(tmp_path, entity, f"eq-{dataset}")
    assert from_csv and set(from_csv) <= set(from_api)
    for key, csv_row in from_csv.items():
        source_columns = {c for c in csv_row if c not in PROVENANCE}
        differences = {c for c in source_columns if csv_row[c] != from_api[key][c]}
        assert differences == set(), (key, differences)
        assert csv_row["pncp_control_number"] == from_api[key]["pncp_control_number"]
        assert csv_row["parent_source_key"] == from_api[key]["parent_source_key"]


@pytest.mark.parametrize(
    ("damage", "message"),
    [
        (lambda text: text.rstrip("\n").rsplit(",", 20)[0] + "\n", "fields, the header has 59"),
        (lambda text: text.rstrip("\n") + ',"unterminated\n', "line"),
    ],
    ids=["truncated-last-record", "malformed-quoting"],
)
def test_a_damaged_csv_fails_bronze_and_is_recorded(
    tmp_path: Path, damage: Callable[[str], str], message: str
) -> None:
    damaged = tmp_path / "damaged.csv"
    damaged.write_text(
        damage(CSV_FILES["contratacoes"].read_text(encoding="utf-8")), encoding="utf-8"
    )
    root = tmp_path / "data"
    manifest = import_file(root, "contratacoes", damaged, "damaged")
    assert manifest.status is RunStatus.SUCCEEDED  # the header is intact
    with pytest.raises(CsvFormatError, match=message):
        build_bronze(root, "damaged")
    recorded = ManifestStore(root, SOURCE).load("damaged")
    assert recorded is not None and recorded.bronze is not None
    assert recorded.bronze.status is RunStatus.FAILED
    assert recorded.error_summary is not None
    assert recorded.error_summary.category == "CsvFormatError"
    assert not list((root / "bronze").rglob("part-damaged.parquet"))


def test_csv_rows_point_to_the_line_where_the_record_starts(tmp_path: Path) -> None:
    import_file(tmp_path, "contratacoes", CSV_FILES["contratacoes"], "lines")
    build_bronze(tmp_path, "lines")
    (row,) = rows(tmp_path, "modern_procurements", "lines").values()
    assert row["source_row_number"] == 3  # line 2 is the superseded version


def test_duplicate_keys_in_one_file_keep_the_latest_source_update(tmp_path: Path) -> None:
    lines = CSV_FILES["contratacoes"].read_text(encoding="utf-8").splitlines()
    header, older, newer = lines[0], lines[1], lines[2]
    both_current = [header, newer, older.replace(",False,", ",True,", 1)]
    target = tmp_path / "two-current.csv"
    target.write_text("\n".join(both_current) + "\n", encoding="utf-8")
    import_file(tmp_path, "contratacoes", target, "dups")
    bronze = build_bronze(tmp_path, "dups")
    assert bronze.entities["modern_procurements"].duplicates_dropped == 1
    (row,) = rows(tmp_path, "modern_procurements", "dups").values()
    assert str(row["dataAtualizacaoPncp"]) == "2026-09-18 08:00:00"  # the newer version wins
