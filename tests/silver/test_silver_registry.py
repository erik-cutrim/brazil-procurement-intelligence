"""CNPJ registry in Silver: typing, labels, exact joins and the embedded-CPF policy."""

import json
from datetime import date
from decimal import Decimal
from pathlib import Path
from typing import Any

import pyarrow.parquet as pq
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from procurement_intel.silver.registry import (
    registry_date,
    registry_decimal,
    strip_embedded_cpf,
)


def table(root: Path, entity: str) -> list[dict[str, Any]]:
    rows: list[dict[str, Any]] = pq.read_table(
        root / "silver" / "run_id=sample" / f"entity={entity}"
    ).to_pylist()
    return rows


def test_company_is_typed_and_labelled(sample_root: Path) -> None:
    companies = table(sample_root, "company")
    assert len(companies) == 1  # only the root the sample procurements reference
    company = companies[0]
    assert company["canonical_key"] == "cnpj_root:99000000"
    assert company["legal_name"] == "EMPRESA PUBLICA SINTETICA; UNIDADE CENTRAL"
    assert company["legal_nature_name"] == "Órgão Público do Poder Executivo Municipal"
    assert company["company_size"] == "DEMAIS"
    assert company["share_capital"] == Decimal("1500000.00")
    assert company["simples_opt_in"] is False
    assert company["simples_since"] is None  # "00000000" is not a date
    assert company["is_individual_entrepreneur"] is False


def test_establishments_join_suppliers_and_buyers_by_exact_cnpj(sample_root: Path) -> None:
    establishments = {e["cnpj"]: e for e in table(sample_root, "establishment")}
    assert set(establishments) == {"99000000000101", "99000000000404", "99000000000505"}
    head = establishments["99000000000101"]
    assert head["is_head_office"] is True
    assert head["registration_status"] == "ATIVA"
    assert head["activity_start_date"] == date(1995, 3, 10)
    assert head["main_cnae_description"] == "Administração pública em geral"
    assert head["municipality_name"] == "BRASILIA"
    inapt = establishments["99000000000505"]
    assert inapt["registration_status"] == "INAPTA"
    assert inapt["registration_status_reason"] == "OMISSÃO DE DECLARAÇÕES"
    company_id = table(sample_root, "company")[0]["company_id"]
    assert {e["company_id"] for e in establishments.values()} == {company_id}
    suppliers = {s["cnpj"] for s in table(sample_root, "supplier")}
    assert {"99000000000404", "99000000000505"} <= suppliers


def test_registry_rows_have_file_provenance(sample_root: Path) -> None:
    provenance = [
        p
        for p in table(sample_root, "source_provenance")
        if p["entity_type"] in {"company", "establishment"}
    ]
    assert {p["source_entity"] for p in provenance} == {"companies", "simples", "establishments"}
    assert all(p["access_method"] == "file" for p in provenance)
    assert all(p["raw_artifact"].startswith("raw/source=cnpj/release=2026-11/") for p in provenance)
    assert all(p["raw_sha256"] and p["source_run_id"] == "sample" for p in provenance)


def test_embedded_cpf_never_reaches_silver_names(spark: SparkSession) -> None:
    df = spark.createDataFrame(
        [("COMERCIO SINTETICO 12345678901",), ("EMPRESA 2024 LTDA",), ("LOJA 123456789012",)],
        "name string",
    )
    names = [r[0] for r in df.select(strip_embedded_cpf(F.col("name"))).collect()]
    assert names == ["COMERCIO SINTETICO", "EMPRESA 2024 LTDA", "LOJA 123456789012"]


def test_registry_dates_and_amounts_parse_strictly(spark: SparkSession) -> None:
    df = spark.createDataFrame(
        [("20210615", "1500000,00"), ("00000000", ""), ("20231399", "abc"), ("", "10,5")],
        "d string, v string",
    )
    rows = df.select(
        registry_date(F.col("d")).alias("d"), registry_decimal(F.col("v")).alias("v")
    ).collect()
    assert [r["d"] for r in rows] == [date(2021, 6, 15), None, None, None]
    assert [r["v"] for r in rows] == [Decimal("1500000.00"), None, None, Decimal("10.50")]


def test_report_shows_registry_linkage(sample_root: Path) -> None:
    report = json.loads(
        (sample_root / "quality" / "silver" / "run_id=sample" / "report.json").read_text()
    )
    assert report["registry_linkage"] == {
        "suppliers": 4,
        "suppliers_with_establishment": 2,
        "buyer_entities": 4,
        "buyer_entities_with_establishment": 1,
    }
