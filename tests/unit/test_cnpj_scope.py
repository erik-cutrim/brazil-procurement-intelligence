"""Which CNPJs a registry scan looks for."""

from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

from procurement_intel.ingestion.cnpj.scope import Scope, referenced_cnpjs


def write(root: Path, name: str, columns: dict[str, list[str | None]]) -> str:
    path = root / name
    pq.write_table(pa.table(columns), path)
    return name


def test_only_legal_person_suppliers_and_buyer_entities_are_in_scope(tmp_path: Path) -> None:
    results = write(
        tmp_path,
        "results.parquet",
        {
            "niFornecedor": ["11111111000111", "12345678901", "22222222000122", " 33333333000133 "],
            "tipoPessoa": ["PJ", "PF", "pe", "pj"],
        },
    )
    procurements = write(
        tmp_path, "procurements.parquet", {"orgaoEntidade_cnpj": ["44444444000144", None]}
    )
    legacy = write(tmp_path, "legacy.parquet", {"cnpj_fornecedor": ["55555555000155", "123"]})
    scope = referenced_cnpjs(
        tmp_path,
        [
            ("pncp", "item_results", results),
            ("pncp", "procurements", procurements),
            ("comprasgov", "legacy_items", legacy),
            ("pncp", "procurement_items", results),  # not a reference: ignored
        ],
    )
    assert scope.cnpjs == frozenset(
        {"11111111000111", "33333333000133", "44444444000144", "55555555000155"}
    )
    assert scope.roots == frozenset({"11111111", "33333333", "44444444", "55555555"})


def test_scope_digest_is_order_independent() -> None:
    assert Scope(frozenset({"a", "b"})).digest == Scope(frozenset({"b", "a"})).digest
