"""Cross-source policy of the Silver transform on small in-memory Bronze inputs (local Spark)."""

import hashlib
from datetime import datetime
from decimal import Decimal
from typing import Any

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from silver_testkit import (
    bronze_frames,
    catalog_row,
    compras_item,
    compras_procurement,
    compras_result,
    legacy_item,
    legacy_procurement,
    pncp_item,
    pncp_procurement,
    pncp_result,
)

from procurement_intel.silver import ID_SCHEME
from procurement_intel.silver.keys import canonical_id
from procurement_intel.silver.quality import evaluate
from procurement_intel.silver.transform import SilverFrames, build_silver

CTRL = "99000000000101-1-000001/2026"
OTHER = "99000000000101-1-000002/2026"
ID_A, ID_B = "09000106000012026", "09000106000022026"
PNCP, CG = ("pncp", "procurements"), ("comprasgov", "modern_procurements")
PNCP_ITEMS, CG_ITEMS = ("pncp", "procurement_items"), ("comprasgov", "modern_items")
PNCP_RESULTS, CG_RESULTS = ("pncp", "item_results"), ("comprasgov", "modern_results")


def build(spark: SparkSession, rows: dict[tuple[str, str], list[dict[str, Any]]]) -> SilverFrames:
    return build_silver(bronze_frames(spark, rows))


def staged(frames: SilverFrames) -> SilverFrames:
    """The frames materialized, as the build stages them before the quality gates run.

    ``evaluate`` runs dozens of actions. On the lazy frames each one re-plans the whole Silver
    lineage, which takes tens of seconds per call and, over the shared test session, exhausts
    the 1 GB driver heap.
    """
    return SilverFrames(
        entities={name: df.localCheckpoint() for name, df in frames.entities.items()},
        value_conflicts=frames.value_conflicts.localCheckpoint(),
        fills=frames.fills.localCheckpoint(),
        identity_conflicts=frames.identity_conflicts.localCheckpoint(),
    )


def collect(df: DataFrame) -> list[dict[str, Any]]:
    return [row.asDict() for row in df.orderBy("canonical_key").collect()]


def test_canonical_ids_follow_the_versioned_scheme(spark: SparkSession) -> None:
    key = f"pncp:{CTRL}"
    expected = hashlib.sha256(f"procurement|{ID_SCHEME}|{key}".encode()).hexdigest()
    (row,) = spark.range(1).select(canonical_id("procurement", F.lit(key)).alias("id")).collect()
    assert row["id"] == expected
    # Pinned: a change of scheme must be deliberate (new ID_SCHEME), never silent.
    assert ID_SCHEME == "v1"
    assert expected == hashlib.sha256(b"procurement|v1|pncp:" + CTRL.encode()).hexdigest()


def test_same_control_number_is_one_procurement_with_pncp_precedence(spark: SparkSession) -> None:
    frames = build(
        spark,
        {
            PNCP: [pncp_procurement(CTRL, processo="P-PNCP", dataAberturaProposta=None)],
            CG: [
                compras_procurement(
                    ID_A,
                    CTRL,
                    processo="P-COMPRAS",
                    dataAberturaPropostaPncp=datetime.fromisoformat("2026-09-20T09:00:00"),
                )
            ],
        },
    )
    (procurement,) = collect(frames.entities["procurement"])
    assert procurement["canonical_key"] == f"pncp:{CTRL}"
    assert procurement["source_system"] == "pncp"
    assert procurement["source_count"] == 2
    assert procurement["process_number"] == "P-PNCP"  # PNCP wins the shared field
    assert procurement["opening_at"] is not None  # PNCP null filled by Compras
    conflicts = collect(frames.value_conflicts)
    assert [(c["field"], c["severity"]) for c in conflicts] == [("process_number", "warning")]
    assert "P-COMPRAS" in conflicts[0]["values"] and "P-PNCP" in conflicts[0]["values"]
    fills = collect(frames.fills)
    assert [(f["entity"], f["field"]) for f in fills] == [("procurement", "opening_at")]
    systems = sorted(
        r["source_system"]
        for r in frames.entities["source_provenance"]
        .where(F.col("entity_type") == "procurement")
        .collect()
    )
    assert systems == ["comprasgov", "pncp"]
    assert frames.identity_conflicts.count() == 0


def test_no_reliable_key_means_no_merge(spark: SparkSession) -> None:
    # Identical buyer, object, value and date, but Compras has no PNCP control number.
    frames = build(
        spark,
        {PNCP: [pncp_procurement(CTRL)], CG: [compras_procurement(ID_A, None)]},
    )
    keys = [p["canonical_key"] for p in collect(frames.entities["procurement"])]
    assert keys == [f"comprasgov:modern:{ID_A}", f"pncp:{CTRL}"]
    assert all(p["source_count"] == 1 for p in collect(frames.entities["procurement"]))


def test_two_records_of_one_source_on_one_key_are_an_identity_conflict(
    spark: SparkSession,
) -> None:
    frames = build(
        spark,
        {CG: [compras_procurement(ID_A, CTRL), compras_procurement(ID_B, CTRL)]},
    )
    (conflict,) = collect(frames.identity_conflicts)
    assert conflict["rule"] == "duplicate_source_records"
    assert conflict["detail"] == f"{ID_A},{ID_B}"


def test_item_matches_by_pncp_item_number_and_contradictions_are_identity_conflicts(
    spark: SparkSession,
) -> None:
    frames = build(
        spark,
        {
            PNCP: [pncp_procurement(CTRL)],
            CG: [compras_procurement(ID_A, CTRL)],
            PNCP_ITEMS: [pncp_item(CTRL, 1, valorUnitarioEstimado=Decimal("10"))],
            CG_ITEMS: [
                compras_item(ID_A, "00001", 1, CTRL, valorUnitarioEstimado=Decimal("11")),
                compras_item(ID_A, "00002", 2, OTHER),
            ],
        },
    )
    items = {i["canonical_key"]: i for i in collect(frames.entities["procurement_item"])}
    merged = items[f"pncp:{CTRL}#item=1"]
    assert merged["source_count"] == 2
    assert merged["estimated_unit_price"] == Decimal("10.0000000000")
    rules = {c["rule"] for c in collect(frames.identity_conflicts)}
    assert rules == {"item_control_differs_from_parent"}
    # The contradicting item is left out of Silver, not merged under either procurement.
    assert set(items) == {f"pncp:{CTRL}#item=1"}


def test_award_winner_disagreement_is_an_identity_conflict(spark: SparkSession) -> None:
    item_key = f"{ID_A}00001"
    frames = build(
        spark,
        {
            PNCP: [pncp_procurement(CTRL)],
            CG: [compras_procurement(ID_A, CTRL)],
            PNCP_ITEMS: [pncp_item(CTRL, 1)],
            CG_ITEMS: [compras_item(ID_A, "00001", 1, CTRL)],
            PNCP_RESULTS: [pncp_result(CTRL, 1, 1, "99000000000404", "PJ")],
            CG_RESULTS: [compras_result(item_key, ID_A, 1, 1, "99000000000505", "PJ", CTRL)],
        },
    )
    rules = {c["rule"] for c in collect(frames.identity_conflicts)}
    assert rules == {"cross_source_supplier_key_mismatch"}


def test_natural_persons_never_become_suppliers(spark: SparkSession) -> None:
    frames = build(
        spark,
        {
            PNCP: [pncp_procurement(CTRL)],
            PNCP_ITEMS: [pncp_item(CTRL, 1)],
            PNCP_RESULTS: [
                pncp_result(CTRL, 1, 1, "99000000000404", "PJ"),
                pncp_result(CTRL, 1, 2, "99999999999", "PF"),
            ],
        },
    )
    suppliers = collect(frames.entities["supplier"])
    assert [s["canonical_key"] for s in suppliers] == ["cnpj:99000000000404"]
    assert (
        suppliers[0]["supplier_id"]
        == hashlib.sha256(b"supplier|v1|cnpj:99000000000404").hexdigest()
    )
    awards = {a["result_sequence"]: a for a in collect(frames.entities["award_result"])}
    assert awards[2]["supplier_type"] == "PF" and awards[2]["supplier_id"] is None
    for name, df in frames.entities.items():
        text = " ".join(str(v) for row in df.collect() for v in row.asDict().values())
        assert "99999999999" not in text, name


def test_catalog_codes_link_exactly_and_types_never_collide(spark: SparkSession) -> None:
    lg = ("comprasgov", "legacy_procurements")
    lg_items = ("comprasgov", "legacy_items")
    frames = build(
        spark,
        {
            lg: [legacy_procurement("L1")],
            lg_items: [
                legacy_item("L1", "0001", codigo_item_material=123),
                legacy_item("L1", "0002", codigo_item_servico=123),
            ],
            ("comprasgov", "catalog_material_items"): [catalog_row("material", 123)],
            ("comprasgov", "catalog_service_items"): [catalog_row("service", 123)],
        },
    )
    codes = sorted(i["catalog_code"] for i in collect(frames.entities["procurement_item"]))
    assert codes == ["M:123", "S:123"]
    catalog = collect(frames.entities["catalog_item"])
    assert sorted(c["catalog_code"] for c in catalog) == ["M:123", "S:123"]
    assert len({c["catalog_item_id"] for c in catalog}) == 2
    assert all(c["unit"] is None for c in catalog)


def test_gates_catch_orphans_duplicates_and_complete_catalog_gaps(spark: SparkSession) -> None:
    frames = staged(
        build(
            spark,
            {
                # An item whose procurement is not among the inputs, referencing a missing code.
                CG_ITEMS: [compras_item(ID_A, "00001", 1, CTRL, codItemCatalogo=777)],
                ("comprasgov", "catalog_material_items"): [catalog_row("material", 1)],
            },
        )
    )
    entities = dict(frames.entities)
    entities["procurement"] = entities["procurement"].unionByName(entities["procurement"])
    gates, metrics = evaluate(
        entities,
        identity_conflicts=frames.identity_conflicts,
        value_conflicts=frames.value_conflicts,
        fills=frames.fills,
        catalog_complete={"material": True, "service": False},
    )
    failed = {g.name for g in gates if not g.passed}
    assert "referential_integrity" in failed
    assert metrics["orphans"]["procurement_item.procurement_id"] == 1
    assert "catalog_references" in failed  # the material snapshot was declared complete
    assert metrics["catalog_linkage"]["items_referencing_missing_code"]["material"] == 1
    gates, _ = evaluate(
        entities,
        identity_conflicts=frames.identity_conflicts,
        value_conflicts=frames.value_conflicts,
        fills=frames.fills,
        catalog_complete={"material": False, "service": False},
    )
    assert {g.name for g in gates if not g.passed} == {"referential_integrity"}


def test_duplicate_canonical_ids_fail_the_gate(spark: SparkSession) -> None:
    frames = staged(build(spark, {PNCP: [pncp_procurement(CTRL)]}))
    entities = dict(frames.entities)
    entities["procurement"] = entities["procurement"].unionByName(entities["procurement"])
    gates, metrics = evaluate(
        entities,
        identity_conflicts=frames.identity_conflicts,
        value_conflicts=frames.value_conflicts,
        fills=frames.fills,
        catalog_complete={"material": False, "service": False},
    )
    assert metrics["duplicate_canonical_ids"]["procurement"] == 1
    assert "unique_canonical_ids" in {g.name for g in gates if not g.passed}


def test_description_normalization_is_conservative(spark: SparkSession) -> None:
    frames = build(
        spark,
        {
            PNCP: [pncp_procurement(CTRL)],
            PNCP_ITEMS: [
                pncp_item(CTRL, 1, descricao="  Caixa   de  PAPEL\tA4 ", unidadeMedida=" cx  10 ")
            ],
        },
    )
    (item,) = collect(frames.entities["procurement_item"])
    assert item["description_raw"] == "  Caixa   de  PAPEL\tA4 "
    assert item["description_normalized"] == "caixa de papel a4"
    assert item["unit_raw"] == " cx  10 "
    assert item["unit_normalized"] == "CX 10"  # lexical only: no unit conversion


def test_a_missing_supplier_type_is_filled_not_a_conflict(spark: SparkSession) -> None:
    item_key = f"{ID_A}00001"
    pncp = pncp_result(CTRL, 1, 1, "99000000000404", "PJ")
    pncp["tipoPessoa"] = None
    frames = build(
        spark,
        {
            PNCP: [pncp_procurement(CTRL)],
            CG: [compras_procurement(ID_A, CTRL)],
            PNCP_ITEMS: [pncp_item(CTRL, 1)],
            CG_ITEMS: [compras_item(ID_A, "00001", 1, CTRL)],
            PNCP_RESULTS: [pncp],
            CG_RESULTS: [compras_result(item_key, ID_A, 1, 1, "99000000000404", "PJ", CTRL)],
        },
    )
    assert frames.identity_conflicts.count() == 0
    (award,) = collect(frames.entities["award_result"])
    assert award["supplier_type"] == "PJ"
    assert award["supplier_id"] is not None
    assert award["source_count"] == 2


def test_a_result_contradicting_its_item_is_an_identity_conflict(spark: SparkSession) -> None:
    item_key = f"{ID_A}00001"
    wrong = compras_result(item_key, ID_A, 1, 1, "99000000000404", "PJ", OTHER)
    wrong["numeroControlePNCPCompra"] = OTHER
    frames = build(
        spark,
        {
            CG: [compras_procurement(ID_A, CTRL)],
            CG_ITEMS: [compras_item(ID_A, "00001", 1, CTRL)],
            CG_RESULTS: [wrong],
        },
    )
    rules = {c["rule"] for c in collect(frames.identity_conflicts)}
    assert rules == {"result_control_differs_from_item"}
    assert collect(frames.entities["award_result"]) == []  # excluded, reported


def test_exclusions_pass_the_gate_only_within_tolerance(spark: SparkSession) -> None:
    item_key = f"{ID_A}00001"
    wrong = compras_result(item_key, ID_A, 1, 1, "99000000000404", "PJ", OTHER)
    wrong["numeroControlePNCPCompra"] = OTHER
    frames = staged(
        build(
            spark,
            {
                CG: [compras_procurement(ID_A, CTRL)],
                CG_ITEMS: [compras_item(ID_A, "00001", 1, CTRL)],
                CG_RESULTS: [wrong],
            },
        )
    )
    gates, metrics = evaluate(
        frames.entities,
        identity_conflicts=frames.identity_conflicts,
        value_conflicts=frames.value_conflicts,
        fills=frames.fills,
        catalog_complete={"material": False, "service": False},
    )
    by_name = {g.name: g for g in gates}
    assert by_name["identity_conflicts"].passed  # nothing contradictory was merged
    # 1 excluded award out of 1 is far above the tolerance: a systemic problem.
    assert not by_name["identity_exclusions"].passed
    assert metrics["identity_exclusions"]["by_rule"] == {"result_control_differs_from_item": 1}
