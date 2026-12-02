"""Silver quality gates and the machine-readable report.

Gates (any failure blocks promotion of the Silver run):
- ``inputs_eligible``: every input succeeded, passed its quality check and is complete for
  its declared scope (enforced before the build; see ``inputs``).
- ``schema``: every entity has exactly the ``SCHEMA_VERSION`` columns and types (this also
  guarantees exact decimal money/quantity columns).
- ``unique_canonical_ids``: no canonical ID appears twice in an entity.
- ``referential_integrity``: no orphan item, award, contract, nor dangling buyer/supplier.
- ``provenance_complete``: every canonical row has provenance rows with every required
  column, and at least as many source systems as its ``source_count``.
- ``identity_conflicts``: no two records of one source claim the same canonical key, and no
  merged record contradicts the other source's identity.
- ``identity_exclusions``: a Compras.gov.br child whose own identity contradicts its parent
  (``EXCLUDED_RULES``) is left out of Silver and reported; the gate fails only when such
  exclusions exceed ``MAX_EXCLUDED_SHARE`` of an entity (a systemic problem, not a few
  inconsistent source records).
- ``catalog_references``: a catalogue code referenced by an item but absent from a catalogue
  snapshot **declared complete** fails; with a partial, sample or absent snapshot it is a
  warning.

Warnings/diagnostics (never block): non-identity value conflicts between sources (PNCP
kept), fields filled from the complementary source, dimension name variants, legal-person
suppliers without a valid CNPJ, awards to natural persons or non-corporate suppliers.
"""

import hashlib
from collections.abc import Iterable
from dataclasses import dataclass
from typing import Any

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from procurement_intel.silver import SCHEMA_VERSION
from procurement_intel.silver.schemas import (
    ID_COLUMNS,
    PROVENANCE_REQUIRED,
    SILVER_ENTITIES,
    silver_schema,
)
from procurement_intel.silver.transform import record_hash

# Child-versus-parent contradictions: the record is excluded from Silver, never merged.
EXCLUDED_RULES = frozenset(
    {
        "item_control_differs_from_parent",
        "result_item_number_differs_from_item",
        "result_control_differs_from_item",
        "result_idcompra_differs_from_item",
        "result_item_excluded",
    }
)
MAX_EXCLUDED_SHARE = 0.005

EXAMPLES = 20


@dataclass(frozen=True)
class Gate:
    name: str
    passed: bool
    detail: str
    severity: str = "gate"  # "gate" blocks; "warning" is reported only

    def as_dict(self) -> dict[str, Any]:
        return {
            "name": self.name,
            "passed": self.passed,
            "severity": self.severity,
            "detail": self.detail,
        }


def logical_digest(entity: str, df: DataFrame) -> str:
    """Order-independent digest of an entity's logical content: schema version, entity,
    schema and the sorted per-row hashes (canonical IDs and record hashes included). Parquet
    file names, partitioning and metadata do not affect it."""
    digest = hashlib.sha256()
    digest.update(f"{SCHEMA_VERSION}\n{entity}\n{df.schema.simpleString()}\n".encode())
    rows = df.select(record_hash(df.columns).alias("h")).orderBy("h")
    for row in rows.toLocalIterator():
        digest.update(row["h"].encode() + b"\n")
    return digest.hexdigest()


def _count(df: DataFrame) -> int:
    return int(df.count())


def _examples(df: DataFrame, columns: Iterable[str]) -> list[dict[str, Any]]:
    cols = list(columns)
    return [row.asDict() for row in df.select(*cols).orderBy(*cols).limit(EXAMPLES).collect()]


def evaluate(
    entities: dict[str, DataFrame],
    *,
    identity_conflicts: DataFrame,
    value_conflicts: DataFrame,
    fills: DataFrame,
    catalog_complete: dict[str, bool],
) -> tuple[list[Gate], dict[str, Any]]:
    """Run every gate on the staged Silver entities; return (gates, metrics)."""
    gates: list[Gate] = []
    metrics: dict[str, Any] = {}

    # --- schema
    schema_problems = []
    for entity in SILVER_ENTITIES:
        expected = silver_schema(entity).simpleString()
        actual = entities[entity].schema.simpleString()
        if expected != actual:
            schema_problems.append(f"{entity}: {actual} != {expected}")
    gates.append(Gate("schema", not schema_problems, "; ".join(schema_problems) or "match"))

    # --- counts and duplicates (one aggregation per entity)
    counts: dict[str, int] = {}
    duplicates: dict[str, int] = {}
    for entity, df in entities.items():
        id_column = ID_COLUMNS.get(entity)
        aggregates = [F.count(F.lit(1)).alias("n")]
        if id_column:
            aggregates.append(F.countDistinct(id_column).alias("d"))
        row = df.agg(*aggregates).first()
        assert row is not None  # noqa: S101 - an aggregation always returns one row
        counts[entity] = int(row["n"])
        if id_column:
            duplicates[entity] = counts[entity] - int(row["d"])
    metrics["row_counts"] = counts
    metrics["duplicate_canonical_ids"] = duplicates
    gates.append(
        Gate(
            "unique_canonical_ids",
            not any(duplicates.values()),
            ", ".join(f"{e}={n}" for e, n in duplicates.items() if n) or "none",
        )
    )

    # --- referential integrity
    def orphan_count(child: str, fk: str, parent: str, pk: str, *, nullable: bool) -> int:
        frame = entities[child]
        if nullable:
            frame = frame.where(F.col(fk).isNotNull())
        parents = entities[parent].select(F.col(pk).alias("_pk"))
        return int(frame.join(parents, F.col(fk) == F.col("_pk"), "left_anti").count())

    orphans = {
        "procurement_item.procurement_id": orphan_count(
            "procurement_item", "procurement_id", "procurement", "procurement_id", nullable=False
        ),
        "award_result.item_id": orphan_count(
            "award_result", "item_id", "procurement_item", "item_id", nullable=False
        ),
        "contract.procurement_id": orphan_count(
            "contract", "procurement_id", "procurement", "procurement_id", nullable=False
        ),
        "procurement.buyer_id": orphan_count(
            "procurement", "buyer_id", "buyer", "buyer_id", nullable=True
        ),
        "contract.buyer_id": orphan_count(
            "contract", "buyer_id", "buyer", "buyer_id", nullable=True
        ),
        "award_result.supplier_id": orphan_count(
            "award_result", "supplier_id", "supplier", "supplier_id", nullable=True
        ),
        "contract.supplier_id": orphan_count(
            "contract", "supplier_id", "supplier", "supplier_id", nullable=True
        ),
    }
    metrics["orphans"] = orphans
    gates.append(
        Gate(
            "referential_integrity",
            not any(orphans.values()),
            ", ".join(f"{k}={v}" for k, v in orphans.items() if v) or "no orphans",
        )
    )

    # --- provenance
    provenance = entities["source_provenance"]
    null_row = provenance.agg(
        *[F.sum(F.col(c).isNull().cast("int")).alias(c) for c in PROVENANCE_REQUIRED]
    ).first()
    assert null_row is not None  # noqa: S101
    problems = [f"{c}: {int(null_row[c])} nulls" for c in PROVENANCE_REQUIRED if null_row[c]]
    systems = provenance.groupBy("entity_type", "canonical_id").agg(
        F.countDistinct("source_system").alias("_systems")
    )
    missing: dict[str, int] = {}
    undercounted: dict[str, int] = {}
    for entity, id_column in ID_COLUMNS.items():
        rows = entities[entity].select(F.col(id_column).alias("canonical_id"), "source_count")
        joined = rows.join(systems.where(F.col("entity_type") == entity), "canonical_id", "left")
        row = joined.agg(
            F.sum(F.col("_systems").isNull().cast("int")).alias("missing"),
            F.sum((F.col("_systems") < F.col("source_count")).cast("int")).alias("under"),
        ).first()
        assert row is not None  # noqa: S101
        missing[entity] = int(row["missing"] or 0)
        undercounted[entity] = int(row["under"] or 0)
    metrics["missing_required_provenance"] = {
        "canonical_rows_without_provenance": missing,
        "source_count_above_provenance": undercounted,
        "null_required_columns": problems,
    }
    problems += [f"{e}: {n} rows without provenance" for e, n in missing.items() if n]
    problems += [f"{e}: {n} rows with fewer sources" for e, n in undercounted.items() if n]
    gates.append(Gate("provenance_complete", not problems, "; ".join(problems) or "complete"))

    # --- identity conflicts (blocking) and identity exclusions (tolerated up to a share)
    excluded_rules = list(EXCLUDED_RULES)
    blocking_conflicts = identity_conflicts.where(~F.col("rule").isin(excluded_rules))
    excluded_conflicts = identity_conflicts.where(F.col("rule").isin(excluded_rules))
    identity_count = _count(blocking_conflicts)
    metrics["identity_conflicts"] = {
        "count": identity_count,
        "by_rule": {
            r["rule"]: int(r["n"])
            for r in blocking_conflicts.groupBy("rule").agg(F.count("*").alias("n")).collect()
        },
        "examples": _examples(blocking_conflicts, ["entity", "canonical_key", "rule", "detail"]),
    }
    gates.append(
        Gate(
            "identity_conflicts",
            identity_count == 0,
            f"{identity_count} identity conflicts" if identity_count else "none",
        )
    )
    excluded_by_entity = {
        r["entity"]: int(r["n"])
        for r in excluded_conflicts.groupBy("entity").agg(F.count("*").alias("n")).collect()
    }
    shares = {
        entity: n / max(1, counts.get(entity, 0) + n) for entity, n in excluded_by_entity.items()
    }
    metrics["identity_exclusions"] = {
        "by_entity": excluded_by_entity,
        "by_rule": {
            r["rule"]: int(r["n"])
            for r in excluded_conflicts.groupBy("rule").agg(F.count("*").alias("n")).collect()
        },
        "share_by_entity": {e: round(v, 6) for e, v in shares.items()},
        "max_share": MAX_EXCLUDED_SHARE,
        "examples": _examples(excluded_conflicts, ["entity", "canonical_key", "rule", "detail"]),
    }
    over = {e: v for e, v in shares.items() if v > MAX_EXCLUDED_SHARE}
    gates.append(
        Gate(
            "identity_exclusions",
            not over,
            f"above {MAX_EXCLUDED_SHARE:.1%}: {over}"
            if over
            else f"{sum(excluded_by_entity.values())} records excluded",
        )
    )

    # --- non-identity conflicts and fills (warnings)
    conflicts = value_conflicts.where(F.col("severity") == "warning")
    variants = value_conflicts.where(F.col("severity") == "info")
    conflict_count = _count(conflicts)
    metrics["non_identity_conflicts"] = {
        "count": conflict_count,
        "policy": "PNCP value kept; every source value preserved in source_provenance/Bronze",
        "by_entity_field": {
            f"{r['entity']}.{r['field']}": int(r["n"])
            for r in conflicts.groupBy("entity", "field").agg(F.count("*").alias("n")).collect()
        },
        "examples": _examples(conflicts, ["entity", "canonical_key", "field", "values"]),
    }
    metrics["dimension_attribute_variants"] = {
        f"{r['entity']}.{r['field']}": int(r["n"])
        for r in variants.groupBy("entity", "field").agg(F.count("*").alias("n")).collect()
    }
    metrics["complementary_fills"] = {
        f"{r['entity']}.{r['field']}": int(r["n"])
        for r in fills.groupBy("entity", "field").agg(F.count("*").alias("n")).collect()
    }
    gates.append(
        Gate(
            "non_identity_conflicts",
            True,
            f"{conflict_count} value conflicts (PNCP precedence applied)",
            severity="warning",
        )
    )

    # --- sources and cross-source matches
    source_counts: dict[str, dict[str, int]] = {}
    matches: dict[str, dict[str, int]] = {}

    def total(condition: Any) -> Any:
        return F.sum(condition.cast("int"))

    for entity in ("procurement", "procurement_item", "award_result"):
        df = entities[entity]
        source_counts[entity] = {
            f"{r['source_system']}|{r['source_count']}": int(r["n"])
            for r in df.groupBy("source_system", "source_count")
            .agg(F.count(F.lit(1)).alias("n"))
            .collect()
        }
        system, count, key = F.col("source_system"), F.col("source_count"), F.col("canonical_key")
        row = df.agg(
            total(count >= 2).alias("pncp_and_comprasgov"),
            total((system == "pncp") & (count == 1)).alias("pncp_only"),
            total((system == "comprasgov") & (count == 1)).alias("comprasgov_only"),
            total(key.startswith("comprasgov:legacy:")).alias("legacy_standalone"),
            total(key.startswith("comprasgov:modern:")).alias("comprasgov_without_pncp_key"),
        ).first()
        assert row is not None  # noqa: S101
        matches[entity] = {name: int(value or 0) for name, value in row.asDict().items()}
    metrics["source_counts"] = source_counts
    metrics["cross_source_matches"] = matches

    # --- catalogue linkage
    codes = entities["catalog_item"].select(
        F.col("catalog_code").alias("_code"), F.lit(True).alias("_known")
    )
    items = entities["procurement_item"].join(
        codes, F.col("catalog_code") == F.col("_code"), "left"
    )
    has_code = F.col("catalog_code").isNotNull()
    absent = has_code & F.col("_known").isNull()
    row = items.agg(
        F.count(F.lit(1)).alias("items"),
        total(has_code).alias("with_code"),
        total(absent & F.col("catalog_code").startswith("M:")).alias("missing_material"),
        total(absent & F.col("catalog_code").startswith("S:")).alias("missing_service"),
        F.countDistinct(F.when(absent, F.col("catalog_code"))).alias("distinct_missing"),
    ).first()
    assert row is not None  # noqa: S101
    total_items, with_code = int(row["items"]), int(row["with_code"] or 0)
    missing_by_kind = {
        "material": int(row["missing_material"] or 0),
        "service": int(row["missing_service"] or 0),
    }
    linked = with_code - sum(missing_by_kind.values())
    metrics["catalog_linkage"] = {
        "items": total_items,
        "items_with_catalog_code": with_code,
        "items_linked_to_catalog": linked,
        "items_without_catalog_code": total_items - with_code,
        "items_referencing_missing_code": missing_by_kind,
        "distinct_missing_codes": int(row["distinct_missing"]),
        "link_rate": round(linked / total_items, 6) if total_items else None,
        "snapshot_declared_complete": catalog_complete,
    }
    blocking = {k: v for k, v in missing_by_kind.items() if v and catalog_complete.get(k)}
    warning = {k: v for k, v in missing_by_kind.items() if v and not catalog_complete.get(k)}
    if blocking:
        detail = f"missing codes in a complete snapshot: {blocking}"
    elif warning:
        detail = "none blocking"
    else:
        detail = "all referenced codes present"
    gates.append(Gate("catalog_references", not blocking, detail))
    if warning:
        gates.append(
            Gate(
                "catalog_references_partial_snapshot",
                True,
                f"codes absent from a partial/sample/absent snapshot: {warning}",
                severity="warning",
            )
        )

    # --- suppliers that are not canonical legal persons
    awards = entities["award_result"]
    metrics["non_corporate_suppliers"] = {
        "awards_by_supplier_type_without_supplier_id": {
            r["supplier_type"]: int(r["n"])
            for r in awards.where(F.col("supplier_id").isNull())
            .groupBy("supplier_type")
            .agg(F.count("*").alias("n"))
            .collect()
        },
        "awards_to_natural_persons": int(awards.where(F.col("supplier_type") == "PF").count()),
        "contracts_by_supplier_type_without_supplier_id": {
            r["supplier_type"]: int(r["n"])
            for r in entities["contract"]
            .where(F.col("supplier_id").isNull())
            .groupBy("supplier_type")
            .agg(F.count("*").alias("n"))
            .collect()
        },
    }

    # --- CNPJ registry linkage (informative: coverage depends on the release month)
    known = entities["establishment"].select(F.col("cnpj").alias("_cnpj"), F.lit(1).alias("_hit"))
    suppliers = entities["supplier"].join(known, F.col("cnpj") == F.col("_cnpj"), "left")
    buyers = (
        entities["buyer"]
        .where(F.col("entity_cnpj").isNotNull())
        .select("entity_cnpj")
        .distinct()
        .join(known, F.col("entity_cnpj") == F.col("_cnpj"), "left")
    )
    supplier_row = suppliers.agg(F.count("*").alias("n"), F.count("_hit").alias("hit")).first()
    buyer_row = buyers.agg(F.count("*").alias("n"), F.count("_hit").alias("hit")).first()
    assert supplier_row is not None  # noqa: S101
    assert buyer_row is not None  # noqa: S101
    metrics["registry_linkage"] = {
        "suppliers": int(supplier_row["n"]),
        "suppliers_with_establishment": int(supplier_row["hit"]),
        "buyer_entities": int(buyer_row["n"]),
        "buyer_entities_with_establishment": int(buyer_row["hit"]),
    }
    return gates, metrics
