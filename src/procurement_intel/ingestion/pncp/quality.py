"""`procintel quality check --source pncp`: checks on one PNCP run's Raw, Bronze and quarantine."""

from pathlib import Path

from procurement_intel.ingestion.pncp import SOURCE
from procurement_intel.ingestion.pncp.bronze import (
    CONTRACTS,
    ENTITIES,
    ITEMS,
    PROCUREMENTS,
    REQUIRED_PROVENANCE,
    RESULTS,
    bronze_schema,
)
from procurement_intel.ingestion.quality import BronzeSpec, Check
from procurement_intel.ingestion.quality import check_run as check_bronze_run

__all__ = ["BRONZE_SPEC", "Check", "check_run"]

BRONZE_SPEC = BronzeSpec(
    source=SOURCE,
    entities=ENTITIES,
    schema_for=bronze_schema,
    required_provenance=REQUIRED_PROVENANCE,
    parents=((ITEMS, PROCUREMENTS), (RESULTS, ITEMS), (CONTRACTS, PROCUREMENTS)),
)


def check_run(data_root: Path, run_id: str) -> list[Check]:
    return check_bronze_run(data_root, run_id, BRONZE_SPEC)
