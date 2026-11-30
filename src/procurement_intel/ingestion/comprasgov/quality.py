"""`procintel quality check --source comprasgov`: checks on one run's Raw, Bronze, quarantine.

API runs capture parents and children together, so in-run referential integrity is checked.
A CSV import carries one dataset per file (items without their procurements, for example):
its cross-file integrity is checked when Silver joins the inputs, not here.
"""

from pathlib import Path

from procurement_intel.ingestion.comprasgov import SOURCE
from procurement_intel.ingestion.comprasgov.bronze import (
    API_ONLY_PROVENANCE,
    ENTITIES,
    LEGACY_ITEM_ENTITY,
    LEGACY_PROCUREMENT_ENTITY,
    MODERN_ITEM_ENTITY,
    MODERN_PROCUREMENT_ENTITY,
    MODERN_RESULT_ENTITY,
    REQUIRED_PROVENANCE,
    bronze_schema,
)
from procurement_intel.ingestion.quality import BronzeSpec, Check
from procurement_intel.ingestion.quality import check_run as check_bronze_run
from procurement_intel.ingestion.run import ManifestStore, validate_run_id

API_SPEC = BronzeSpec(
    source=SOURCE,
    entities=ENTITIES,
    schema_for=bronze_schema,
    required_provenance=REQUIRED_PROVENANCE,
    api_only_provenance=API_ONLY_PROVENANCE,
    parents=(
        (MODERN_ITEM_ENTITY, MODERN_PROCUREMENT_ENTITY),
        (MODERN_RESULT_ENTITY, MODERN_ITEM_ENTITY),
        (LEGACY_ITEM_ENTITY, LEGACY_PROCUREMENT_ENTITY),
    ),
)
CSV_SPEC = BronzeSpec(
    source=SOURCE,
    entities=ENTITIES,
    schema_for=bronze_schema,
    required_provenance=(*REQUIRED_PROVENANCE, "source_row_number"),
)


def check_run(data_root: Path, run_id: str) -> list[Check]:
    manifest = ManifestStore(data_root, SOURCE).load(validate_run_id(run_id))
    is_csv = manifest is not None and (manifest.stream or "").startswith("csv_")
    return check_bronze_run(data_root, run_id, CSV_SPEC if is_csv else API_SPEC)
