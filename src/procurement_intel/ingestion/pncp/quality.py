"""`procintel quality check`: objective checks on one PNCP run's Raw, Bronze and quarantine."""

from dataclasses import dataclass
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

from procurement_intel.ingestion.files import sha256_file
from procurement_intel.ingestion.pncp import SOURCE
from procurement_intel.ingestion.pncp.bronze import (
    CONTRACTS,
    ENTITIES,
    ITEMS,
    PROCUREMENTS,
    QUARANTINE_SCHEMA,
    REQUIRED_PROVENANCE,
    RESULTS,
    bronze_schema,
)
from procurement_intel.ingestion.raw import RawIntegrityError, RawStore, raw_digest
from procurement_intel.ingestion.run import ManifestStore, RunStatus, validate_run_id


@dataclass(frozen=True)
class Check:
    name: str
    ok: bool
    detail: str


def check_run(data_root: Path, run_id: str) -> list[Check]:
    run_id = validate_run_id(run_id)
    manifest = ManifestStore(data_root, SOURCE).load(run_id)
    if manifest is None:
        return [Check("manifest_present", False, f"no manifest for run {run_id}")]
    checks = [
        Check("manifest_present", True, f"format_version={manifest.format_version}"),
        Check(
            "ingest_succeeded",
            manifest.status is RunStatus.SUCCEEDED,
            f"status={manifest.status.value}",
        ),
        Check(
            "bronze_succeeded",
            manifest.bronze is not None and manifest.bronze.status is RunStatus.SUCCEEDED,
            f"bronze={manifest.bronze.status.value if manifest.bronze else None}",
        ),
    ]

    store = RawStore(data_root, SOURCE, run_id)
    artifacts = store.artifacts()
    errors = store.error_artifacts()
    try:
        for artifact in [*artifacts, *errors]:
            store.read_body(artifact)
        integrity = Check(
            "raw_checksums",
            True,
            f"{len(artifacts)} artifacts + {len(errors)} error evidence verified",
        )
    except (RawIntegrityError, FileNotFoundError) as exc:
        integrity = Check("raw_checksums", False, str(exc))
    checks.append(integrity)
    expected_raw = manifest.raw
    checks.append(
        Check(
            "raw_matches_manifest",
            expected_raw is not None
            and expected_raw.artifacts == len(artifacts)
            and expected_raw.digest == raw_digest(artifacts)
            and expected_raw.error_artifacts == len(errors),
            f"manifest={expected_raw.artifacts if expected_raw else None} disk={len(artifacts)}",
        )
    )

    tables: dict[str, list[Any]] = {}
    rows_by_entity = dict.fromkeys(ENTITIES, 0)
    file_problems: list[str] = []
    for ref in manifest.bronze_artifacts:
        path = data_root / ref.path
        if not path.exists():
            file_problems.append(f"missing {ref.path}")
            continue
        if sha256_file(path) != ref.sha256:
            file_problems.append(f"checksum mismatch {ref.path}")
        try:
            metadata = pq.ParquetFile(path).metadata
            table = pq.read_table(path)
        except (pa.ArrowInvalid, OSError) as exc:
            file_problems.append(f"unreadable {ref.path}: {exc}")
            continue
        codecs = {
            metadata.row_group(g).column(c).compression
            for g in range(metadata.num_row_groups)
            for c in range(metadata.num_columns)
        }
        if codecs - {"ZSTD"}:
            file_problems.append(f"{ref.path} codecs {sorted(codecs)}")
        if ref.entity and not table.schema.equals(bronze_schema(ref.entity)):
            file_problems.append(f"{ref.path} schema differs from the {ref.entity} contract")
        if ref.entity:
            rows_by_entity[ref.entity] += table.num_rows
            tables.setdefault(ref.entity, []).append(table)
    checks.append(
        Check(
            "bronze_files",
            not file_problems,
            "; ".join(file_problems) or f"{len(manifest.bronze_artifacts)} files, all ZSTD",
        )
    )

    count_problems = [
        f"{entity}: parquet={rows_by_entity[entity]} manifest={counters.rows_written}"
        for entity, counters in manifest.entities.items()
        if rows_by_entity[entity] != counters.rows_written
    ]
    balance_problems = [
        f"{entity}: read={c.rows_read} != written+quarantined+duplicates+out_of_scope"
        for entity, c in manifest.entities.items()
        if c.rows_read
        != c.rows_written + c.rows_quarantined + c.duplicates_dropped + c.rows_out_of_scope
    ]
    checks.append(Check("row_counts", not count_problems, "; ".join(count_problems) or "match"))
    checks.append(
        Check("row_balance", not balance_problems, "; ".join(balance_problems) or "balanced")
    )

    keys: dict[str, set[str]] = {}
    provenance_problems = []
    duplicate_problems = []
    for entity in ENTITIES:
        entity_keys: list[str] = []
        for table in tables.get(entity, []):
            for column in REQUIRED_PROVENANCE:
                nulls = table.column(column).null_count
                if nulls:
                    provenance_problems.append(f"{entity}.{column}: {nulls} nulls")
            if pc.any(pc.not_equal(table.column("run_id"), run_id)).as_py():
                provenance_problems.append(f"{entity}: rows from another run")
            entity_keys.extend(table.column("source_key").to_pylist())
        keys[entity] = set(entity_keys)
        if len(keys[entity]) != len(entity_keys):
            duplicate_problems.append(entity)
    checks.append(
        Check(
            "provenance_complete", not provenance_problems, "; ".join(provenance_problems) or "ok"
        )
    )
    checks.append(
        Check("unique_source_keys", not duplicate_problems, ", ".join(duplicate_problems) or "ok")
    )

    orphans = []
    for entity, parents in ((ITEMS, PROCUREMENTS), (RESULTS, ITEMS), (CONTRACTS, PROCUREMENTS)):
        for table in tables.get(entity, []):
            missing = set(table.column("parent_source_key").to_pylist()) - keys[parents]
            if missing:
                orphans.append(f"{entity}: {len(missing)} parents missing in {parents}")
    checks.append(Check("referential_integrity", not orphans, "; ".join(orphans) or "ok"))

    q_ref = manifest.quarantine.artifact
    if q_ref is None or not (data_root / q_ref.path).exists():
        checks.append(Check("quarantine", False, "quarantine file missing"))
    else:
        q_table = pq.read_table(data_root / q_ref.path)
        by_entity = sum(c.rows_quarantined for c in manifest.entities.values())
        checks.append(
            Check(
                "quarantine",
                q_table.schema.equals(QUARANTINE_SCHEMA)
                and q_table.num_rows == manifest.quarantine.rows == by_entity,
                f"file={q_table.num_rows} manifest={manifest.quarantine.rows} entities={by_entity}",
            )
        )
    return checks
