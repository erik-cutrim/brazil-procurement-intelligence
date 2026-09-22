"""Bronze building blocks shared by every source: Arrow types, quarantine, deterministic
de-duplication, unmodelled-field capture and atomic ZSTD Parquet writes.

Bronze stays source-aligned: each source keeps its own column names and semantics; only the
provenance vocabulary (snake_case columns) and these mechanics are shared.
"""

import json
from collections import Counter
from dataclasses import dataclass, field
from datetime import datetime
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq

from procurement_intel.ingestion.contracts import SourceModel, Violation
from procurement_intel.ingestion.files import atomic_write_bytes, sha256_file
from procurement_intel.ingestion.run import ArtifactRef, EntityCounters

AMOUNT = pa.decimal128(38, 10)
LOCAL_TS = pa.timestamp("us")  # source local time (Brasília), no offset, as published
UTC_TS = pa.timestamp("us", tz="UTC")
S, I64, B, D = pa.string(), pa.int64(), pa.bool_(), pa.date32()

QUARANTINE_SCHEMA = pa.schema(
    [
        pa.field("entity", pa.string()),
        pa.field("source_key", pa.string()),
        pa.field("parent_source_key", pa.string()),
        pa.field("rule", pa.string()),
        pa.field("field", pa.string()),
        pa.field("value_preview", pa.string()),
        pa.field("message", pa.string()),
        pa.field("violation_count", pa.int64()),
        pa.field("violations_json", pa.string()),
        pa.field("run_id", pa.string()),
        pa.field("raw_artifact", pa.string()),
        pa.field("raw_sha256", pa.string()),
        pa.field("fetched_at", UTC_TS),
    ]
)


@dataclass(frozen=True)
class Origin:
    """Where a record was read from: one Raw response or one imported file."""

    raw_artifact: str  # path relative to DATA_ROOT
    raw_sha256: str
    fetched_at: datetime  # fetch time (API) or import time (file), UTC


@dataclass
class EntityOutput:
    rows: dict[str, dict[str, Any]] = field(default_factory=dict)
    counters: EntityCounters = field(default_factory=EntityCounters)
    drift: Counter[str] = field(default_factory=Counter)


def quarantine_row(
    entity: str,
    origin: Origin,
    violations: list[Violation],
    *,
    run_id: str,
    source_key: str | None,
    parent_key: str | None,
) -> dict[str, Any]:
    first = violations[0]
    return {
        "entity": entity,
        "source_key": source_key,
        "parent_source_key": parent_key,
        "rule": first.rule,
        "field": first.field,
        "value_preview": first.value_preview,
        "message": first.message,
        "violation_count": len(violations),
        "violations_json": json.dumps(
            [v.__dict__ for v in violations], ensure_ascii=False, sort_keys=True
        ),
        "run_id": run_id,
        "raw_artifact": origin.raw_artifact,
        "raw_sha256": origin.raw_sha256,
        "fetched_at": origin.fetched_at,
    }


def keep_latest(
    output: EntityOutput,
    source_key: str,
    row: dict[str, Any],
    *,
    by_source_update: bool = False,
) -> None:
    """Add a row; the same record seen twice in one run (e.g. listing pages shifting while
    paging) keeps the latest version, deterministically: the latest source update first
    when `by_source_update` (all rows of an imported file share one import time), then the
    latest fetch, then the record hash."""

    def rank(candidate: dict[str, Any]) -> tuple[Any, ...]:
        updated = candidate.get("source_updated_at") if by_source_update else None
        # Naive local timestamps of one source compare correctly as ISO text.
        return (
            updated is not None,
            updated.isoformat() if updated is not None else "",
            candidate["fetched_at"],
            candidate["record_hash"],
        )

    previous = output.rows.get(source_key)
    if previous is not None:
        output.counters.duplicates_dropped += 1
        if rank(previous) >= rank(row):
            return
    output.rows[source_key] = row


def unmodelled(record: SourceModel, prefix: str = "") -> dict[str, Any]:
    """Source fields not mapped to typed columns, keyed by dotted path, with raw values."""
    extra = {f"{prefix}{name}": value for name, value in (record.model_extra or {}).items()}
    for name in type(record).model_fields:
        value = getattr(record, name)
        if isinstance(value, SourceModel):
            extra.update(unmodelled(value, f"{prefix}{name}."))
    return extra


def write_parquet(path: Path, table: pa.Table) -> str:
    """Write ZSTD Parquet atomically; returns the file's SHA-256."""
    sink = pa.BufferOutputStream()
    pq.write_table(table, sink, compression="zstd", use_dictionary=True, write_statistics=True)
    atomic_write_bytes(path, sink.getvalue().to_pybytes())
    return sha256_file(path)


def write_quarantine(data_root: Path, path: Path, rows: list[dict[str, Any]]) -> ArtifactRef:
    ordered = sorted(
        rows,
        key=lambda r: (r["entity"], r["raw_artifact"], r["source_key"] or "", r["violations_json"]),
    )
    table = pa.Table.from_pylist(ordered, schema=QUARANTINE_SCHEMA)
    return ArtifactRef(
        path=path.relative_to(data_root).as_posix(),
        sha256=write_parquet(path, table),
        rows=table.num_rows,
        entity="quarantine",
    )
