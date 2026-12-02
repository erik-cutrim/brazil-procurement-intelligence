"""Run manifest: the persistent record of one pipeline run (format version 1).

Stored at ``manifests/source=<source>/runs/<run_id>.json``. Its fields map one-to-one
to a future ``ops.pipeline_run`` table.
"""

import re
import secrets
from datetime import date, datetime
from enum import StrEnum
from pathlib import Path
from typing import Literal

from pydantic import BaseModel, ConfigDict, Field

from procurement_intel.ingestion.files import atomic_write_json

RUN_ID_PATTERN = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,99}$")


class RunStatus(StrEnum):
    RUNNING = "running"
    SUCCEEDED = "succeeded"
    FAILED = "failed"


class RunMode(StrEnum):
    RANGE = "range"  # explicit --from/--to; never moves the watermark
    INCREMENTAL = "incremental"  # from the watermark (+ overlap); may move it
    SAMPLE = "sample"  # offline fixtures; never moves the watermark
    SNAPSHOT = "snapshot"  # versioned reference snapshot (catalogues); no watermark
    IMPORT = "import"  # explicit file import (official CSV); never moves the watermark


def new_run_id(source: str, now: datetime) -> str:
    return f"{source}-{now:%Y%m%dT%H%M%SZ}-{secrets.token_hex(3)}"


def validate_run_id(run_id: str) -> str:
    """Run IDs become path components, so only a safe character set is accepted."""
    if not RUN_ID_PATTERN.fullmatch(run_id):
        raise ValueError(f"invalid run id {run_id!r}: use letters, digits, '.', '_' or '-'")
    return run_id


class _Model(BaseModel):
    model_config = ConfigDict(extra="forbid")


class RunParameters(_Model):
    # Publication window (None for streams without one: catalogue snapshots, file imports).
    date_from: date | None = None
    date_to: date | None = None
    limit: int | None = None
    modalidades: list[int] | None = None
    max_requests: int | None = None
    # Catalogue snapshots: explicit codes and/or a page cap make the snapshot partial.
    catalog_codes: list[int] | None = None
    max_pages: int | None = None
    # File imports: official dataset name, the file as given and its declared origin URL.
    dataset: str | None = None
    source_file: str | None = None
    source_url: str | None = None


class ErrorSummary(_Model):
    stage: str
    category: str
    message: str


class StageResult(_Model):
    status: RunStatus
    started_at: datetime
    finished_at: datetime | None = None


class RequestCounters(_Model):
    logical_requests: int = 0
    http_attempts: int = 0
    retries: int = 0
    bytes_received: int = 0
    responses_by_status: dict[str, int] = Field(default_factory=dict)
    transport_errors: dict[str, int] = Field(default_factory=dict)
    raw_reused: int = 0


class DiscoveryCounters(_Model):
    units_total: int = 0
    units_completed: int = 0
    listing_pages: int = 0
    procurements_listed: int = 0
    procurements_enriched: int = 0
    procurements_not_enriched_invalid: int = 0
    # Unexpected child statuses met during the run, across attempts (each one failed the
    # attempt that met it; a later resume may still complete the run).
    child_fetch_failures: int = 0
    contracts_404_as_empty: int = 0
    # Listed procurements whose items the pncp API reports as not registered (kept, counted).
    items_unregistered: int = 0
    items_unregistered_keys: list[str] = Field(default_factory=list)
    # Reference data without enrichment (catalogue snapshots).
    records_listed: int = 0
    records_invalid: int = 0


class EntityCounters(_Model):
    rows_read: int = 0
    rows_written: int = 0
    rows_quarantined: int = 0
    duplicates_dropped: int = 0
    # Valid records outside the processed scope of a --limit run (listing pages return more
    # records than the limit); counted, not written, so Bronze never implies missing children.
    rows_out_of_scope: int = 0
    # Rows an official file marks as no longer current (e.g. Compras.gov.br CSV
    # ``ind_atual = False``); counted, not written.
    rows_superseded: int = 0


class ArtifactRef(_Model):
    path: str  # relative to DATA_ROOT
    sha256: str
    rows: int | None = None
    entity: str | None = None


class RawSummary(_Model):
    root: str
    artifacts: int
    bytes: int
    digest: str
    # Rejected responses kept as evidence under errors/ (not part of `digest`).
    error_artifacts: int = 0


class QuarantineSummary(_Model):
    rows: int = 0
    by_entity: dict[str, int] = Field(default_factory=dict)
    by_rule: dict[str, int] = Field(default_factory=dict)
    artifact: ArtifactRef | None = None


class ModalidadeRef(_Model):
    codigo: int
    nome: str


class RunManifest(_Model):
    format_version: Literal[1] = 1
    run_id: str
    source: str
    # Sub-stream of a source with several ingestion paths (e.g. Compras.gov.br
    # "modern", "legacy", "catalog_material", "csv_itens"); None for single-stream sources.
    stream: str | None = None
    mode: RunMode
    scope: Literal["full", "limited"]
    parameters: RunParameters
    plan_fingerprint: str
    status: RunStatus
    started_at: datetime
    finished_at: datetime | None = None
    effective_from: date | None = None
    effective_to: date | None = None
    watermark_before: date | None = None
    # Date a succeeded, complete, full-scope incremental run proposed for the watermark:
    # the end of the queried window, or, for a source whose publication lag is not
    # guaranteed, the newest day it has shown records for (None: no such day).
    watermark_candidate: date | None = None
    watermark_after: date | None = None
    watermark_advanced: bool = False
    # Why the watermark stops short of the end of the queried window, when it does.
    watermark_note: str | None = None
    ingest: StageResult | None = None
    bronze: StageResult | None = None
    modalidades: list[ModalidadeRef] = Field(default_factory=list)
    discovery: DiscoveryCounters = Field(default_factory=DiscoveryCounters)
    requests: RequestCounters = Field(default_factory=RequestCounters)
    raw: RawSummary | None = None
    entities: dict[str, EntityCounters] = Field(default_factory=dict)
    bronze_artifacts: list[ArtifactRef] = Field(default_factory=list)
    quarantine: QuarantineSummary = Field(default_factory=QuarantineSummary)
    schema_drift: dict[str, dict[str, int]] = Field(default_factory=dict)
    error_summary: ErrorSummary | None = None


class ManifestStore:
    def __init__(self, data_root: Path, source: str) -> None:
        self.dir = data_root / "manifests" / f"source={source}" / "runs"

    def path(self, run_id: str) -> Path:
        return self.dir / f"{validate_run_id(run_id)}.json"

    def load(self, run_id: str) -> RunManifest | None:
        path = self.path(run_id)
        if not path.exists():
            return None
        return RunManifest.model_validate_json(path.read_bytes())

    def save(self, manifest: RunManifest) -> None:
        atomic_write_json(self.path(manifest.run_id), manifest.model_dump(mode="json"))
