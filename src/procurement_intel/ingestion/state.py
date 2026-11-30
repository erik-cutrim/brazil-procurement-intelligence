"""Operational state kept apart from the run manifest (format version 1).

- Checkpoint (``manifests/source=<s>/checkpoints/<run_id>.json``): resume position of one run.
- Watermark (``manifests/source=<s>/watermark.json``): last source window fully captured by a
  successful full-scope incremental run (Compras.gov.br: only up to the newest publication
  day with records). Maps to a future ``ops.source_watermark`` row.
"""

from datetime import date, datetime
from pathlib import Path
from typing import Literal

from pydantic import BaseModel, ConfigDict, Field

from procurement_intel.ingestion.files import atomic_write_json
from procurement_intel.ingestion.run import DiscoveryCounters, validate_run_id


class WatermarkConflictError(Exception):
    """The watermark changed while the run was executing."""


class Checkpoint(BaseModel):
    model_config = ConfigDict(extra="forbid")

    format_version: Literal[1] = 1
    run_id: str
    source: str
    plan_fingerprint: str
    completed_units: list[str] = Field(default_factory=list)
    current_unit: str | None = None
    last_completed_page: int = 0
    enriched_keys: list[str] = Field(default_factory=list)
    discovery: DiscoveryCounters = Field(default_factory=DiscoveryCounters)
    # Newest publication day the source has shown records for in this run, for sources
    # whose watermark needs that evidence (Compras.gov.br). Saved with every listing page,
    # so a resumed run reaches the same value as a continuous one.
    publication_confirmed_to: date | None = None
    updated_at: datetime


class Watermark(BaseModel):
    model_config = ConfigDict(extra="forbid")

    format_version: Literal[1] = 1
    source: str
    kind: Literal["publication_date"] = "publication_date"
    value: date
    run_id: str
    updated_at: datetime


class StateStore:
    def __init__(self, data_root: Path, source: str) -> None:
        self.source = source
        self.dir = data_root / "manifests" / f"source={source}"

    @property
    def watermark_path(self) -> Path:
        return self.dir / "watermark.json"

    def checkpoint_path(self, run_id: str) -> Path:
        return self.dir / "checkpoints" / f"{validate_run_id(run_id)}.json"

    def load_checkpoint(self, run_id: str) -> Checkpoint | None:
        path = self.checkpoint_path(run_id)
        if not path.exists():
            return None
        return Checkpoint.model_validate_json(path.read_bytes())

    def save_checkpoint(self, checkpoint: Checkpoint) -> None:
        atomic_write_json(
            self.checkpoint_path(checkpoint.run_id), checkpoint.model_dump(mode="json")
        )

    def load_watermark(self) -> Watermark | None:
        if not self.watermark_path.exists():
            return None
        return Watermark.model_validate_json(self.watermark_path.read_bytes())

    def advance_watermark(
        self, value: date, *, run_id: str, now: datetime, expected_before: date | None
    ) -> Watermark | None:
        """Move the watermark forward to `value`. Never moves it backwards.

        Returns the new watermark, or None when `value` is not ahead of the current one.
        Raises WatermarkConflictError if another run changed it since `expected_before` was read.
        """
        current = self.load_watermark()
        current_value = current.value if current else None
        if current_value != expected_before:
            raise WatermarkConflictError(
                f"watermark changed during the run: expected {expected_before}, "
                f"found {current_value}"
            )
        if current_value is not None and value <= current_value:
            return None
        watermark = Watermark(source=self.source, value=value, run_id=run_id, updated_at=now)
        atomic_write_json(self.watermark_path, watermark.model_dump(mode="json"))
        return watermark
