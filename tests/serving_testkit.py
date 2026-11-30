"""Helpers shared by the serving tests (PostgreSQL)."""

import os
from pathlib import Path

from procurement_intel.gold.build import build_gold_run

PASSWORD = os.environ.get("PROCINTEL_TEST_DATABASE_PASSWORD")


def rebuild_gold(root: Path, run_id: str) -> None:
    manifest = build_gold_run(root, run_id=run_id, silver_run_id="sample")
    assert manifest.status.value == "succeeded"
