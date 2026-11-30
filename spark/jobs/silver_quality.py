"""Batch job: print the quality gates of one Silver run (exit 1 when it did not pass).

    uv run --locked python spark/jobs/silver_quality.py --run-id ID

Thin entrypoint over ``procintel silver quality``.
"""

import sys

from procurement_intel.cli import main

if __name__ == "__main__":
    raise SystemExit(main(["silver", "quality", *sys.argv[1:]]))
