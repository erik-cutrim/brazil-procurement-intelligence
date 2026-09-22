"""Batch job: build (and, if every gate passes, promote) one Silver run on local Spark.

    uv run --locked python spark/jobs/silver_build.py --all-eligible [--run-id ID]
    uv run --locked python spark/jobs/silver_build.py --input pncp:RUN --input comprasgov:RUN

Thin entrypoint: the logic lives in ``procurement_intel.silver`` (same as
``procintel silver build``). Local ``local[2]`` session only; no cluster, no daemon, no UI.
"""

import sys

from procurement_intel.cli import main

if __name__ == "__main__":
    raise SystemExit(main(["silver", "build", *sys.argv[1:]]))
