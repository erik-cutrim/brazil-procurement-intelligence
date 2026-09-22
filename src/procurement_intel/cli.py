"""`procintel`: batch CLI for ingestion and data checks (local use only; not a network service).

    procintel ingest pncp  (--from D --to D | --incremental [--from D] [--to D]) [options]
    procintel bronze pncp  --run-id ID
    procintel quality check --run-id ID
    procintel pipeline sample [--fixtures-dir DIR] [--data-root DIR]

Structured logs go to stderr; a JSON summary goes to stdout. Exit code 0 = success,
1 = the run or a check failed, 2 = invalid arguments.
"""

import argparse
import asyncio
import json
import logging
import sys
from collections.abc import Sequence
from datetime import date
from pathlib import Path
from typing import Any

from procurement_intel.logging_config import configure_logging

logger = logging.getLogger(__name__)


def _date(value: str) -> date:
    try:
        return date.fromisoformat(value)
    except ValueError as exc:
        raise argparse.ArgumentTypeError(f"expected YYYY-MM-DD, got {value!r}") from exc


def _positive(value: str) -> int:
    number = int(value)
    if number < 1:
        raise argparse.ArgumentTypeError("must be >= 1")
    return number


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="procintel", description=__doc__.split("\n\n")[0])
    parser.add_argument(
        "--log-level", default="INFO", choices=["DEBUG", "INFO", "WARNING", "ERROR"]
    )
    commands = parser.add_subparsers(dest="command", required=True)

    ingest = commands.add_parser("ingest", help="fetch a source into Raw")
    ingest_sources = ingest.add_subparsers(dest="source", required=True)
    pncp = ingest_sources.add_parser("pncp", help="PNCP procurements, items, results, contracts")
    pncp.add_argument("--run-id", help="resume or name a run (default: generated)")
    pncp.add_argument("--from", dest="date_from", type=_date, help="first publication date")
    pncp.add_argument("--to", dest="date_to", type=_date, help="last publication date")
    pncp.add_argument(
        "--incremental",
        action="store_true",
        help="start after the watermark (minus overlap); --from only to bootstrap",
    )
    pncp.add_argument("--limit", type=_positive, help="stop after N procurements (partial run)")
    pncp.add_argument(
        "--modalidade",
        type=int,
        action="append",
        dest="modalidades",
        help="restrict to an active modalidade code from the PNCP domain table (repeatable)",
    )
    pncp.add_argument(
        "--max-requests",
        type=_positive,
        help="fail the run instead of sending more than N HTTP requests (safety budget)",
    )

    bronze = commands.add_parser("bronze", help="build Bronze Parquet from a run's Raw")
    bronze_sources = bronze.add_subparsers(dest="source", required=True)
    bronze_pncp = bronze_sources.add_parser("pncp")
    bronze_pncp.add_argument("--run-id", required=True)

    quality = commands.add_parser("quality", help="data checks")
    quality_commands = quality.add_subparsers(dest="action", required=True)
    check = quality_commands.add_parser("check", help="check one run's Raw, Bronze and quarantine")
    check.add_argument("--run-id", required=True)
    check.add_argument("--source", default="pncp", choices=["pncp"])

    pipeline = commands.add_parser("pipeline", help="end-to-end pipelines")
    pipeline_commands = pipeline.add_subparsers(dest="name", required=True)
    sample = pipeline_commands.add_parser("sample", help="offline PNCP sample from fixtures")
    sample.add_argument("--fixtures-dir", type=Path, default=Path("tests/fixtures/pncp/sample"))
    sample.add_argument("--data-root", type=Path, default=Path("data/sample"))
    return parser


def _emit(payload: dict[str, Any]) -> None:
    print(json.dumps(payload, ensure_ascii=False, indent=2, sort_keys=True, default=str))  # noqa: T201


def _ingest_pncp(args: argparse.Namespace) -> int:
    from procurement_intel.ingestion.config import IngestionSettings
    from procurement_intel.ingestion.http import utc_now
    from procurement_intel.ingestion.pncp import SOURCE
    from procurement_intel.ingestion.pncp.pipeline import (
        IngestRequest,
        incremental_range,
        run_ingest,
        source_today,
        validate_range,
    )
    from procurement_intel.ingestion.run import RunMode, new_run_id
    from procurement_intel.ingestion.state import StateStore

    settings = IngestionSettings()
    today = source_today()
    if args.incremental:
        if args.limit is not None or args.modalidades:
            raise ValueError("--incremental cannot be combined with --limit or --modalidade")
        watermark = StateStore(settings.data_root, SOURCE).load_watermark()
        window = incremental_range(
            watermark=watermark.value if watermark else None,
            bootstrap_from=args.date_from,
            date_to=args.date_to,
            overlap_days=settings.pncp_overlap_days,
            today=today,
        )
        if window is None:
            _emit({"status": "up_to_date", "watermark": watermark.value if watermark else None})
            return 0
        mode, (date_from, date_to) = RunMode.INCREMENTAL, window
    else:
        if args.date_from is None or args.date_to is None:
            raise ValueError("pass --from and --to, or --incremental")
        validate_range(args.date_from, args.date_to, today=today)
        mode, date_from, date_to = RunMode.RANGE, args.date_from, args.date_to

    request = IngestRequest(
        run_id=args.run_id or new_run_id(SOURCE, utc_now()),
        mode=mode,
        date_from=date_from,
        date_to=date_to,
        limit=args.limit,
        modalidades=tuple(sorted(set(args.modalidades))) if args.modalidades else None,
        max_requests=args.max_requests,
    )
    manifest = asyncio.run(run_ingest(settings, request))
    _emit(
        {
            "run_id": manifest.run_id,
            "status": manifest.status.value,
            "mode": manifest.mode.value,
            "scope": manifest.scope,
            "window": [manifest.parameters.date_from, manifest.parameters.date_to],
            "watermark_before": manifest.watermark_before,
            "watermark_after": manifest.watermark_after,
            "watermark_advanced": manifest.watermark_advanced,
            "discovery": manifest.discovery.model_dump(),
            "requests": manifest.requests.model_dump(),
            "raw": manifest.raw.model_dump() if manifest.raw else None,
            "error": manifest.error_summary.model_dump() if manifest.error_summary else None,
        }
    )
    return 0 if manifest.status.value == "succeeded" else 1


def _bronze_pncp(args: argparse.Namespace) -> int:
    from procurement_intel.ingestion.config import IngestionSettings
    from procurement_intel.ingestion.pncp.bronze import build_bronze

    manifest = build_bronze(IngestionSettings().data_root, args.run_id)
    _emit(
        {
            "run_id": manifest.run_id,
            "bronze": manifest.bronze.model_dump() if manifest.bronze else None,
            "entities": {k: v.model_dump() for k, v in manifest.entities.items()},
            "quarantine": manifest.quarantine.model_dump(),
            "schema_drift": manifest.schema_drift,
            "artifacts": [a.model_dump() for a in manifest.bronze_artifacts],
        }
    )
    return 0


def _checks_payload(checks: Sequence[Any]) -> tuple[int, dict[str, Any]]:
    failed = [c.name for c in checks if not c.ok]
    payload = {
        "passed": not failed,
        "failed": failed,
        "checks": [{"name": c.name, "ok": c.ok, "detail": c.detail} for c in checks],
    }
    return (0 if not failed else 1), payload


def _quality_check(args: argparse.Namespace) -> int:
    from procurement_intel.ingestion.config import IngestionSettings
    from procurement_intel.ingestion.pncp.quality import check_run

    code, payload = _checks_payload(check_run(IngestionSettings().data_root, args.run_id))
    _emit({"run_id": args.run_id, **payload})
    return code


def _pipeline_sample(args: argparse.Namespace) -> int:
    from procurement_intel.ingestion.pncp.sample import run_sample

    result = run_sample(args.fixtures_dir, args.data_root)
    code, payload = _checks_payload(result.checks)
    manifest = result.manifest
    _emit(
        {
            "run_id": manifest.run_id,
            "status": manifest.status.value,
            "data_root": str(args.data_root),
            "entities": {k: v.model_dump() for k, v in manifest.entities.items()},
            "quarantine": manifest.quarantine.model_dump(),
            "schema_drift": manifest.schema_drift,
            "bronze_artifacts": [a.model_dump() for a in manifest.bronze_artifacts],
            "raw_digest": manifest.raw.digest if manifest.raw else None,
            "quality": payload,
        }
    )
    return code if manifest.status.value == "succeeded" else 1


def main(argv: Sequence[str] | None = None) -> int:
    args = _parser().parse_args(argv)
    configure_logging(args.log_level, stream=sys.stderr)
    handlers = {
        ("ingest", "pncp"): _ingest_pncp,
        ("bronze", "pncp"): _bronze_pncp,
        ("quality", "check"): _quality_check,
        ("pipeline", "sample"): _pipeline_sample,
    }
    subcommand = {"ingest": "source", "bronze": "source", "quality": "action", "pipeline": "name"}
    key = (args.command, getattr(args, subcommand[args.command]))
    try:
        return handlers[key](args)
    except (ValueError, FileNotFoundError, FileExistsError) as exc:
        logger.error(
            "command failed", extra={"error_category": "invalid_request", "error": str(exc)}
        )
        print(f"procintel: error: {exc}", file=sys.stderr)  # noqa: T201
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
