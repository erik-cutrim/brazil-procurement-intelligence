"""`procintel`: batch CLI for ingestion, Silver and data checks (local use only; no service).

Sources (Raw, then Bronze):
    procintel ingest pncp            (--from D --to D | --incremental [--from D] [--to D]) [...]
    procintel ingest compras         (--from D --to D | --incremental [--from D] [--to D]) [...]
        Lei 14.133 procurements by publication day (API); only this stream has a watermark.
    procintel ingest compras-legacy  --from D --to D [--limit N]
        Bounded federal legacy slice (Lei 8.666 licitações and their items). Range only.
    procintel ingest compras-catalog --kind material|service [--code N ...] [--max-pages N]
        CATMAT/CATSER snapshot: all pages, or a partial snapshot (codes or a page cap).
    procintel import compras-csv     --dataset contratacoes|itens|resultados --file PATH
        Backfill from one official CSV file already downloaded; never moves a watermark.
    procintel bronze pncp|compras    --run-id ID
    procintel quality check          --run-id ID [--source pncp|comprasgov]

CNPJ registry (Receita Federal open data, monthly releases):
    procintel ingest cnpj  [--release YYYY-MM]        latest release by default; resumable
    procintel bronze cnpj  --release YYYY-MM [--scan-id ID] [--input SOURCE:RUN_ID ...]
        Scan the release for the CNPJs the procurement runs reference (all eligible by default).

Silver (local Spark, batch):
    procintel silver build   (--input SOURCE:RUN_ID ... | --all-eligible) [--run-id ID]
    procintel silver quality --run-id ID
    procintel silver spark-check

Gold (dbt on DuckDB, batch) and serving (PostgreSQL):
    procintel gold build   --silver-run ID [--run-id ID]
    procintel db migrate                               ops schema and search setup (Alembic)
    procintel publish      --gold-run ID [--embedding-model KEY] [--vector-index exact|hnsw]
        Atomic swap of the serving schema (with the run's embeddings for that model).

Search (local embeddings, Stage 6):
    procintel embed        --gold-run ID --model KEY   embed search documents (cached by text)
    procintel eval search  --gold-run ID --model KEY ... [--limit N]
        Catalogue-labelled retrieval benchmark on the published run (lexical, dense, hybrid).

Daily batch (sources -> publication; one at a time per DATA_ROOT):
    procintel refresh [--bootstrap-from D] [--embedding-model KEY|none] [--vector-index exact|hnsw]

End to end, offline:
    procintel pipeline sample [--data-root DIR]

Structured logs go to stderr; a JSON summary goes to stdout. Exit code 0 = success,
1 = the run or a check failed, 2 = invalid arguments.
"""

import argparse
import asyncio
import json
import logging
import sys
from collections.abc import Callable, Sequence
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


def _window_options(parser: argparse.ArgumentParser, *, incremental: bool) -> None:
    parser.add_argument("--run-id", help="resume or name a run (default: generated)")
    parser.add_argument("--from", dest="date_from", type=_date, help="first publication date")
    parser.add_argument("--to", dest="date_to", type=_date, help="last publication date")
    if incremental:
        parser.add_argument(
            "--incremental",
            action="store_true",
            help="start after the watermark (minus overlap); --from only to bootstrap",
        )
    parser.add_argument("--limit", type=_positive, help="stop after N procurements (partial run)")
    parser.add_argument(
        "--max-requests",
        type=_positive,
        help="fail the run instead of sending more than N HTTP requests (safety budget)",
    )


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="procintel",
        description=(__doc__ or "").split("\n\n")[0],
        epilog=(__doc__ or "").split("\n\n", 1)[1],
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    parser.add_argument(
        "--log-level", default="INFO", choices=["DEBUG", "INFO", "WARNING", "ERROR"]
    )
    commands = parser.add_subparsers(dest="command", required=True)

    ingest = commands.add_parser("ingest", help="fetch a source into Raw")
    ingest_sources = ingest.add_subparsers(dest="source", required=True)
    pncp = ingest_sources.add_parser("pncp", help="PNCP procurements, items, results, contracts")
    _window_options(pncp, incremental=True)
    pncp.add_argument(
        "--modalidade",
        type=int,
        action="append",
        dest="modalidades",
        help="restrict to an active modalidade code from the PNCP domain table (repeatable)",
    )
    compras = ingest_sources.add_parser(
        "compras",
        help="Compras.gov.br Lei 14.133 procurements, items and results (API, incremental)",
        description=(
            "Discovery by Compras.gov.br modalidade (Manual v2.0 §10.1) x publication day; "
            "items and results through the _Id endpoints of each idCompra. --incremental "
            "reads from the watermark (minus overlap) up to today minus the observed "
            "publication lag, and moves the watermark only up to the newest day with records."
        ),
    )
    _window_options(compras, incremental=True)
    compras.add_argument(
        "--modalidade",
        type=int,
        action="append",
        dest="modalidades",
        help="restrict to a Compras.gov.br modalidade code (repeatable; partial run)",
    )
    legacy = ingest_sources.add_parser(
        "compras-legacy",
        help="bounded federal legacy slice: licitações (pertence14133=false) and their items",
    )
    _window_options(legacy, incremental=False)
    cnpj = ingest_sources.add_parser(
        "cnpj", help="Receita Federal CNPJ open data: one monthly release into Raw (resumable)"
    )
    cnpj.add_argument("--release", help="YYYY-MM (default: the latest on the share)")
    catalog = ingest_sources.add_parser(
        "compras-catalog",
        help="CATMAT/CATSER item catalogue snapshot (versioned; never part of a procurement run)",
    )
    catalog.add_argument("--run-id", help="name the snapshot run (default: generated)")
    catalog.add_argument("--kind", required=True, choices=["material", "service"])
    catalog.add_argument(
        "--code",
        type=_positive,
        action="append",
        dest="codes",
        help="only this catalogue code (repeatable; partial snapshot)",
    )
    catalog.add_argument("--max-pages", type=_positive, help="stop after N pages (partial)")
    catalog.add_argument(
        "--max-requests",
        type=_positive,
        help="fail the run instead of sending more than N HTTP requests (safety budget)",
    )

    importer = commands.add_parser("import", help="import an official file into Raw")
    import_sources = importer.add_subparsers(dest="source", required=True)
    csv_import = import_sources.add_parser(
        "compras-csv",
        help="one official Compras.gov.br CSV file (backfill path)",
        description=(
            "Imports one file already downloaded from the official repository "
            "(https://repositorio.dados.gov.br/seges/comprasgov/). The file is copied into "
            "Raw with its SHA-256; its header must match the official dataset. No download, "
            "no crawling, no watermark."
        ),
    )
    csv_import.add_argument("--run-id", help="name the import run (default: generated)")
    csv_import.add_argument(
        "--dataset", required=True, choices=["contratacoes", "itens", "resultados"]
    )
    csv_import.add_argument("--file", type=Path, required=True, help="local CSV file")
    csv_import.add_argument(
        "--source-url", help="official URL the file was downloaded from (recorded as origin)"
    )

    bronze = commands.add_parser("bronze", help="build Bronze Parquet from a run's Raw")
    bronze_sources = bronze.add_subparsers(dest="source", required=True)
    bronze_sources.add_parser("pncp").add_argument("--run-id", required=True)
    bronze_sources.add_parser("compras").add_argument("--run-id", required=True)
    cnpj_bronze = bronze_sources.add_parser(
        "cnpj", help="scan a CNPJ release for the CNPJs referenced by procurement runs"
    )
    cnpj_bronze.add_argument("--release", required=True, help="YYYY-MM (downloaded)")
    cnpj_bronze.add_argument("--scan-id", help="name the scan (default: generated)")
    cnpj_bronze.add_argument(
        "--input",
        dest="inputs",
        action="append",
        default=[],
        metavar="SOURCE:RUN_ID",
        help="procurement run defining the scope (repeatable; default: every eligible run)",
    )

    quality = commands.add_parser("quality", help="data checks")
    quality_commands = quality.add_subparsers(dest="action", required=True)
    check = quality_commands.add_parser("check", help="check one run's Raw, Bronze and quarantine")
    check.add_argument("--run-id", required=True)
    check.add_argument("--source", default="pncp", choices=["pncp", "comprasgov"])

    silver = commands.add_parser("silver", help="canonical Silver (local Spark, batch)")
    silver_commands = silver.add_subparsers(dest="action", required=True)
    build = silver_commands.add_parser(
        "build",
        help="integrate eligible Bronze runs into a Silver run (promoted only if gates pass)",
    )
    build.add_argument("--run-id", help="name the Silver run (default: generated)")
    build.add_argument(
        "--cnpj-scan", help="CNPJ registry scan to join (company and establishment entities)"
    )
    inputs = build.add_mutually_exclusive_group(required=True)
    inputs.add_argument(
        "--input",
        action="append",
        dest="inputs",
        metavar="SOURCE:RUN_ID",
        help="an input run, e.g. pncp:pncp-2026... or comprasgov:... (repeatable)",
    )
    inputs.add_argument(
        "--all-eligible",
        action="store_true",
        help="every succeeded, checked, full-scope run on disk",
    )
    silver_quality = silver_commands.add_parser("quality", help="show a Silver run's gates")
    silver_quality.add_argument("--run-id", required=True)
    silver_commands.add_parser("spark-check", help="start local Spark once and report versions")

    gold = commands.add_parser("gold", help="Gold marts (dbt on DuckDB, batch)")
    gold_commands = gold.add_subparsers(dest="action", required=True)
    gold_build = gold_commands.add_parser(
        "build", help="build and test the marts of one Silver run (promoted only if all pass)"
    )
    gold_build.add_argument("--silver-run", required=True)
    gold_build.add_argument("--run-id", help="name the Gold run (default: generated)")

    database = commands.add_parser("db", help="serving database administration")
    database_commands = database.add_subparsers(dest="action", required=True)
    database_commands.add_parser("migrate", help="apply pending ops migrations (Alembic)")

    publish = commands.add_parser("publish", help="publish a Gold run into PostgreSQL")
    publish.add_argument("--gold-run", required=True)
    publish.add_argument("--embedding-model", help="also publish the run's embeddings (model key)")
    publish.add_argument("--vector-index", choices=["exact", "hnsw"], default="exact")

    embed = commands.add_parser("embed", help="embed a Gold run's search documents (local CPU)")
    embed.add_argument("--gold-run", required=True)
    embed.add_argument("--model", required=True, help="embedding model key (see search/models.py)")

    evaluation = commands.add_parser("eval", help="evaluations")
    evaluation_commands = evaluation.add_subparsers(dest="action", required=True)
    eval_search = evaluation_commands.add_parser(
        "search", help="catalogue-labelled retrieval benchmark on the published run"
    )
    eval_search.add_argument("--gold-run", required=True)
    eval_search.add_argument(
        "--model", dest="models", action="append", default=[], help="model key (repeatable)"
    )
    eval_search.add_argument("--limit", type=_positive, default=200, help="queries (max)")

    refresh = commands.add_parser(
        "refresh", help="daily batch: ingest, Bronze, CNPJ scan, Silver, Gold, embed, publish"
    )
    refresh.add_argument(
        "--bootstrap-from",
        type=_date,
        help="first publication day for a source without a watermark (default: 7 days ago)",
    )
    refresh.add_argument(
        "--embedding-model", default="e5-small", help="model key, or 'none' (lexical only)"
    )
    refresh.add_argument("--vector-index", choices=["exact", "hnsw"], default="exact")
    refresh.add_argument(
        "--source",
        dest="sources",
        action="append",
        choices=["pncp", "comprasgov"],
        help="procurement sources to ingest (repeatable; default: both)",
    )

    pipeline = commands.add_parser("pipeline", help="end-to-end pipelines")
    pipeline_commands = pipeline.add_subparsers(dest="name", required=True)
    sample = pipeline_commands.add_parser(
        "sample",
        help="offline pipeline from synthetic fixtures: PNCP + Compras.gov.br -> Silver",
    )
    sample.add_argument("--pncp-fixtures", type=Path, default=Path("tests/fixtures/pncp/sample"))
    sample.add_argument(
        "--compras-fixtures", type=Path, default=Path("tests/fixtures/comprasgov/sample")
    )
    sample.add_argument("--compras-csv", type=Path, default=Path("tests/fixtures/comprasgov/csv"))
    sample.add_argument("--cnpj-fixtures", type=Path, default=Path("tests/fixtures/cnpj/sample"))
    sample.add_argument("--data-root", type=Path, default=Path("data/sample"))
    return parser


def _emit(payload: dict[str, Any]) -> None:
    print(json.dumps(payload, ensure_ascii=False, indent=2, sort_keys=True, default=str))  # noqa: T201


def _window(
    args: argparse.Namespace,
    *,
    source: str,
    overlap_days: int,
    lag_days: int,
    today: date,
    data_root: Path,
) -> tuple[Any, date, date] | None:
    """(mode, from, to) for a range or incremental run; None when already up to date."""
    from procurement_intel.ingestion.engine import incremental_range, validate_range
    from procurement_intel.ingestion.run import RunMode
    from procurement_intel.ingestion.state import StateStore

    if getattr(args, "incremental", False):
        if args.limit is not None or args.modalidades:
            raise ValueError("--incremental cannot be combined with --limit or --modalidade")
        watermark = StateStore(data_root, source).load_watermark()
        window = incremental_range(
            watermark=watermark.value if watermark else None,
            bootstrap_from=args.date_from,
            date_to=args.date_to,
            overlap_days=overlap_days,
            today=today,
            lag_days=lag_days,
        )
        if window is None:
            _emit({"status": "up_to_date", "watermark": watermark.value if watermark else None})
            return None
        return RunMode.INCREMENTAL, window[0], window[1]
    if args.date_from is None or args.date_to is None:
        raise ValueError("pass --from and --to, or --incremental")
    validate_range(args.date_from, args.date_to, today=today)
    return RunMode.RANGE, args.date_from, args.date_to


def _ingest_summary(manifest: Any) -> int:
    _emit(
        {
            "run_id": manifest.run_id,
            "source": manifest.source,
            "stream": manifest.stream,
            "status": manifest.status.value,
            "mode": manifest.mode.value,
            "scope": manifest.scope,
            "window": [manifest.parameters.date_from, manifest.parameters.date_to],
            "effective_window": [manifest.effective_from, manifest.effective_to],
            "watermark_before": manifest.watermark_before,
            "watermark_candidate": manifest.watermark_candidate,
            "watermark_after": manifest.watermark_after,
            "watermark_advanced": manifest.watermark_advanced,
            "watermark_note": manifest.watermark_note,
            "discovery": manifest.discovery.model_dump(),
            "requests": manifest.requests.model_dump(),
            "raw": manifest.raw.model_dump() if manifest.raw else None,
            "error": manifest.error_summary.model_dump() if manifest.error_summary else None,
        }
    )
    return 0 if manifest.status.value == "succeeded" else 1


def _ingest_pncp(args: argparse.Namespace) -> int:
    from procurement_intel.ingestion.config import IngestionSettings
    from procurement_intel.ingestion.http import utc_now
    from procurement_intel.ingestion.pncp import SOURCE
    from procurement_intel.ingestion.pncp.pipeline import IngestRequest, run_ingest, source_today
    from procurement_intel.ingestion.run import new_run_id

    settings = IngestionSettings()
    window = _window(
        args,
        source=SOURCE,
        overlap_days=settings.pncp_overlap_days,
        lag_days=1,
        today=source_today(),
        data_root=settings.data_root,
    )
    if window is None:
        return 0
    mode, date_from, date_to = window
    request = IngestRequest(
        run_id=args.run_id or new_run_id(SOURCE, utc_now()),
        mode=mode,
        date_from=date_from,
        date_to=date_to,
        limit=args.limit,
        modalidades=tuple(sorted(set(args.modalidades))) if args.modalidades else None,
        max_requests=args.max_requests,
    )
    return _ingest_summary(asyncio.run(run_ingest(settings, request)))


def _ingest_compras(args: argparse.Namespace) -> int:
    from procurement_intel.ingestion.comprasgov import SOURCE
    from procurement_intel.ingestion.comprasgov.pipeline import ModernRequest, run_modern_ingest
    from procurement_intel.ingestion.config import IngestionSettings
    from procurement_intel.ingestion.http import utc_now
    from procurement_intel.ingestion.pncp.pipeline import source_today
    from procurement_intel.ingestion.run import new_run_id

    settings = IngestionSettings()
    window = _window(
        args,
        source=SOURCE,
        overlap_days=settings.comprasgov_overlap_days,
        lag_days=settings.comprasgov_publication_lag_days,
        today=source_today(),
        data_root=settings.data_root,
    )
    if window is None:
        return 0
    mode, date_from, date_to = window
    request = ModernRequest(
        run_id=args.run_id or new_run_id(SOURCE, utc_now()),
        mode=mode,
        date_from=date_from,
        date_to=date_to,
        limit=args.limit,
        modalidades=tuple(sorted(set(args.modalidades))) if args.modalidades else None,
        max_requests=args.max_requests,
    )
    return _ingest_summary(asyncio.run(run_modern_ingest(settings, request)))


def _ingest_compras_legacy(args: argparse.Namespace) -> int:
    from procurement_intel.ingestion.comprasgov import SOURCE
    from procurement_intel.ingestion.comprasgov.pipeline import LegacyRequest, run_legacy_ingest
    from procurement_intel.ingestion.config import IngestionSettings
    from procurement_intel.ingestion.http import utc_now
    from procurement_intel.ingestion.pncp.pipeline import source_today
    from procurement_intel.ingestion.run import new_run_id

    settings = IngestionSettings()
    args.modalidades = None
    window = _window(
        args,
        source=SOURCE,
        overlap_days=0,
        lag_days=1,
        today=source_today(),
        data_root=settings.data_root,
    )
    assert window is not None  # noqa: S101 - ranges are never "up to date"
    _, date_from, date_to = window
    request = LegacyRequest(
        run_id=args.run_id or new_run_id(f"{SOURCE}-legacy", utc_now()),
        date_from=date_from,
        date_to=date_to,
        limit=args.limit,
        max_requests=args.max_requests,
    )
    return _ingest_summary(asyncio.run(run_legacy_ingest(settings, request)))


def _ingest_compras_catalog(args: argparse.Namespace) -> int:
    from procurement_intel.ingestion.comprasgov import SOURCE
    from procurement_intel.ingestion.comprasgov.pipeline import CatalogRequest, run_catalog_ingest
    from procurement_intel.ingestion.config import IngestionSettings
    from procurement_intel.ingestion.http import utc_now
    from procurement_intel.ingestion.run import new_run_id

    settings = IngestionSettings()
    request = CatalogRequest(
        run_id=args.run_id or new_run_id(f"{SOURCE}-catalog-{args.kind}", utc_now()),
        kind=args.kind,
        codes=tuple(args.codes) if args.codes else None,
        max_pages=args.max_pages,
        max_requests=args.max_requests,
    )
    return _ingest_summary(asyncio.run(run_catalog_ingest(settings, request)))


def _import_compras_csv(args: argparse.Namespace) -> int:
    from procurement_intel.ingestion.comprasgov import SOURCE
    from procurement_intel.ingestion.comprasgov.csv_import import CsvImportRequest, import_csv
    from procurement_intel.ingestion.config import IngestionSettings
    from procurement_intel.ingestion.http import utc_now
    from procurement_intel.ingestion.run import new_run_id

    request = CsvImportRequest(
        run_id=args.run_id or new_run_id(f"{SOURCE}-csv-{args.dataset}", utc_now()),
        dataset=args.dataset,
        file=args.file,
        source_url=args.source_url,
    )
    manifest = import_csv(IngestionSettings(), request)
    _emit(
        {
            "run_id": manifest.run_id,
            "source": manifest.source,
            "stream": manifest.stream,
            "status": manifest.status.value,
            "raw": manifest.raw.model_dump() if manifest.raw else None,
            "schema_drift": manifest.schema_drift,
            "error": manifest.error_summary.model_dump() if manifest.error_summary else None,
        }
    )
    return 0 if manifest.status.value == "succeeded" else 1


def _share_client(settings: Any) -> Any:
    from procurement_intel.ingestion.cnpj.share import ShareClient
    from procurement_intel.ingestion.http import RetryPolicy

    return ShareClient(
        settings.cnpj_share_url,
        user_agent=settings.http_user_agent,
        connect_timeout=settings.http_connect_timeout_seconds,
        read_timeout=settings.http_read_timeout_seconds,
        retry=RetryPolicy(
            max_attempts=settings.http_max_attempts,
            backoff_base_seconds=settings.http_backoff_base_seconds,
            backoff_max_seconds=settings.http_backoff_max_seconds,
        ),
    )


def _ingest_cnpj(args: argparse.Namespace) -> int:
    from procurement_intel.ingestion.cnpj.pipeline import ingest_release
    from procurement_intel.ingestion.config import IngestionSettings
    from procurement_intel.ingestion.run import RunStatus

    settings = IngestionSettings()
    with _share_client(settings) as client:
        manifest = ingest_release(settings.data_root, client, args.release)
    _emit(
        {
            "release": manifest.release,
            "status": manifest.status.value,
            "downloaded": manifest.downloaded,
            "reused": manifest.reused,
            "bytes": sum(f.size for f in manifest.files.values()),
            "error": manifest.error_summary.model_dump() if manifest.error_summary else None,
        }
    )
    return 0 if manifest.status is RunStatus.SUCCEEDED else 1


def _bronze_cnpj(args: argparse.Namespace) -> int:
    from procurement_intel.ingestion.cnpj import SOURCE
    from procurement_intel.ingestion.cnpj.bronze import build_scan
    from procurement_intel.ingestion.cnpj.scope import referenced_cnpjs
    from procurement_intel.ingestion.config import IngestionSettings
    from procurement_intel.ingestion.http import utc_now
    from procurement_intel.ingestion.run import RunStatus, new_run_id
    from procurement_intel.silver.inputs import discover_eligible, parse_input, resolve_inputs

    data_root = IngestionSettings().data_root
    specs = (
        [parse_input(spec) for spec in args.inputs]
        if args.inputs
        else discover_eligible(data_root)[0]
    )
    runs = resolve_inputs(data_root, specs, sample=False)
    files = [
        (run.source, entity, path)
        for run in runs
        for entity, refs in run.bronze.items()
        for path, _ in refs
    ]
    manifest = build_scan(
        data_root,
        scan_id=args.scan_id or new_run_id(SOURCE, utc_now()),
        release=args.release,
        scope=referenced_cnpjs(data_root, files),
        inputs=[run.label for run in runs],
    )
    _emit(manifest.model_dump(mode="json", exclude={"files"}))
    return 0 if manifest.status is RunStatus.SUCCEEDED else 1


def _bronze_summary(manifest: Any) -> int:
    _emit(
        {
            "run_id": manifest.run_id,
            "source": manifest.source,
            "bronze": manifest.bronze.model_dump() if manifest.bronze else None,
            "entities": {k: v.model_dump() for k, v in manifest.entities.items()},
            "quarantine": manifest.quarantine.model_dump(),
            "schema_drift": manifest.schema_drift,
            "artifacts": [a.model_dump() for a in manifest.bronze_artifacts],
        }
    )
    return 0


def _bronze_pncp(args: argparse.Namespace) -> int:
    from procurement_intel.ingestion.config import IngestionSettings
    from procurement_intel.ingestion.pncp.bronze import build_bronze

    return _bronze_summary(build_bronze(IngestionSettings().data_root, args.run_id))


def _bronze_compras(args: argparse.Namespace) -> int:
    from procurement_intel.ingestion.comprasgov.bronze import build_bronze
    from procurement_intel.ingestion.config import IngestionSettings

    return _bronze_summary(build_bronze(IngestionSettings().data_root, args.run_id))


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
    from procurement_intel.silver.inputs import CHECKERS

    checks = CHECKERS[args.source](IngestionSettings().data_root, args.run_id)
    code, payload = _checks_payload(checks)
    _emit({"run_id": args.run_id, "source": args.source, **payload})
    return code


def _silver_summary(data_root: Path, manifest: Any, extra: dict[str, Any] | None = None) -> int:
    report = {}
    if manifest.report and (data_root / manifest.report).exists():
        report = json.loads((data_root / manifest.report).read_text(encoding="utf-8"))
    _emit(
        {
            "silver_run_id": manifest.silver_run_id,
            "kind": manifest.kind,
            "status": manifest.status.value,
            "location": manifest.location,
            "report": manifest.report,
            "gates": report.get("gates", []),
            "gates_failed": manifest.gates_failed,
            "row_counts": report.get("row_counts"),
            "logical_digests": report.get("logical_digests"),
            "error": manifest.error_summary.model_dump() if manifest.error_summary else None,
            **(extra or {}),
        }
    )
    return 0 if manifest.status.value == "succeeded" else 1


def _silver_build(args: argparse.Namespace) -> int:
    from procurement_intel.ingestion.config import IngestionSettings
    from procurement_intel.ingestion.http import utc_now
    from procurement_intel.ingestion.run import new_run_id
    from procurement_intel.silver.build import SilverRequest, build_silver_run
    from procurement_intel.silver.inputs import discover_eligible, parse_input

    data_root = IngestionSettings().data_root
    extra: dict[str, Any] = {}
    if args.all_eligible:
        inputs, skipped = discover_eligible(data_root)
        extra["skipped_inputs"] = skipped
    else:
        inputs = [parse_input(spec) for spec in args.inputs]
    request = SilverRequest(
        run_id=args.run_id or new_run_id("silver", utc_now()),
        inputs=inputs,
        cnpj_scan=args.cnpj_scan,
    )
    return _silver_summary(data_root, build_silver_run(data_root, request), extra)


def _silver_quality(args: argparse.Namespace) -> int:
    from procurement_intel.ingestion.config import IngestionSettings
    from procurement_intel.silver.build import load_manifest

    data_root = IngestionSettings().data_root
    manifest = load_manifest(data_root, args.run_id)
    if manifest is None:
        raise FileNotFoundError(f"no Silver manifest for run {args.run_id}")
    return _silver_summary(data_root, manifest)


def _silver_spark_check(args: argparse.Namespace) -> int:
    import shutil

    from pyspark.sql import functions

    from procurement_intel.ingestion.config import IngestionSettings
    from procurement_intel.silver.spark import SPARK_CONF, spark_session

    work_dir = IngestionSettings().data_root / "tmp" / "spark" / "spark-check"
    try:
        with spark_session(work_dir) as spark:
            jvm = spark.sparkContext._jvm  # read-only lookup of the JVM version
            assert jvm is not None  # noqa: S101
            row = spark.range(1000).agg(functions.sum("id").alias("total")).first()
            payload = {
                "spark_version": spark.version,
                "java_version": jvm.java.lang.System.getProperty("java.version"),
                "python": sys.executable,
                "master": spark.sparkContext.master,
                "ui_url": spark.sparkContext.uiWebUrl,
                "driver_bind_address": spark.conf.get("spark.driver.bindAddress"),
                "configured": SPARK_CONF,
                "job_ok": row is not None and row["total"] == 499500,
            }
    finally:
        shutil.rmtree(work_dir, ignore_errors=True)
    _emit(payload)
    return 0 if payload["job_ok"] and payload["ui_url"] is None else 1


def _gold_build(args: argparse.Namespace) -> int:
    from procurement_intel.gold.build import build_gold_run
    from procurement_intel.ingestion.config import IngestionSettings
    from procurement_intel.ingestion.http import utc_now
    from procurement_intel.ingestion.run import RunStatus, new_run_id

    manifest = build_gold_run(
        IngestionSettings().data_root,
        run_id=args.run_id or new_run_id("gold", utc_now()),
        silver_run_id=args.silver_run,
    )
    _emit(manifest.model_dump(mode="json"))
    return 0 if manifest.status is RunStatus.SUCCEEDED else 1


def _db_migrate(args: argparse.Namespace) -> int:
    from procurement_intel.serving.config import ServingSettings
    from procurement_intel.serving.publish import apply_migrations

    apply_migrations(ServingSettings())
    _emit({"migrated": True})
    return 0


def _models_dir(data_root: Path) -> Path:
    import os

    return Path(os.environ.get("EMBEDDING_MODELS_DIR", data_root / "models"))


def _embed(args: argparse.Namespace) -> int:
    from procurement_intel.ingestion.config import IngestionSettings
    from procurement_intel.search.embedder import Embedder
    from procurement_intel.search.index import build_embeddings
    from procurement_intel.search.models import get_model

    data_root = IngestionSettings().data_root
    encoder = Embedder(get_model(args.model), _models_dir(data_root))
    manifest = build_embeddings(data_root, args.gold_run, encoder)
    _emit(manifest.model_dump(mode="json"))
    return 0


def _eval_search(args: argparse.Namespace) -> int:
    from functools import partial

    import psycopg

    from procurement_intel.ingestion.config import IngestionSettings
    from procurement_intel.ingestion.files import atomic_write_json
    from procurement_intel.search.embedder import Embedder
    from procurement_intel.search.evaluate import evaluate
    from procurement_intel.search.models import get_model
    from procurement_intel.serving.config import ServingSettings

    data_root = IngestionSettings().data_root
    models_dir = _models_dir(data_root)
    encoders = [partial(Embedder, get_model(key), models_dir) for key in args.models]
    with psycopg.connect(**ServingSettings().conninfo()) as conn:  # type: ignore[arg-type]
        report = evaluate(data_root, args.gold_run, conn, encoders, limit=args.limit)
    atomic_write_json(data_root / "quality" / "search" / f"eval-{args.gold_run}.json", report)
    _emit(report)
    return 0


def _publish(args: argparse.Namespace) -> int:
    from procurement_intel.ingestion.config import IngestionSettings
    from procurement_intel.search.index import load_embedding_manifest
    from procurement_intel.search.models import get_model
    from procurement_intel.serving.config import ServingSettings
    from procurement_intel.serving.publish import PublicationError, publish

    data_root = IngestionSettings().data_root
    embeddings, dim = None, None
    if args.embedding_model:
        model = get_model(args.embedding_model)
        manifest = load_embedding_manifest(data_root, model, args.gold_run)
        if manifest is None:
            raise ValueError(f"no {model.key} embeddings for Gold run {args.gold_run}")
        embeddings, dim = data_root / manifest.path, manifest.dim
    try:
        result = publish(
            data_root,
            args.gold_run,
            ServingSettings(),
            embeddings=embeddings,
            embedding_model=args.embedding_model,
            embedding_dim=dim,
            vector_index=args.vector_index,
        )
    except PublicationError as exc:
        _emit({"published": False, "gold_run_id": args.gold_run, "error": str(exc)})
        return 1
    _emit(
        {
            "published": True,
            "publication_id": result.publication_id,
            "gold_run_id": result.gold_run_id,
            "row_counts": result.row_counts,
            "seconds": result.seconds,
        }
    )
    return 0


def _refresh(args: argparse.Namespace) -> int:
    from datetime import timedelta

    from procurement_intel.ingestion.config import IngestionSettings
    from procurement_intel.ingestion.pncp.pipeline import source_today
    from procurement_intel.refresh import RefreshOptions, run_refresh

    options = RefreshOptions(
        bootstrap_from=args.bootstrap_from or source_today() - timedelta(days=7),
        embedding_model=None if args.embedding_model == "none" else args.embedding_model,
        vector_index=args.vector_index,
        sources=tuple(args.sources or ("pncp", "comprasgov")),
    )
    report = run_refresh(IngestionSettings().data_root, options, main)
    _emit(report.as_dict())
    return 0 if report.status == "succeeded" else 1


def _pipeline_sample(args: argparse.Namespace) -> int:
    from procurement_intel.sample import run_full_sample

    result = run_full_sample(
        pncp_fixtures=args.pncp_fixtures,
        compras_fixtures=args.compras_fixtures,
        compras_csv=args.compras_csv,
        data_root=args.data_root,
        cnpj_fixtures=args.cnpj_fixtures,
    )
    silver = result.silver
    _emit(
        {
            "passed": result.ok,
            "data_root": str(args.data_root),
            "runs": [
                {
                    "source": run.source,
                    "run_id": run.manifest.run_id,
                    "stream": run.manifest.stream,
                    "status": run.manifest.status.value,
                    "entities": {k: v.rows_written for k, v in run.manifest.entities.items()},
                    "quarantine_rows": run.manifest.quarantine.rows,
                    "raw_digest": run.manifest.raw.digest if run.manifest.raw else None,
                    "failed_checks": [c.name for c in run.checks if not c.ok],
                }
                for run in result.runs
            ],
            "cnpj_scan": None
            if result.cnpj_scan is None
            else {
                "scan_id": result.cnpj_scan.scan_id,
                "status": result.cnpj_scan.status.value,
                "coverage": result.cnpj_scan.coverage.model_dump()
                if result.cnpj_scan.coverage
                else None,
                "quarantine_rows": result.cnpj_scan.quarantine_rows,
            },
            "gold": None
            if result.gold is None
            else {
                "gold_run_id": result.gold.gold_run_id,
                "status": result.gold.status.value,
                "dbt": result.gold.dbt.model_dump(),
                "rows": {k: v.rows for k, v in result.gold.outputs.items()},
            },
            "silver": None
            if silver is None
            else {
                "silver_run_id": silver.silver_run_id,
                "status": silver.status.value,
                "gates_failed": silver.gates_failed,
                "report": silver.report,
                "rows": {k: v.rows for k, v in silver.outputs.items()},
                "logical_digests": {k: v.logical_digest for k, v in silver.outputs.items()},
            },
        }
    )
    return 0 if result.ok else 1


HANDLERS: dict[tuple[str, str], Callable[[argparse.Namespace], int]] = {
    ("ingest", "pncp"): _ingest_pncp,
    ("ingest", "compras"): _ingest_compras,
    ("ingest", "compras-legacy"): _ingest_compras_legacy,
    ("ingest", "compras-catalog"): _ingest_compras_catalog,
    ("ingest", "cnpj"): _ingest_cnpj,
    ("import", "compras-csv"): _import_compras_csv,
    ("bronze", "pncp"): _bronze_pncp,
    ("bronze", "compras"): _bronze_compras,
    ("bronze", "cnpj"): _bronze_cnpj,
    ("quality", "check"): _quality_check,
    ("silver", "build"): _silver_build,
    ("silver", "quality"): _silver_quality,
    ("silver", "spark-check"): _silver_spark_check,
    ("gold", "build"): _gold_build,
    ("db", "migrate"): _db_migrate,
    ("publish", "publish"): _publish,
    ("embed", "embed"): _embed,
    ("eval", "search"): _eval_search,
    ("refresh", "refresh"): _refresh,
    ("pipeline", "sample"): _pipeline_sample,
}
SUBCOMMAND = {
    "ingest": "source",
    "import": "source",
    "bronze": "source",
    "quality": "action",
    "silver": "action",
    "pipeline": "name",
    "gold": "action",
    "db": "action",
    "publish": "command",
    "embed": "command",
    "eval": "action",
    "refresh": "command",
}


def main(argv: Sequence[str] | None = None) -> int:
    args = _parser().parse_args(argv)
    configure_logging(args.log_level, stream=sys.stderr)
    key = (args.command, getattr(args, SUBCOMMAND[args.command]))
    try:
        return HANDLERS[key](args)
    except (ValueError, FileNotFoundError, FileExistsError) as exc:
        logger.error(
            "command failed", extra={"error_category": "invalid_request", "error": str(exc)}
        )
        print(f"procintel: error: {exc}", file=sys.stderr)  # noqa: T201
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
