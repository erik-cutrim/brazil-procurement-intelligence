"""Shared ingestion engine used by every source.

Two pieces, both source-agnostic:

- ``execute_run``: one run's lifecycle. It creates or resumes the manifest and checkpoint,
  builds the HTTP client and the Raw fetcher, runs the source-specific work, records request
  counters and the Raw summary, and moves the watermark only for a successful, incremental,
  full-scope and complete run, to the date the source work proposes
  (``Ingestion.watermark_candidate``). A failed run is recorded (status, error category)
  and never moves the watermark.
- ``ListingIngestion``: the resumable "units x pages -> records -> enrichment" loop. A unit
  is one listing query (e.g. modalidade x publication day); each listed record with a valid
  key may be enriched with child requests, with bounded concurrency. Sources implement only
  how to read one page, how to key a record and how to enrich it.
"""

import asyncio
import logging
import random
import time
from abc import ABC, abstractmethod
from collections import Counter
from collections.abc import Callable
from dataclasses import dataclass
from datetime import date, datetime, timedelta
from typing import Any, Literal

import httpx2

from procurement_intel.ingestion.config import IngestionSettings
from procurement_intel.ingestion.contracts import SourceContractError
from procurement_intel.ingestion.files import loads_source_json
from procurement_intel.ingestion.http import (
    HttpClient,
    HttpFetchError,
    MonotonicClock,
    RequestStats,
    RetryPolicy,
    Sleep,
    WallClock,
    utc_now,
)
from procurement_intel.ingestion.raw import RawArtifact, RawFetcher, RawStore, raw_digest
from procurement_intel.ingestion.run import (
    ErrorSummary,
    ManifestStore,
    RawSummary,
    RequestCounters,
    RunManifest,
    RunMode,
    RunParameters,
    RunStatus,
    StageResult,
    validate_run_id,
)
from procurement_intel.ingestion.state import Checkpoint, StateStore, WatermarkConflictError

logger = logging.getLogger(__name__)

# Safety net against a source that never signals the last page.
MAX_PAGES_PER_LISTING = 10_000


class InvalidRequestError(ValueError):
    """The ingestion request is inconsistent (dates, run id reuse, unknown code...)."""


class SourceHttpError(Exception):
    """A definitive (non-retryable) HTTP status on an endpoint that cannot be skipped."""


def validate_range(date_from: date, date_to: date, *, today: date) -> None:
    if date_from > date_to:
        raise InvalidRequestError(f"--from {date_from} is after --to {date_to}")
    if date_to > today:
        raise InvalidRequestError(f"--to {date_to} is in the future (source date today: {today})")


def incremental_range(
    *,
    watermark: date | None,
    bootstrap_from: date | None,
    date_to: date | None,
    overlap_days: int,
    today: date,
    lag_days: int = 1,
) -> tuple[date, date] | None:
    """Window for an incremental run, or None when there is nothing new to read.

    Without a watermark, `bootstrap_from` is required (no silent national backfill).
    With one, the run restarts `overlap_days` before the day after the watermark so that
    records published late for recent days are read again (deduplicated by key + hash).
    The default end is `today - lag_days`, a query horizon: 1 for PNCP; larger for sources
    that replicate with a delay, where it only avoids querying days that are surely not
    published yet and proves nothing about completeness (see `watermark_candidate`).
    """
    end = date_to if date_to is not None else today - timedelta(days=lag_days)
    if watermark is None:
        if bootstrap_from is None:
            raise InvalidRequestError(
                "no watermark yet: pass --from to bootstrap incremental ingestion"
            )
        start = bootstrap_from
    else:
        if bootstrap_from is not None:
            raise InvalidRequestError("--from is only accepted before the first watermark exists")
        start = watermark + timedelta(days=1) - timedelta(days=overlap_days)
    if start > end:
        return None
    validate_range(start, end, today=today)
    return start, end


def split_windows(date_from: date, date_to: date, window_days: int) -> list[tuple[date, date]]:
    windows = []
    start = date_from
    while start <= date_to:
        end = min(date_to, start + timedelta(days=window_days - 1))
        windows.append((start, end))
        start = end + timedelta(days=1)
    return windows


def window_key(window: tuple[date, date]) -> str:
    return f"{window[0].isoformat()}..{window[1].isoformat()}"


def covered_windows(completed_units: list[str], units_per_window: int) -> list[tuple[date, date]]:
    """Windows fully captured: every unit of the window (``...|<from>..<to>``) completed."""
    done = Counter(unit.rsplit("|", 1)[-1] for unit in completed_units)
    return [
        (date.fromisoformat(window.split("..")[0]), date.fromisoformat(window.split("..")[1]))
        for window, count in done.items()
        if units_per_window and count == units_per_window
    ]


def error_category(exc: BaseException) -> str:
    if isinstance(exc, BaseExceptionGroup) and exc.exceptions:
        return error_category(exc.exceptions[0])
    if isinstance(exc, HttpFetchError):
        return exc.category
    if isinstance(exc, SourceContractError):
        return "source_contract"
    if isinstance(exc, SourceHttpError):
        return "http_status_definitive"
    if isinstance(exc, WatermarkConflictError):
        return "watermark_conflict"
    if isinstance(exc, InvalidRequestError):
        return "invalid_request"
    return "internal"


@dataclass(frozen=True)
class RunPlan:
    """Everything that identifies one run. `fingerprint` must cover every parameter that
    changes what the run fetches, so a run id cannot be resumed with other parameters."""

    source: str
    run_id: str
    mode: RunMode
    scope: Literal["full", "limited"]
    parameters: RunParameters
    fingerprint: str
    stream: str | None = None
    # Planned end of an incremental window: the most the watermark may move to when the run
    # is incremental, full-scope and complete (the source work may propose less).
    watermark_to: date | None = None


class Ingestion(ABC):
    """Source-specific work of one run (see ListingIngestion for paginated sources)."""

    @abstractmethod
    async def run(self) -> None: ...

    def summarize(self, manifest: RunManifest) -> None:  # noqa: B027 - optional hook
        """Record source-specific results (effective window, codes used...) in the manifest."""

    def watermark_candidate(self, planned: date) -> date | None:
        """Date the watermark may move to after a succeeded, complete, full-scope incremental
        run. By default the planned end of the window. A source whose publication lag is not
        guaranteed returns the newest day it has shown records for (None when there is
        none): an empty day may only be not published yet, so it is left for later runs."""
        return planned


type IngestionFactory = Callable[[RawFetcher, Checkpoint, StateStore], Ingestion]


def http_client(
    settings: IngestionSettings,
    *,
    run_id: str,
    source: str,
    max_requests: int | None,
    transport: httpx2.AsyncBaseTransport | None,
    sleep: Sleep,
    wall_clock: WallClock,
    monotonic: MonotonicClock,
    rng: random.Random | None,
) -> HttpClient:
    return HttpClient(
        user_agent=settings.http_user_agent,
        connect_timeout=settings.http_connect_timeout_seconds,
        read_timeout=settings.http_read_timeout_seconds,
        total_timeout=settings.http_total_timeout_seconds,
        retry=RetryPolicy(
            max_attempts=settings.http_max_attempts,
            backoff_base_seconds=settings.http_backoff_base_seconds,
            backoff_max_seconds=settings.http_backoff_max_seconds,
            retry_after_max_seconds=settings.http_retry_after_max_seconds,
        ),
        max_concurrency=settings.http_max_concurrency,
        min_interval_seconds=settings.http_min_interval_seconds,
        run_id=run_id,
        source=source,
        max_requests=max_requests,
        transport=transport,
        sleep=sleep,
        wall_clock=wall_clock,
        monotonic=monotonic,
        rng=rng,
    )


def add_counters(total: RequestCounters, stats: RequestStats, reused: int) -> RequestCounters:
    by_status = Counter(total.responses_by_status)
    by_status.update({str(k): v for k, v in stats.responses_by_status.items()})
    errors = Counter(total.transport_errors)
    errors.update(stats.transport_errors)
    return RequestCounters(
        logical_requests=total.logical_requests + stats.logical_requests,
        http_attempts=total.http_attempts + stats.attempts,
        retries=total.retries + stats.retries,
        bytes_received=total.bytes_received + stats.bytes_received,
        responses_by_status=dict(sorted(by_status.items())),
        transport_errors=dict(sorted(errors.items())),
        raw_reused=total.raw_reused + reused,
    )


def start_manifest(
    manifests: ManifestStore, plan: RunPlan, *, now: datetime, watermark_before: date | None
) -> RunManifest | None:
    """Load or create the run's manifest and mark it running. Returns None when the run
    already succeeded (nothing to do). Refuses a run id reused with other parameters."""
    manifest = manifests.load(plan.run_id)
    if manifest is not None and manifest.plan_fingerprint != plan.fingerprint:
        raise InvalidRequestError(
            f"run id {plan.run_id} was already used with different parameters"
        )
    if manifest is not None and manifest.status is RunStatus.SUCCEEDED:
        return None
    if manifest is None:
        manifest = RunManifest(
            run_id=plan.run_id,
            source=plan.source,
            stream=plan.stream,
            mode=plan.mode,
            scope=plan.scope,
            parameters=plan.parameters,
            plan_fingerprint=plan.fingerprint,
            status=RunStatus.RUNNING,
            started_at=now,
        )
    manifest.status = RunStatus.RUNNING
    manifest.finished_at = None
    manifest.error_summary = None
    manifest.watermark_before = watermark_before
    manifest.watermark_candidate = None
    manifest.watermark_note = None
    manifest.ingest = StageResult(status=RunStatus.RUNNING, started_at=now)
    manifests.save(manifest)
    return manifest


def _watermark_note(candidate: date | None, planned: date) -> str | None:
    if candidate is None:
        return (
            "no confirmed publication horizon: no records in the queried window, "
            "which the next run reads again"
        )
    if candidate < planned:
        return (
            f"publication confirmed through {candidate} only: "
            f"{candidate + timedelta(days=1)}..{planned} is read again by the next run"
        )
    return None


async def execute_run(
    settings: IngestionSettings,
    plan: RunPlan,
    factory: IngestionFactory,
    *,
    transport: httpx2.AsyncBaseTransport | None = None,
    sleep: Sleep = asyncio.sleep,
    wall_clock: WallClock = utc_now,
    monotonic: MonotonicClock = time.monotonic,
    rng: random.Random | None = None,
) -> RunManifest:
    """Run (or resume) one ingestion run. Always returns the final manifest; a failed run
    has status "failed" and an error summary, and never moves the watermark."""
    run_id = validate_run_id(plan.run_id)
    source = plan.source
    manifests = ManifestStore(settings.data_root, source)
    state = StateStore(settings.data_root, source)
    now = wall_clock()

    current_watermark = state.load_watermark()
    watermark_before = current_watermark.value if current_watermark else None
    manifest = start_manifest(manifests, plan, now=now, watermark_before=watermark_before)
    if manifest is None:
        logger.info(f"{source}.run_already_succeeded", extra={"run_id": run_id, "source": source})
        existing = manifests.load(run_id)
        assert existing is not None  # noqa: S101 - start_manifest just read it
        return existing

    checkpoint = state.load_checkpoint(run_id) or Checkpoint(
        run_id=run_id, source=source, plan_fingerprint=plan.fingerprint, updated_at=now
    )
    store = RawStore(settings.data_root, source, run_id)
    client = http_client(
        settings,
        run_id=run_id,
        source=source,
        max_requests=plan.parameters.max_requests,
        transport=transport,
        sleep=sleep,
        wall_clock=wall_clock,
        monotonic=monotonic,
        rng=rng,
    )
    fetcher = RawFetcher(client, store)
    ingestion = factory(fetcher, checkpoint, state)
    started = monotonic()
    failure: BaseException | None = None
    try:
        async with client:
            await ingestion.run()
    # Any failure is recorded in the manifest; the caller decides the exit code.
    except Exception as exc:  # noqa: BLE001
        failure = exc

    finished = wall_clock()
    manifest.requests = add_counters(manifest.requests, client.stats, fetcher.reused)
    manifest.discovery = checkpoint.discovery
    ingestion.summarize(manifest)
    artifacts = store.artifacts()
    manifest.raw = RawSummary(
        root=store.run_dir.relative_to(settings.data_root).as_posix(),
        artifacts=len(artifacts),
        bytes=sum(a.size_bytes for a in artifacts),
        digest=raw_digest(artifacts),
        error_artifacts=len(store.error_artifacts()),
    )
    checkpoint.updated_at = finished
    state.save_checkpoint(checkpoint)

    if failure is None:
        complete = checkpoint.discovery.units_completed == checkpoint.discovery.units_total
        eligible = plan.mode is RunMode.INCREMENTAL and plan.scope == "full" and complete
        if eligible and plan.watermark_to is not None:
            candidate = ingestion.watermark_candidate(plan.watermark_to)
            manifest.watermark_candidate = candidate
            manifest.watermark_note = _watermark_note(candidate, plan.watermark_to)
            if candidate is not None:
                try:
                    advanced = state.advance_watermark(
                        candidate,
                        run_id=run_id,
                        now=finished,
                        expected_before=watermark_before,
                    )
                except WatermarkConflictError as exc:
                    failure = exc
                else:
                    manifest.watermark_advanced = advanced is not None
                    manifest.watermark_after = advanced.value if advanced else watermark_before
        if failure is None:
            manifest.status = RunStatus.SUCCEEDED
            if not manifest.watermark_advanced:
                manifest.watermark_after = watermark_before

    if failure is not None:
        manifest.status = RunStatus.FAILED
        manifest.watermark_advanced = False
        manifest.watermark_after = watermark_before
        manifest.error_summary = ErrorSummary(
            stage="ingest", category=error_category(failure), message=str(failure)[:500]
        )
    manifest.finished_at = finished
    manifest.ingest = StageResult(status=manifest.status, started_at=now, finished_at=finished)
    manifests.save(manifest)

    level = logging.INFO if failure is None else logging.ERROR
    logger.log(
        level,
        f"{source}.ingest_finished",
        extra={
            "run_id": run_id,
            "source": source,
            "stream": plan.stream,
            "stage": "ingest",
            "status": manifest.status.value,
            "scope": manifest.scope,
            "duration_ms": round((monotonic() - started) * 1000),
            "watermark": manifest.watermark_after.isoformat() if manifest.watermark_after else None,
            "watermark_advanced": manifest.watermark_advanced,
            "watermark_note": manifest.watermark_note,
            "procurements_enriched": checkpoint.discovery.procurements_enriched,
            "retry_count": manifest.requests.retries,
            "error_category": manifest.error_summary.category if manifest.error_summary else None,
        },
    )
    return manifest


@dataclass(frozen=True)
class Page:
    """One listing page: its records and whether it is the last one."""

    records: list[Any]
    last: bool
    total_pages: int | None = None


class ListingIngestion(Ingestion):
    """Resumable listing + enrichment loop (see the module docstring)."""

    source: str = ""
    # Whether listed keys are remembered (de-duplication across pages, --limit, resume of
    # enrichment). Reference listings without children (catalogues) do not need it.
    track_keys: bool = True

    def __init__(
        self,
        *,
        fetcher: RawFetcher,
        checkpoint: Checkpoint,
        state: StateStore,
        run_id: str,
        wall_clock: WallClock,
        limit: int | None = None,
    ) -> None:
        self.fetcher = fetcher
        self.cp = checkpoint
        self.state = state
        self.run_id = run_id
        self.wall_clock = wall_clock
        self.limit = limit
        self.enriched = set(checkpoint.enriched_keys)
        self.limit_reached = False

    # -- source-specific hooks ------------------------------------------------------------

    @abstractmethod
    async def prepare(self) -> list[str]:
        """Return the ordered unit keys of this run (may fetch domain tables first)."""

    @abstractmethod
    async def fetch_page(self, unit: str, page: int) -> Page | None:
        """Read one listing page; None means "no (more) records" (an empty answer)."""

    @abstractmethod
    def record_key(self, raw: Any) -> str | None:
        """Key of a listed record to enrich, or None when the record is invalid (the Bronze
        step quarantines it; it is counted here and never enriched)."""

    async def enrich(self, key: str) -> None:
        """Fetch the children of one listed record."""

    def count_listed(self) -> None:
        self.cp.discovery.procurements_listed += 1

    def count_invalid(self) -> None:
        self.cp.discovery.procurements_not_enriched_invalid += 1

    def count_enriched(self, count: int) -> None:
        self.cp.discovery.procurements_enriched += count

    # -- shared machinery -----------------------------------------------------------------

    def log(self, event: str, **fields: object) -> None:
        logger.info(
            f"{self.source}.{event}",
            extra={"run_id": self.run_id, "source": self.source, "stage": "ingest", **fields},
        )

    def save_checkpoint(self) -> None:
        self.cp.updated_at = self.wall_clock()
        self.state.save_checkpoint(self.cp)

    def json(self, artifact: RawArtifact, body: bytes) -> object:
        try:
            return loads_source_json(body)
        except ValueError as exc:
            raise SourceContractError(
                f"invalid JSON from {artifact.endpoint_family} ({artifact.body_path})"
            ) from exc

    def child_failure(self, artifact: RawArtifact, key: str) -> SourceHttpError:
        """An unexpected definitive status on a child endpoint means the record's children
        were not captured, so the unit is not complete: the run fails (no HTTP retry), the
        watermark stays, the response is kept in Raw errors/, and a resume asks again."""
        self.cp.discovery.child_fetch_failures += 1
        logger.warning(
            f"{self.source}.child_fetch_failed",
            extra={
                "run_id": self.run_id,
                "source": self.source,
                "stage": "ingest",
                "entity": artifact.endpoint_family,
                "status": artifact.http_status,
                "error_category": "http_status_definitive",
                "raw_artifact": artifact.body_path,
            },
        )
        return SourceHttpError(
            f"{artifact.endpoint_family} returned HTTP {artifact.http_status} for {key} "
            f"({artifact.body_path})"
        )

    async def run(self) -> None:
        units = await self.prepare()
        self.cp.discovery.units_total = len(units)
        for unit in units:
            if unit in self.cp.completed_units:
                continue
            await self._ingest_unit(unit)
            if self.limit_reached:
                break
            self.cp.completed_units.append(unit)
            self.cp.current_unit = None
            self.cp.last_completed_page = 0
            self.cp.discovery.units_completed += 1
            self.save_checkpoint()

    async def _ingest_unit(self, unit: str) -> None:
        if self.cp.current_unit == unit:
            page = self.cp.last_completed_page + 1
        else:
            self.cp.current_unit = unit
            self.cp.last_completed_page = 0
            page = 1
        while page <= MAX_PAGES_PER_LISTING:
            result = await self.fetch_page(unit, page)
            if result is None:
                break
            self.cp.discovery.listing_pages += 1
            await self._process_listing(result.records)
            self.cp.last_completed_page = page
            self.save_checkpoint()
            self.log(
                "listing_page",
                unit=unit,
                page=page,
                total_pages=result.total_pages,
                rows_read=len(result.records),
                records_enriched=len(self.enriched),
            )
            if self.limit_reached or result.last:
                break
            page += 1
        else:
            raise SourceContractError(
                f"{self.source} listing {unit} did not terminate "
                f"after {MAX_PAGES_PER_LISTING} pages"
            )

    async def _process_listing(self, records: list[Any]) -> None:
        pending: list[str] = []
        for raw in records:
            self.count_listed()
            key = self.record_key(raw)
            if key is None:
                self.count_invalid()
                continue
            if not self.track_keys:
                continue
            if key in self.enriched or key in pending:
                continue
            pending.append(key)
            if self.limit is not None and len(self.enriched) + len(pending) >= self.limit:
                self.limit_reached = True
                break
        try:
            async with asyncio.TaskGroup() as group:
                for key in pending:
                    group.create_task(self.enrich(key))
        except ExceptionGroup as failures:
            # Report the underlying error (and its category), not the task-group wrapper.
            raise failures.exceptions[0] from failures
        for key in pending:
            self.enriched.add(key)
            self.cp.enriched_keys.append(key)
        self.count_enriched(len(pending))
