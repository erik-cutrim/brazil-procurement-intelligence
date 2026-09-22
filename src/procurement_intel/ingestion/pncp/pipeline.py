"""PNCP ingestion: discover procurements by modalidade x publication window, enrich them with
items, item results and contracts, and store every response in Raw.

Discovery uses GET /api/consulta/v1/contratacoes/publicacao, which requires one
`codigoModalidadeContratacao` per call; the active modalidades come from the official
domain table (GET /api/pncp/v1/modalidades), never from a hard-coded list.
"""

import asyncio
import logging
import random
import time
from collections import Counter
from dataclasses import dataclass
from datetime import date, timedelta
from typing import Literal
from zoneinfo import ZoneInfo

import httpx2

from procurement_intel.ingestion.config import IngestionSettings
from procurement_intel.ingestion.files import canonical_hash, loads_source_json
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
from procurement_intel.ingestion.pncp import SOURCE
from procurement_intel.ingestion.pncp.client import (
    CONTRATOS,
    ITENS,
    MODALIDADES,
    PUBLICACAO,
    RESULTADOS,
    PncpEndpoints,
)
from procurement_intel.ingestion.pncp.contracts import (
    Modalidade,
    Procurement,
    ProcurementKey,
    SourceContractError,
    parse_array,
    parse_envelope,
    validate_record,
)
from procurement_intel.ingestion.raw import RawArtifact, RawFetcher, RawStore, raw_digest
from procurement_intel.ingestion.run import (
    ErrorSummary,
    ManifestStore,
    ModalidadeRef,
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

SOURCE_TZ = ZoneInfo("America/Sao_Paulo")
# Safety net against a source that never signals the last page.
MAX_PAGES_PER_LISTING = 10_000

# Statuses accepted per endpoint. Anything else fails the run (no HTTP retry for a
# definitive 4xx); the rejected response is kept in Raw errors/ and re-asked on resume.
OK = frozenset({200})
OK_OR_EMPTY = frozenset({200, 204})
# Observed 2026-09-22: "Não há contrato publicado no PNCP para esta contratação." is a 404
# on the first contracts page (not declared in the OpenAPI); it means "no contracts".
CONTRACTS_FIRST_PAGE = frozenset({200, 204, 404})


class InvalidRequestError(ValueError):
    """The ingestion request is inconsistent (dates, run id reuse, unknown modalidade...)."""


class SourceHttpError(Exception):
    """A definitive (non-retryable) HTTP status on an endpoint that cannot be skipped."""


@dataclass(frozen=True)
class IngestRequest:
    run_id: str
    mode: RunMode
    date_from: date
    date_to: date
    limit: int | None = None
    modalidades: tuple[int, ...] | None = None
    max_requests: int | None = None

    @property
    def scope(self) -> Literal["full", "limited"]:
        # A limit or a modalidade filter covers only part of the window.
        return "limited" if self.limit is not None or self.modalidades is not None else "full"


def source_today(wall_clock: WallClock = utc_now) -> date:
    """Today's date in the source's time zone (PNCP publishes Brasília local times)."""
    return wall_clock().astimezone(SOURCE_TZ).date()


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
) -> tuple[date, date] | None:
    """Window for an incremental run, or None when there is nothing new to read.

    Without a watermark, `bootstrap_from` is required (no silent national backfill).
    With one, the run restarts `overlap_days` before the day after the watermark so that
    records published late for recent days are read again (deduplicated by key + hash).
    """
    end = date_to if date_to is not None else today - timedelta(days=1)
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


def unit_key(modalidade: int, window: tuple[date, date]) -> str:
    return f"modalidade={modalidade}|{window[0].isoformat()}..{window[1].isoformat()}"


def plan_fingerprint(request: IngestRequest, settings: IngestionSettings) -> str:
    return canonical_hash(
        {
            "source": SOURCE,
            "mode": request.mode.value,
            "date_from": request.date_from.isoformat(),
            "date_to": request.date_to.isoformat(),
            "limit": request.limit,
            "modalidades": list(request.modalidades) if request.modalidades else None,
            "max_requests": request.max_requests,
            "page_size": settings.pncp_page_size,
            "items_page_size": settings.pncp_items_page_size,
            "window_days": settings.pncp_window_days,
            "consulta": settings.pncp_consulta_base_url,
            "api": settings.pncp_api_base_url,
        }
    )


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


class _PncpIngestion:
    def __init__(
        self,
        *,
        settings: IngestionSettings,
        request: IngestRequest,
        fetcher: RawFetcher,
        checkpoint: Checkpoint,
        state: StateStore,
        wall_clock: WallClock,
    ) -> None:
        self.settings = settings
        self.request = request
        self.fetcher = fetcher
        self.cp = checkpoint
        self.state = state
        self.wall_clock = wall_clock
        self.endpoints = PncpEndpoints(
            consulta_base_url=settings.pncp_consulta_base_url,
            api_base_url=settings.pncp_api_base_url,
            page_size=settings.pncp_page_size,
            items_page_size=settings.pncp_items_page_size,
        )
        self.enriched = set(checkpoint.enriched_keys)
        self.limit_reached = False
        self.modalidades: list[Modalidade] = []

    def _log(self, event: str, **fields: object) -> None:
        logger.info(
            event,
            extra={"run_id": self.request.run_id, "source": SOURCE, "stage": "ingest", **fields},
        )

    def _save_checkpoint(self) -> None:
        self.cp.updated_at = self.wall_clock()
        self.state.save_checkpoint(self.cp)

    def _json(self, artifact: RawArtifact, body: bytes) -> object:
        try:
            return loads_source_json(body)
        except ValueError as exc:
            raise SourceContractError(
                f"invalid JSON from {artifact.endpoint_family} ({artifact.body_path})"
            ) from exc

    async def run(self) -> None:
        self.modalidades = await self._discover_modalidades()
        windows = split_windows(
            self.request.date_from, self.request.date_to, self.settings.pncp_window_days
        )
        units = [(m.id, window) for window in windows for m in self.modalidades]
        self.cp.discovery.units_total = len(units)
        for modalidade, window in units:
            key = unit_key(modalidade, window)
            if key in self.cp.completed_units:
                continue
            await self._ingest_unit(key, modalidade, window)
            if self.limit_reached:
                break
            self.cp.completed_units.append(key)
            self.cp.current_unit = None
            self.cp.last_completed_page = 0
            self.cp.discovery.units_completed += 1
            self._save_checkpoint()

    async def _discover_modalidades(self) -> list[Modalidade]:
        artifact, body = await self.fetcher.fetch(self.endpoints.modalidades(), OK)
        if artifact.http_status != 200:
            raise SourceHttpError(
                f"{MODALIDADES} returned HTTP {artifact.http_status} ({artifact.body_path})"
            )
        active: list[Modalidade] = []
        for raw in parse_array(self._json(artifact, body), endpoint=MODALIDADES):
            modalidade, violations, _ = validate_record(Modalidade, raw)
            if modalidade is None:
                # The domain table drives discovery; an unreadable entry makes coverage unknown.
                raise SourceContractError(f"invalid modalidade domain entry: {violations}")
            if modalidade.statusAtivo:
                active.append(modalidade)
        active.sort(key=lambda m: m.id)
        if self.request.modalidades is not None:
            codes = {m.id for m in active}
            unknown = sorted(set(self.request.modalidades) - codes)
            if unknown:
                raise InvalidRequestError(
                    f"modalidade codes not active in the PNCP domain table: {unknown}"
                )
            active = [m for m in active if m.id in self.request.modalidades]
        self._log("pncp.modalidades", modalidades=[m.id for m in active])
        return active

    async def _ingest_unit(self, key: str, modalidade: int, window: tuple[date, date]) -> None:
        if self.cp.current_unit == key:
            page = self.cp.last_completed_page + 1
        else:
            self.cp.current_unit = key
            self.cp.last_completed_page = 0
            page = 1
        while page <= MAX_PAGES_PER_LISTING:
            spec = self.endpoints.publicacao(window[0], window[1], modalidade, page)
            artifact, body = await self.fetcher.fetch(spec, OK_OR_EMPTY)
            if artifact.http_status == 204:  # no (more) records
                break
            if artifact.http_status != 200:
                raise SourceHttpError(
                    f"{PUBLICACAO} returned HTTP {artifact.http_status} for {key} page {page} "
                    f"({artifact.body_path})"
                )
            envelope = parse_envelope(self._json(artifact, body), endpoint=PUBLICACAO)
            if envelope.numeroPagina != page:
                raise SourceContractError(
                    f"{PUBLICACAO} answered page {envelope.numeroPagina} for page {page}"
                )
            self.cp.discovery.listing_pages += 1
            await self._process_listing(envelope.data)
            self.cp.last_completed_page = page
            self._save_checkpoint()
            self._log(
                "pncp.listing_page",
                entity="procurements",
                unit=key,
                page=page,
                total_pages=envelope.totalPaginas,
                rows_read=len(envelope.data),
                procurements_enriched=len(self.enriched),
            )
            if self.limit_reached or envelope.paginasRestantes == 0:
                break
            if envelope.numeroPagina >= envelope.totalPaginas:
                break
            page += 1
        else:
            raise SourceContractError(
                f"{PUBLICACAO} did not terminate after {MAX_PAGES_PER_LISTING} pages"
            )

    async def _process_listing(self, records: list[object]) -> None:
        pending: list[ProcurementKey] = []
        for raw in records:
            self.cp.discovery.procurements_listed += 1
            procurement, _, _ = validate_record(Procurement, raw)
            if procurement is None:
                # Not enriched; the record itself is quarantined by the Bronze step.
                self.cp.discovery.procurements_not_enriched_invalid += 1
                continue
            control = procurement.numeroControlePNCP
            if control in self.enriched or procurement.key in pending:
                continue
            pending.append(procurement.key)
            if (
                self.request.limit is not None
                and len(self.enriched) + len(pending) >= self.request.limit
            ):
                self.limit_reached = True
                break
        try:
            async with asyncio.TaskGroup() as group:
                for key in pending:
                    group.create_task(self._enrich(key))
        except ExceptionGroup as failures:
            # Report the underlying error (and its category), not the task-group wrapper.
            raise failures.exceptions[0] from failures
        for key in pending:
            self.enriched.add(key.control_number)
            self.cp.enriched_keys.append(key.control_number)
        self.cp.discovery.procurements_enriched += len(pending)

    def _child_failure(self, artifact: RawArtifact, key: ProcurementKey) -> SourceHttpError:
        # An unexpected definitive status means this procurement's children were not captured,
        # so the window is not complete: the run fails (no HTTP retry), the watermark stays,
        # the response is kept in Raw errors/, and a resume asks the source again.
        self.cp.discovery.child_fetch_failures += 1
        logger.warning(
            "pncp.child_fetch_failed",
            extra={
                "run_id": self.request.run_id,
                "source": SOURCE,
                "stage": "ingest",
                "entity": artifact.endpoint_family,
                "status": artifact.http_status,
                "error_category": "http_status_definitive",
                "raw_artifact": artifact.body_path,
            },
        )
        return SourceHttpError(
            f"{artifact.endpoint_family} returned HTTP {artifact.http_status} for "
            f"{key.control_number} ({artifact.body_path})"
        )

    async def _enrich(self, key: ProcurementKey) -> None:
        items: list[object] = []
        for page in range(1, MAX_PAGES_PER_LISTING + 1):
            artifact, body = await self.fetcher.fetch(self.endpoints.itens(key, page), OK_OR_EMPTY)
            if artifact.http_status == 204:
                break
            if artifact.http_status != 200:
                raise self._child_failure(artifact, key)
            batch = parse_array(self._json(artifact, body), endpoint=ITENS)
            items.extend(batch)
            if len(batch) < self.settings.pncp_items_page_size:
                break
        else:
            raise SourceContractError(f"{ITENS} did not terminate for {key.control_number}")

        with_result = sorted(
            {
                item["numeroItem"]
                for item in items
                if isinstance(item, dict)
                and item.get("temResultado") is True
                and type(item.get("numeroItem")) is int
            }
        )
        await asyncio.gather(*(self._fetch_results(key, numero) for numero in with_result))

        for page in range(1, MAX_PAGES_PER_LISTING + 1):
            accepted = CONTRACTS_FIRST_PAGE if page == 1 else OK_OR_EMPTY
            artifact, body = await self.fetcher.fetch(self.endpoints.contratos(key, page), accepted)
            if artifact.http_status == 204:
                break
            if artifact.http_status == 404 and page == 1:
                self.cp.discovery.contracts_404_as_empty += 1
                break
            if artifact.http_status != 200:
                raise self._child_failure(artifact, key)
            envelope = parse_envelope(self._json(artifact, body), endpoint=CONTRATOS)
            if envelope.paginasRestantes == 0 or envelope.numeroPagina >= envelope.totalPaginas:
                break
        else:
            raise SourceContractError(f"{CONTRATOS} did not terminate for {key.control_number}")

    async def _fetch_results(self, key: ProcurementKey, numero_item: int) -> None:
        spec = self.endpoints.resultados(key, numero_item)
        artifact, body = await self.fetcher.fetch(spec, OK_OR_EMPTY)
        if artifact.http_status == 200:
            parse_array(self._json(artifact, body), endpoint=RESULTADOS)
        elif artifact.http_status != 204:
            raise self._child_failure(artifact, key)


def _add_counters(total: RequestCounters, stats: RequestStats, reused: int) -> RequestCounters:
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


async def run_ingest(
    settings: IngestionSettings,
    request: IngestRequest,
    *,
    transport: httpx2.AsyncBaseTransport | None = None,
    sleep: Sleep = asyncio.sleep,
    wall_clock: WallClock = utc_now,
    monotonic: MonotonicClock = time.monotonic,
    rng: random.Random | None = None,
) -> RunManifest:
    """Run (or resume) one PNCP ingestion. Always returns the final manifest; a failed run
    has status "failed" and an error summary, and never moves the watermark."""
    run_id = validate_run_id(request.run_id)
    if request.date_from > request.date_to:
        raise InvalidRequestError(f"--from {request.date_from} is after --to {request.date_to}")
    manifests = ManifestStore(settings.data_root, SOURCE)
    state = StateStore(settings.data_root, SOURCE)
    fingerprint = plan_fingerprint(request, settings)
    now = wall_clock()

    manifest = manifests.load(run_id)
    if manifest is not None and manifest.plan_fingerprint != fingerprint:
        raise InvalidRequestError(f"run id {run_id} was already used with different parameters")
    if manifest is not None and manifest.status is RunStatus.SUCCEEDED:
        logger.info("pncp.run_already_succeeded", extra={"run_id": run_id, "source": SOURCE})
        return manifest

    current_watermark = state.load_watermark()
    watermark_before = current_watermark.value if current_watermark else None
    if manifest is None:
        manifest = RunManifest(
            run_id=run_id,
            source=SOURCE,
            mode=request.mode,
            scope=request.scope,
            parameters=RunParameters(
                date_from=request.date_from,
                date_to=request.date_to,
                limit=request.limit,
                modalidades=list(request.modalidades) if request.modalidades else None,
                max_requests=request.max_requests,
            ),
            plan_fingerprint=fingerprint,
            status=RunStatus.RUNNING,
            started_at=now,
        )
    manifest.status = RunStatus.RUNNING
    manifest.finished_at = None
    manifest.error_summary = None
    manifest.watermark_before = watermark_before
    manifest.ingest = StageResult(status=RunStatus.RUNNING, started_at=now)
    manifests.save(manifest)

    checkpoint = state.load_checkpoint(run_id) or Checkpoint(
        run_id=run_id, source=SOURCE, plan_fingerprint=fingerprint, updated_at=now
    )
    store = RawStore(settings.data_root, SOURCE, run_id)
    client = HttpClient(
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
        source=SOURCE,
        max_requests=request.max_requests,
        transport=transport,
        sleep=sleep,
        wall_clock=wall_clock,
        monotonic=monotonic,
        rng=rng,
    )
    fetcher = RawFetcher(client, store)
    ingestion = _PncpIngestion(
        settings=settings,
        request=request,
        fetcher=fetcher,
        checkpoint=checkpoint,
        state=state,
        wall_clock=wall_clock,
    )
    started = monotonic()
    failure: BaseException | None = None
    try:
        async with client:
            await ingestion.run()
    # Any failure is recorded in the manifest; the caller decides the exit code.
    except Exception as exc:  # noqa: BLE001
        failure = exc

    finished = wall_clock()
    manifest.requests = _add_counters(manifest.requests, client.stats, fetcher.reused)
    manifest.discovery = checkpoint.discovery
    manifest.modalidades = [ModalidadeRef(codigo=m.id, nome=m.nome) for m in ingestion.modalidades]
    # A window counts as covered only when every selected modalidade finished it.
    units_per_window = Counter(unit.split("|")[1] for unit in checkpoint.completed_units)
    covered = [
        tuple(date.fromisoformat(part) for part in window.split(".."))
        for window, done in units_per_window.items()
        if ingestion.modalidades and done == len(ingestion.modalidades)
    ]
    manifest.effective_from = min((w[0] for w in covered), default=None)
    manifest.effective_to = max((w[1] for w in covered), default=None)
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
        if request.mode is RunMode.INCREMENTAL and request.scope == "full" and complete:
            try:
                advanced = state.advance_watermark(
                    request.date_to, run_id=run_id, now=finished, expected_before=watermark_before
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
        "pncp.ingest_finished",
        extra={
            "run_id": run_id,
            "source": SOURCE,
            "stage": "ingest",
            "status": manifest.status.value,
            "scope": manifest.scope,
            "duration_ms": round((monotonic() - started) * 1000),
            "watermark": manifest.watermark_after.isoformat() if manifest.watermark_after else None,
            "watermark_advanced": manifest.watermark_advanced,
            "procurements_enriched": checkpoint.discovery.procurements_enriched,
            "retry_count": manifest.requests.retries,
            "error_category": manifest.error_summary.category if manifest.error_summary else None,
        },
    )
    return manifest
