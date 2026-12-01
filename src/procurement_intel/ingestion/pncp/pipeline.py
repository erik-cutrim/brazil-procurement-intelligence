"""PNCP ingestion: discover procurements by modalidade x publication window, enrich them with
items, item results and contracts, and store every response in Raw.

Discovery uses GET /api/consulta/v1/contratacoes/publicacao, which requires one
`codigoModalidadeContratacao` per call; the active modalidades come from the official
domain table (GET /api/pncp/v1/modalidades), never from a hard-coded list. The run
lifecycle (manifest, checkpoint, watermark) is the shared engine's (``ingestion.engine``).
"""

import asyncio
import json
import random
import time
from dataclasses import dataclass
from datetime import date
from typing import Any, Literal
from zoneinfo import ZoneInfo

import httpx2

from procurement_intel.ingestion.config import IngestionSettings
from procurement_intel.ingestion.engine import (
    MAX_PAGES_PER_LISTING,
    InvalidRequestError,
    ListingIngestion,
    Page,
    RunPlan,
    SourceHttpError,
    covered_windows,
    error_category,
    execute_run,
    incremental_range,
    split_windows,
    validate_range,
    window_key,
)
from procurement_intel.ingestion.files import canonical_hash
from procurement_intel.ingestion.http import MonotonicClock, Sleep, WallClock, utc_now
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
from procurement_intel.ingestion.raw import RawFetcher
from procurement_intel.ingestion.run import (
    ModalidadeRef,
    RunManifest,
    RunMode,
    RunParameters,
    validate_run_id,
)
from procurement_intel.ingestion.state import Checkpoint, StateStore

__all__ = [
    "IngestRequest",
    "InvalidRequestError",
    "SourceHttpError",
    "error_category",
    "incremental_range",
    "plan_fingerprint",
    "run_ingest",
    "source_today",
    "split_windows",
    "unit_key",
    "validate_range",
]

SOURCE_TZ = ZoneInfo("America/Sao_Paulo")

# Statuses accepted per endpoint. Anything else fails the run (no HTTP retry for a
# definitive 4xx); the rejected response is kept in Raw errors/ and re-asked on resume.
OK = frozenset({200})
OK_OR_EMPTY = frozenset({200, 204})
# Observed 2026-09-22: "Não há contrato publicado no PNCP para esta contratação." is a 404
# on the first contracts page (not declared in the OpenAPI); it means "no contracts".
CONTRACTS_FIRST_PAGE = frozenset({200, 204, 404})
# Observed 2026-11-30: a procurement served by the consulta listing (and its detail endpoint)
# whose items the pncp API answers with 404 "Contratação não cadastrada.", persistently. The
# listing is complete, so the window is covered; the procurement is kept without children
# and counted (``items_unregistered``). Any other 404 on items still fails the run.
ITEMS_FIRST_PAGE = frozenset({200, 204, 404})
UNREGISTERED_PROCUREMENT = "Contratação não cadastrada."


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


def unit_key(modalidade: int, window: tuple[date, date]) -> str:
    return f"modalidade={modalidade}|{window_key(window)}"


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


class _PncpIngestion(ListingIngestion):
    source = SOURCE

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
        super().__init__(
            fetcher=fetcher,
            checkpoint=checkpoint,
            state=state,
            run_id=request.run_id,
            wall_clock=wall_clock,
            limit=request.limit,
        )
        self.settings = settings
        self.request = request
        self.endpoints = PncpEndpoints(
            consulta_base_url=settings.pncp_consulta_base_url,
            api_base_url=settings.pncp_api_base_url,
            page_size=settings.pncp_page_size,
            items_page_size=settings.pncp_items_page_size,
        )
        self.modalidades: list[Modalidade] = []
        self.units: dict[str, tuple[int, tuple[date, date]]] = {}

    async def prepare(self) -> list[str]:
        self.modalidades = await self._discover_modalidades()
        windows = split_windows(
            self.request.date_from, self.request.date_to, self.settings.pncp_window_days
        )
        self.units = {
            unit_key(m.id, window): (m.id, window) for window in windows for m in self.modalidades
        }
        return list(self.units)

    async def _discover_modalidades(self) -> list[Modalidade]:
        artifact, body = await self.fetcher.fetch(self.endpoints.modalidades(), OK)
        if artifact.http_status != 200:
            raise SourceHttpError(
                f"{MODALIDADES} returned HTTP {artifact.http_status} ({artifact.body_path})"
            )
        active: list[Modalidade] = []
        for raw in parse_array(self.json(artifact, body), endpoint=MODALIDADES):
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
        self.log("modalidades", modalidades=[m.id for m in active])
        return active

    async def fetch_page(self, unit: str, page: int) -> Page | None:
        modalidade, window = self.units[unit]
        spec = self.endpoints.publicacao(window[0], window[1], modalidade, page)
        artifact, body = await self.fetcher.fetch(spec, OK_OR_EMPTY)
        if artifact.http_status == 204:  # no (more) records
            return None
        if artifact.http_status != 200:
            raise SourceHttpError(
                f"{PUBLICACAO} returned HTTP {artifact.http_status} for {unit} page {page} "
                f"({artifact.body_path})"
            )
        envelope = parse_envelope(self.json(artifact, body), endpoint=PUBLICACAO)
        if envelope.numeroPagina != page:
            raise SourceContractError(
                f"{PUBLICACAO} answered page {envelope.numeroPagina} for page {page}"
            )
        last = envelope.paginasRestantes == 0 or envelope.numeroPagina >= envelope.totalPaginas
        return Page(envelope.data, last=last, total_pages=envelope.totalPaginas)

    def record_key(self, raw: Any) -> str | None:
        procurement, _, _ = validate_record(Procurement, raw)
        return None if procurement is None else procurement.numeroControlePNCP

    async def enrich(self, key: str) -> None:
        procurement = ProcurementKey.parse(key)
        items: list[object] = []
        for page in range(1, MAX_PAGES_PER_LISTING + 1):
            spec = self.endpoints.itens(procurement, page)
            accepted = ITEMS_FIRST_PAGE if page == 1 else OK_OR_EMPTY
            artifact, body = await self.fetcher.fetch(spec, accepted)
            if artifact.http_status == 204:
                break
            if artifact.http_status == 404 and _says_unregistered(body):
                self.cp.discovery.items_unregistered += 1
                self.cp.discovery.items_unregistered_keys.append(key)
                return
            if artifact.http_status != 200:
                raise self.child_failure(artifact, key)
            batch = parse_array(self.json(artifact, body), endpoint=ITENS)
            items.extend(batch)
            if len(batch) < self.settings.pncp_items_page_size:
                break
        else:
            raise SourceContractError(f"{ITENS} did not terminate for {key}")

        with_result = sorted(
            {
                item["numeroItem"]
                for item in items
                if isinstance(item, dict)
                and item.get("temResultado") is True
                and type(item.get("numeroItem")) is int
            }
        )
        await asyncio.gather(*(self._fetch_results(procurement, n) for n in with_result))

        for page in range(1, MAX_PAGES_PER_LISTING + 1):
            accepted = CONTRACTS_FIRST_PAGE if page == 1 else OK_OR_EMPTY
            spec = self.endpoints.contratos(procurement, page)
            artifact, body = await self.fetcher.fetch(spec, accepted)
            if artifact.http_status == 204:
                break
            if artifact.http_status == 404 and page == 1:
                self.cp.discovery.contracts_404_as_empty += 1
                break
            if artifact.http_status != 200:
                raise self.child_failure(artifact, key)
            envelope = parse_envelope(self.json(artifact, body), endpoint=CONTRATOS)
            if envelope.paginasRestantes == 0 or envelope.numeroPagina >= envelope.totalPaginas:
                break
        else:
            raise SourceContractError(f"{CONTRATOS} did not terminate for {key}")

    async def _fetch_results(self, procurement: ProcurementKey, numero_item: int) -> None:
        spec = self.endpoints.resultados(procurement, numero_item)
        artifact, body = await self.fetcher.fetch(spec, OK_OR_EMPTY)
        if artifact.http_status == 200:
            parse_array(self.json(artifact, body), endpoint=RESULTADOS)
        elif artifact.http_status != 204:
            raise self.child_failure(artifact, procurement.control_number)

    def summarize(self, manifest: RunManifest) -> None:
        manifest.modalidades = [ModalidadeRef(codigo=m.id, nome=m.nome) for m in self.modalidades]
        # A window counts as covered only when every selected modalidade finished it.
        covered = covered_windows(self.cp.completed_units, len(self.modalidades))
        manifest.effective_from = min((w[0] for w in covered), default=None)
        manifest.effective_to = max((w[1] for w in covered), default=None)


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
    validate_run_id(request.run_id)
    if request.date_from > request.date_to:
        raise InvalidRequestError(f"--from {request.date_from} is after --to {request.date_to}")
    plan = RunPlan(
        source=SOURCE,
        run_id=request.run_id,
        mode=request.mode,
        scope=request.scope,
        parameters=RunParameters(
            date_from=request.date_from,
            date_to=request.date_to,
            limit=request.limit,
            modalidades=list(request.modalidades) if request.modalidades else None,
            max_requests=request.max_requests,
        ),
        fingerprint=plan_fingerprint(request, settings),
        watermark_to=request.date_to,
    )

    def factory(fetcher: RawFetcher, checkpoint: Checkpoint, state: StateStore) -> _PncpIngestion:
        return _PncpIngestion(
            settings=settings,
            request=request,
            fetcher=fetcher,
            checkpoint=checkpoint,
            state=state,
            wall_clock=wall_clock,
        )

    return await execute_run(
        settings,
        plan,
        factory,
        transport=transport,
        sleep=sleep,
        wall_clock=wall_clock,
        monotonic=monotonic,
        rng=rng,
    )


def _says_unregistered(body: bytes) -> bool:
    """True only for the exact "procurement not registered" answer of the pncp API."""
    try:
        answer = json.loads(body)
    except ValueError:
        return False
    return isinstance(answer, dict) and answer.get("message") == UNREGISTERED_PROCUREMENT
