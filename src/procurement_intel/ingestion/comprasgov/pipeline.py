"""Compras.gov.br API ingestion (three streams, one engine).

- ``modern`` (Lei 14.133): discovery by Compras.gov.br modalidade x publication day on
  ``1_consultarContratacoes_PNCP_14133``; each procurement is enriched through the ``_Id``
  endpoints keyed by ``idCompra`` (items; results when the procurement or an item says there
  is a result). No global item/result scans. Range or incremental; only this stream has a
  watermark (publication date), which moves only up to the newest day with records.
- ``legacy`` (federal, Lei 8.666): ``1_consultarLicitacao`` with ``pertence14133=false`` by
  publication window, items through ``2.1_consultarItemLicitacao_Id``. Range only.
- ``catalog_material`` / ``catalog_service`` (CATMAT/CATSER): a versioned snapshot of the
  item catalogue (all pages, or explicit codes / a page cap for a partial snapshot).
  Never part of a procurement run and never a watermark.
"""

import asyncio
import random
import time
from dataclasses import dataclass
from datetime import date
from typing import Any, Literal

import httpx2

from procurement_intel.ingestion.comprasgov import SOURCE
from procurement_intel.ingestion.comprasgov.contracts import (
    CatalogMaterialItem,
    CatalogServiceItem,
    ComprasEnvelope,
    LegacyProcurement,
    ModernProcurement,
    parse_envelope,
    require_complete,
)
from procurement_intel.ingestion.comprasgov.endpoints import (
    MODALIDADES,
    ComprasEndpoints,
)
from procurement_intel.ingestion.config import IngestionSettings
from procurement_intel.ingestion.contracts import SourceContractError, validate_record
from procurement_intel.ingestion.engine import (
    InvalidRequestError,
    ListingIngestion,
    Page,
    RunPlan,
    SourceHttpError,
    covered_windows,
    execute_run,
    split_windows,
    window_key,
)
from procurement_intel.ingestion.files import canonical_hash
from procurement_intel.ingestion.http import MonotonicClock, Sleep, WallClock, utc_now
from procurement_intel.ingestion.raw import RawArtifact, RawFetcher, RequestSpec
from procurement_intel.ingestion.run import (
    ModalidadeRef,
    RunManifest,
    RunMode,
    RunParameters,
    validate_run_id,
)
from procurement_intel.ingestion.state import Checkpoint, StateStore

MODERN = "modern"
LEGACY = "legacy"
CATALOG_STREAMS = {"material": "catalog_material", "service": "catalog_service"}

# Every Compras.gov.br answer used here is a 200 JSON envelope; "no records" is an empty
# `resultado` (observed), and a missing required parameter is a 404 (observed), so any
# other status fails the run and is kept as evidence.
OK = frozenset({200})


@dataclass(frozen=True)
class ModernRequest:
    run_id: str
    mode: RunMode
    date_from: date
    date_to: date
    limit: int | None = None
    modalidades: tuple[int, ...] | None = None
    max_requests: int | None = None

    @property
    def scope(self) -> Literal["full", "limited"]:
        return "limited" if self.limit is not None or self.modalidades is not None else "full"


@dataclass(frozen=True)
class LegacyRequest:
    run_id: str
    date_from: date
    date_to: date
    mode: RunMode = RunMode.RANGE
    limit: int | None = None
    max_requests: int | None = None

    @property
    def scope(self) -> Literal["full", "limited"]:
        return "limited" if self.limit is not None else "full"


@dataclass(frozen=True)
class CatalogRequest:
    run_id: str
    kind: Literal["material", "service"]
    mode: RunMode = RunMode.SNAPSHOT
    codes: tuple[int, ...] | None = None
    max_pages: int | None = None
    max_requests: int | None = None

    @property
    def scope(self) -> Literal["full", "limited"]:
        # Explicit codes or a page cap make a partial snapshot.
        return "limited" if self.codes is not None or self.max_pages is not None else "full"


def _fingerprint(settings: IngestionSettings, **values: Any) -> str:
    return canonical_hash(
        {
            "source": SOURCE,
            "base_url": settings.comprasgov_base_url,
            "page_size": settings.comprasgov_page_size,
            **values,
        }
    )


def _envelope(ingestion: ListingIngestion, artifact: RawArtifact, body: bytes) -> ComprasEnvelope:
    return parse_envelope(ingestion.json(artifact, body), endpoint=artifact.endpoint_family)


class _ComprasListing(ListingIngestion):
    source = SOURCE

    def __init__(
        self,
        *,
        settings: IngestionSettings,
        fetcher: RawFetcher,
        checkpoint: Checkpoint,
        state: StateStore,
        run_id: str,
        wall_clock: WallClock,
        limit: int | None,
    ) -> None:
        super().__init__(
            fetcher=fetcher,
            checkpoint=checkpoint,
            state=state,
            run_id=run_id,
            wall_clock=wall_clock,
            limit=limit,
        )
        self.settings = settings
        self.endpoints = ComprasEndpoints(
            base_url=settings.comprasgov_base_url,
            page_size=settings.comprasgov_page_size,
            catalog_page_size=settings.comprasgov_catalog_page_size,
        )

    async def listing_page(self, spec: RequestSpec, page: int, page_size: int) -> Page | None:
        artifact, body = await self.fetcher.fetch(spec, OK)
        if artifact.http_status != 200:
            raise SourceHttpError(
                f"{artifact.endpoint_family} returned HTTP {artifact.http_status} for page "
                f"{page} ({artifact.body_path})"
            )
        envelope = _envelope(self, artifact, body)
        if len(envelope.resultado) > page_size:
            raise SourceContractError(
                f"{artifact.endpoint_family} returned {len(envelope.resultado)} records for a "
                f"page of {page_size}"
            )
        if not envelope.resultado:
            # An empty window (0 records) or a page past the last one is a normal end
            # (observed: 200 + []). An empty page the envelope says should hold records is
            # not: ending the unit there would count unread records as captured.
            if envelope.totalRegistros == 0 or page > envelope.totalPaginas:
                return None
            raise SourceContractError(
                f"{artifact.endpoint_family} returned an empty page {page} of "
                f"{envelope.totalPaginas} ({envelope.totalRegistros} records announced)"
            )
        last = envelope.paginasRestantes == 0 or page >= envelope.totalPaginas
        return Page(envelope.resultado, last=last, total_pages=envelope.totalPaginas)

    async def fetch_complete(self, spec: RequestSpec, key: str) -> list[Any]:
        """One ``_Id`` answer, which must carry the whole set (see ``require_complete``)."""
        artifact, body = await self.fetcher.fetch(spec, OK)
        if artifact.http_status != 200:
            raise self.child_failure(artifact, key)
        envelope = _envelope(self, artifact, body)
        require_complete(envelope, endpoint=artifact.endpoint_family, key=key)
        return envelope.resultado


class _ModernIngestion(_ComprasListing):
    def __init__(self, *, request: ModernRequest, **kwargs: Any) -> None:
        super().__init__(run_id=request.run_id, limit=request.limit, **kwargs)
        self.request = request
        self.modalidades: list[int] = []
        self.units: dict[str, tuple[int, tuple[date, date]]] = {}
        # Whether the listing said the procurement has a result (drives the results call).
        self.has_result: dict[str, bool] = {}

    async def prepare(self) -> list[str]:
        codes = sorted(MODALIDADES)
        if self.request.modalidades is not None:
            codes = sorted(set(self.request.modalidades))
        self.modalidades = codes
        windows = split_windows(
            self.request.date_from, self.request.date_to, self.settings.comprasgov_window_days
        )
        self.units = {
            f"modalidade={code}|{window_key(window)}": (code, window)
            for window in windows
            for code in codes
        }
        return list(self.units)

    async def fetch_page(self, unit: str, page: int) -> Page | None:
        code, window = self.units[unit]
        spec = self.endpoints.contratacoes(window[0], window[1], code, page)
        result = await self.listing_page(spec, page, self.settings.comprasgov_page_size)
        if result is not None:
            # Records listed for a window were published on or after its first day, so a
            # non-empty window shows the replica has reached that day (the day itself with
            # the default one-day windows). Saved in the checkpoint with the page.
            confirmed = self.cp.publication_confirmed_to
            if confirmed is None or window[0] > confirmed:
                self.cp.publication_confirmed_to = window[0]
        return result

    def watermark_candidate(self, planned: date) -> date | None:
        """The newest publication day with records, not the end of the window: the source's
        publication lag is only observed (``COMPRASGOV_PUBLICATION_LAG_DAYS``), so trailing
        days that were empty in every modalidade may simply not be published yet. They do
        not move the watermark and are read again by the next run. Empty days before a
        day with records are covered: the source has already published past them."""
        return self.cp.publication_confirmed_to

    def record_key(self, raw: Any) -> str | None:
        procurement, _, _ = validate_record(ModernProcurement, raw)
        if procurement is None:
            return None
        self.has_result[procurement.idCompra] = procurement.existeResultado is True
        return procurement.idCompra

    async def enrich(self, key: str) -> None:
        items = await self.fetch_complete(self.endpoints.itens(key), key)
        item_says_result = any(
            isinstance(item, dict) and item.get("temResultado") is True for item in items
        )
        if self.has_result.get(key, False) or item_says_result:
            await self.fetch_complete(self.endpoints.resultados(key), key)

    def summarize(self, manifest: RunManifest) -> None:
        manifest.modalidades = [
            ModalidadeRef(codigo=code, nome=MODALIDADES[code]) for code in self.modalidades
        ]
        covered = covered_windows(self.cp.completed_units, len(self.modalidades))
        manifest.effective_from = min((w[0] for w in covered), default=None)
        manifest.effective_to = max((w[1] for w in covered), default=None)


class _LegacyIngestion(_ComprasListing):
    def __init__(self, *, request: LegacyRequest, **kwargs: Any) -> None:
        super().__init__(run_id=request.run_id, limit=request.limit, **kwargs)
        self.request = request
        self.units: dict[str, tuple[date, date]] = {}

    async def prepare(self) -> list[str]:
        windows = split_windows(
            self.request.date_from,
            self.request.date_to,
            self.settings.comprasgov_legacy_window_days,
        )
        self.units = {f"legacy|{window_key(window)}": window for window in windows}
        return list(self.units)

    async def fetch_page(self, unit: str, page: int) -> Page | None:
        window = self.units[unit]
        spec = self.endpoints.licitacoes(window[0], window[1], page)
        return await self.listing_page(spec, page, self.settings.comprasgov_page_size)

    def record_key(self, raw: Any) -> str | None:
        procurement, _, _ = validate_record(LegacyProcurement, raw)
        return None if procurement is None else procurement.id_compra

    async def enrich(self, key: str) -> None:
        await self.fetch_complete(self.endpoints.itens_licitacao(key), key)

    def summarize(self, manifest: RunManifest) -> None:
        covered = covered_windows(self.cp.completed_units, 1)
        manifest.effective_from = min((w[0] for w in covered), default=None)
        manifest.effective_to = max((w[1] for w in covered), default=None)


class _CatalogIngestion(_ComprasListing):
    # Catalogue snapshots have no children and no --limit: remembering every code in the
    # checkpoint would only make each page's checkpoint write grow with the snapshot.
    track_keys = False

    def __init__(self, *, request: CatalogRequest, **kwargs: Any) -> None:
        super().__init__(run_id=request.run_id, limit=None, **kwargs)
        self.request = request
        self.model: type[CatalogMaterialItem] | type[CatalogServiceItem] = (
            CatalogMaterialItem if request.kind == "material" else CatalogServiceItem
        )

    async def prepare(self) -> list[str]:
        if self.request.codes is not None:
            return [f"code={code}" for code in sorted(set(self.request.codes))]
        return ["all"]

    async def fetch_page(self, unit: str, page: int) -> Page | None:
        if unit == "all":
            if self.request.max_pages is not None and page > self.request.max_pages:
                return None
            spec = self.endpoints.catalogo(self.request.kind, page)
        else:
            spec = self.endpoints.catalogo(self.request.kind, page, int(unit.split("=", 1)[1]))
        return await self.listing_page(spec, page, self.settings.comprasgov_catalog_page_size)

    def record_key(self, raw: Any) -> str | None:
        record, _, _ = validate_record(self.model, raw)
        if record is None:
            return None
        if isinstance(record, CatalogMaterialItem):
            return f"M:{record.codigoItem}"
        return f"S:{record.codigoServico}"

    def count_listed(self) -> None:
        self.cp.discovery.records_listed += 1

    def count_invalid(self) -> None:
        self.cp.discovery.records_invalid += 1

    def count_enriched(self, count: int) -> None:
        """Catalogue records have no children."""


async def _execute(
    settings: IngestionSettings,
    plan: RunPlan,
    make: Any,
    *,
    transport: httpx2.AsyncBaseTransport | None,
    sleep: Sleep,
    wall_clock: WallClock,
    monotonic: MonotonicClock,
    rng: random.Random | None,
) -> RunManifest:
    def factory(fetcher: RawFetcher, checkpoint: Checkpoint, state: StateStore) -> ListingIngestion:
        ingestion: ListingIngestion = make(
            settings=settings,
            fetcher=fetcher,
            checkpoint=checkpoint,
            state=state,
            wall_clock=wall_clock,
        )
        return ingestion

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


async def run_modern_ingest(
    settings: IngestionSettings,
    request: ModernRequest,
    *,
    transport: httpx2.AsyncBaseTransport | None = None,
    sleep: Sleep = asyncio.sleep,
    wall_clock: WallClock = utc_now,
    monotonic: MonotonicClock = time.monotonic,
    rng: random.Random | None = None,
) -> RunManifest:
    """Run (or resume) one Lei 14.133 ingestion. A failed run never moves the watermark."""
    validate_run_id(request.run_id)
    if request.date_from > request.date_to:
        raise InvalidRequestError(f"--from {request.date_from} is after --to {request.date_to}")
    unknown = sorted(set(request.modalidades or ()) - set(MODALIDADES))
    if unknown:
        raise InvalidRequestError(
            f"modalidade codes not documented by Compras.gov.br (Manual v2.0 §10.1): {unknown}"
        )
    plan = RunPlan(
        source=SOURCE,
        stream=MODERN,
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
        fingerprint=_fingerprint(
            settings,
            stream=MODERN,
            mode=request.mode.value,
            date_from=request.date_from.isoformat(),
            date_to=request.date_to.isoformat(),
            limit=request.limit,
            modalidades=list(request.modalidades) if request.modalidades else None,
            max_requests=request.max_requests,
            window_days=settings.comprasgov_window_days,
        ),
        watermark_to=request.date_to,
    )

    def make(**kwargs: Any) -> _ModernIngestion:
        return _ModernIngestion(request=request, **kwargs)

    return await _execute(
        settings,
        plan,
        make,
        transport=transport,
        sleep=sleep,
        wall_clock=wall_clock,
        monotonic=monotonic,
        rng=rng,
    )


async def run_legacy_ingest(
    settings: IngestionSettings,
    request: LegacyRequest,
    *,
    transport: httpx2.AsyncBaseTransport | None = None,
    sleep: Sleep = asyncio.sleep,
    wall_clock: WallClock = utc_now,
    monotonic: MonotonicClock = time.monotonic,
    rng: random.Random | None = None,
) -> RunManifest:
    """Run (or resume) one bounded legacy ingestion (range only, no watermark)."""
    validate_run_id(request.run_id)
    if request.date_from > request.date_to:
        raise InvalidRequestError(f"--from {request.date_from} is after --to {request.date_to}")
    if request.mode not in (RunMode.RANGE, RunMode.SAMPLE):
        raise InvalidRequestError("the legacy stream supports explicit ranges only")
    plan = RunPlan(
        source=SOURCE,
        stream=LEGACY,
        run_id=request.run_id,
        mode=request.mode,
        scope=request.scope,
        parameters=RunParameters(
            date_from=request.date_from,
            date_to=request.date_to,
            limit=request.limit,
            max_requests=request.max_requests,
        ),
        fingerprint=_fingerprint(
            settings,
            stream=LEGACY,
            mode=request.mode.value,
            date_from=request.date_from.isoformat(),
            date_to=request.date_to.isoformat(),
            limit=request.limit,
            max_requests=request.max_requests,
            window_days=settings.comprasgov_legacy_window_days,
        ),
    )

    def make(**kwargs: Any) -> _LegacyIngestion:
        return _LegacyIngestion(request=request, **kwargs)

    return await _execute(
        settings,
        plan,
        make,
        transport=transport,
        sleep=sleep,
        wall_clock=wall_clock,
        monotonic=monotonic,
        rng=rng,
    )


async def run_catalog_ingest(
    settings: IngestionSettings,
    request: CatalogRequest,
    *,
    transport: httpx2.AsyncBaseTransport | None = None,
    sleep: Sleep = asyncio.sleep,
    wall_clock: WallClock = utc_now,
    monotonic: MonotonicClock = time.monotonic,
    rng: random.Random | None = None,
) -> RunManifest:
    """Take (or resume) one catalogue snapshot. Never touches any watermark."""
    validate_run_id(request.run_id)
    if request.mode not in (RunMode.SNAPSHOT, RunMode.SAMPLE):
        raise InvalidRequestError("catalogue runs are snapshots")
    stream = CATALOG_STREAMS[request.kind]
    plan = RunPlan(
        source=SOURCE,
        stream=stream,
        run_id=request.run_id,
        mode=request.mode,
        scope=request.scope,
        parameters=RunParameters(
            catalog_codes=sorted(set(request.codes)) if request.codes else None,
            max_pages=request.max_pages,
            max_requests=request.max_requests,
        ),
        fingerprint=_fingerprint(
            settings,
            stream=stream,
            mode=request.mode.value,
            codes=sorted(set(request.codes)) if request.codes else None,
            max_pages=request.max_pages,
            max_requests=request.max_requests,
            catalog_page_size=settings.comprasgov_catalog_page_size,
        ),
    )

    def make(**kwargs: Any) -> _CatalogIngestion:
        return _CatalogIngestion(request=request, **kwargs)

    return await _execute(
        settings,
        plan,
        make,
        transport=transport,
        sleep=sleep,
        wall_clock=wall_clock,
        monotonic=monotonic,
        rng=rng,
    )
