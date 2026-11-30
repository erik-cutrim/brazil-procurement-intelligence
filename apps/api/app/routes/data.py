"""Published procurement data: search, details, signals, prices and overview (read-only)."""

from datetime import date
from typing import Annotated, Literal

from fastapi import APIRouter, Depends, HTTPException, Path, Query, Request, status

from app.query_encoder import QueryEncoder
from app.repository import NotPublishedError, Repository
from app.schemas import (
    BrowseResponse,
    BuyerDetail,
    DataStatus,
    Facets,
    Overview,
    PriceGroup,
    ProcurementDetail,
    ProcurementSummary,
    SearchResponse,
    SearchResult,
    Signal,
    SupplierDetail,
)
from procurement_intel.search.query import Filters

router = APIRouter(tags=["data"])

SOURCES = [
    {"name": "PNCP — Portal Nacional de Contratações Públicas", "url": "https://pncp.gov.br"},
    {"name": "Compras.gov.br — dados abertos", "url": "https://dadosabertos.compras.gov.br"},
    {
        "name": "Receita Federal — CNPJ dados abertos",
        "url": "https://arquivos.receitafederal.gov.br",
    },
]
Id = Annotated[str, Path(min_length=64, max_length=64, pattern=r"^[0-9a-f]{64}$")]


def get_repository(request: Request) -> Repository:
    repository: Repository = request.app.state.repository
    return repository


def get_encoder(request: Request) -> QueryEncoder:
    encoder: QueryEncoder = request.app.state.query_encoder
    return encoder


Repo = Annotated[Repository, Depends(get_repository)]


def _published(repo: Repository) -> dict[str, object]:
    try:
        return repo.publication()
    except NotPublishedError:
        raise HTTPException(
            status.HTTP_503_SERVICE_UNAVAILABLE, detail="no data has been published yet"
        ) from None


def _not_found(kind: str) -> HTTPException:
    return HTTPException(status.HTTP_404_NOT_FOUND, detail=f"{kind} not found")


@router.get("/meta/data-status")
def data_status(repo: Repo) -> DataStatus:
    """The publication being served: runs, counts, coverage window and sources."""
    publication = _published(repo)
    return DataStatus.model_validate(
        {
            **publication,
            "semantic_search": bool(publication.get("embedding_model")),
            "coverage": repo.coverage(),
            "sources": SOURCES,
        }
    )


@router.get("/search")
def search(
    repo: Repo,
    encoder: Annotated[QueryEncoder, Depends(get_encoder)],
    q: Annotated[str, Query(min_length=2, max_length=200)],
    mode: Literal["hybrid", "lexical", "semantic"] = "hybrid",
    uf: Annotated[str | None, Query(pattern=r"^[A-Z]{2}$")] = None,
    modality: Annotated[str | None, Query(max_length=120)] = None,
    published_from: date | None = None,
    published_to: date | None = None,
    limit: Annotated[int, Query(ge=1, le=50)] = 20,
) -> SearchResponse:
    """Hybrid (lexical + semantic, RRF), lexical or semantic search over procurements."""
    publication = _published(repo)
    model = publication.get("embedding_model")
    used = mode
    vector = None
    if mode != "lexical":
        vector = encoder.encode(str(model), q) if model else None
        if vector is None:
            used = "lexical"
    rows = repo.search(
        q,
        mode=used,
        vector=vector,
        filters=Filters(uf, modality, published_from, published_to),
        limit=limit,
    )
    return SearchResponse(
        query=q,
        mode_requested=mode,
        mode_used=used,
        embedding_model=str(model) if model and used != "lexical" else None,
        results=[
            SearchResult(
                procurement=ProcurementSummary.model_validate(row),
                score=hit.score,
                lexical_rank=hit.lexical_rank,
                semantic_rank=hit.semantic_rank,
            )
            for hit, row in rows
        ],
    )


@router.get("/procurements")
def browse(
    repo: Repo,
    uf: Annotated[str | None, Query(pattern=r"^[A-Z]{2}$")] = None,
    modality: Annotated[str | None, Query(max_length=120)] = None,
    published_from: date | None = None,
    published_to: date | None = None,
    limit: Annotated[int, Query(ge=1, le=100)] = 20,
    offset: Annotated[int, Query(ge=0, le=10_000)] = 0,
) -> BrowseResponse:
    """Most recent procurements, with filters."""
    _published(repo)
    rows = repo.browse(
        Filters(uf, modality, published_from, published_to), limit=limit, offset=offset
    )
    return BrowseResponse(
        results=[ProcurementSummary.model_validate(r) for r in rows], limit=limit, offset=offset
    )


@router.get("/facets")
def facets(repo: Repo) -> Facets:
    _published(repo)
    return Facets.model_validate(repo.facets())


@router.get("/procurements/{procurement_id}")
def procurement(repo: Repo, procurement_id: Id) -> ProcurementDetail:
    """A procurement with its items, awards (and price positions), contracts, signals and the
    source records behind each of them."""
    _published(repo)
    row = repo.procurement(procurement_id)
    if row is None:
        raise _not_found("procurement")
    items, awards, contracts = (
        repo.items(procurement_id),
        repo.awards(procurement_id),
        repo.contracts(procurement_id),
    )
    ids = [procurement_id, *(i["item_id"] for i in items), *(a["award_id"] for a in awards)]
    ids += [c["contract_id"] for c in contracts]
    return ProcurementDetail.model_validate(
        {
            "procurement": row,
            "items": items,
            "awards": awards,
            "contracts": contracts,
            "signals": repo.signals_for("procurement_id", procurement_id),
            "provenance": repo.provenance(ids),
        }
    )


@router.get("/suppliers/{supplier_id}")
def supplier(repo: Repo, supplier_id: Id) -> SupplierDetail:
    _published(repo)
    row = repo.supplier(supplier_id)
    if row is None:
        raise _not_found("supplier")
    totals, recent = repo.supplier_activity(supplier_id, limit=20)
    return SupplierDetail.model_validate(
        {
            "supplier": row,
            "totals": totals,
            "recent_procurements": recent,
            "signals": repo.signals_for("supplier_id", supplier_id),
        }
    )


@router.get("/buyers/{buyer_id}")
def buyer(repo: Repo, buyer_id: Id) -> BuyerDetail:
    _published(repo)
    row = repo.buyer(buyer_id)
    if row is None:
        raise _not_found("buyer")
    totals, suppliers, recent = repo.buyer_activity(buyer_id, limit=20)
    return BuyerDetail.model_validate(
        {
            "buyer": row,
            "totals": totals,
            "top_suppliers": suppliers,
            "recent_procurements": recent,
            "signals": repo.signals_for("buyer_id", buyer_id),
        }
    )


@router.get("/signals")
def signals(
    repo: Repo,
    signal_type: Annotated[str | None, Query(alias="type", max_length=40)] = None,
    severity: Literal["low", "medium", "high"] | None = None,
    limit: Annotated[int, Query(ge=1, le=100)] = 30,
    offset: Annotated[int, Query(ge=0, le=10_000)] = 0,
) -> list[Signal]:
    """Review signals (statistical patterns, not evidence of wrongdoing), most severe first."""
    _published(repo)
    rows = repo.signals(signal_type=signal_type, severity=severity, limit=limit, offset=offset)
    return [Signal.model_validate(r) for r in rows]


@router.get("/prices/groups/{price_group_id}")
def price_group(
    repo: Repo,
    price_group_id: Annotated[str, Path(min_length=32, max_length=32, pattern=r"^[0-9a-f]{32}$")],
) -> PriceGroup:
    """A comparable price group (same code or description and same unit) and its awards."""
    _published(repo)
    group, awards = repo.price_group(price_group_id)
    if group is None:
        raise _not_found("price group")
    return PriceGroup(group=group, awards=awards)


@router.get("/stats/overview")
def overview(repo: Repo) -> Overview:
    _published(repo)
    return Overview.model_validate(repo.overview())
