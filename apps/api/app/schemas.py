"""Response models. Amounts are floats for display; Gold keeps the exact decimals."""

from datetime import date, datetime
from typing import Any, Literal

from pydantic import BaseModel, ConfigDict


class Model(BaseModel):
    model_config = ConfigDict(extra="ignore")


Severity = Literal["low", "medium", "high"]


class ProcurementSummary(Model):
    procurement_id: str
    pncp_control_number: str | None
    object_description: str | None
    buyer_id: str | None
    buyer_entity_name: str | None
    buyer_unit_name: str | None
    uf: str | None
    municipality_name: str | None
    modality_name: str | None
    status: str | None
    publication_date: date | None
    estimated_total_value: float | None
    awarded_total_value: float | None
    items_count: int
    suppliers_count: int
    signals_count: int
    max_signal_severity: Severity | None
    portal_url: str | None
    source_system: str


class SearchResult(Model):
    procurement: ProcurementSummary
    score: float
    lexical_rank: int | None
    semantic_rank: int | None


class SearchResponse(Model):
    query: str
    mode_requested: str
    mode_used: str
    embedding_model: str | None
    results: list[SearchResult]


class BrowseResponse(Model):
    results: list[ProcurementSummary]
    limit: int
    offset: int


class Facets(Model):
    ufs: list[str]
    modalities: list[str]


class Signal(Model):
    signal_id: str
    signal_type: str
    severity: Severity
    subject_type: str
    subject_id: str
    procurement_id: str | None
    supplier_id: str | None
    buyer_id: str | None
    observed_on: date | None
    metric_value: float | None
    threshold: float | None
    evidence: dict[str, Any] | None
    explanation: str
    object_description: str | None = None
    buyer_entity_name: str | None = None
    supplier_name: str | None = None
    uf: str | None = None


class Item(Model):
    item_id: str
    source_item_number: int | None
    item_type: str | None
    catalog_code: str | None
    catalog_description: str | None
    description: str | None
    quantity: float | None
    unit_raw: str | None
    estimated_unit_price: float | None
    estimated_total_price: float | None
    awards_count: int


class Award(Model):
    award_id: str
    item_id: str | None
    source_item_number: int | None
    supplier_id: str | None
    supplier_type: str
    supplier_name: str | None
    supplier_cnpj: str | None
    awarded_quantity: float | None
    awarded_unit_price: float | None
    awarded_total_price: float | None
    unit_normalized: str | None
    award_date: date | None
    status: str | None
    ratio_to_median: float | None
    median_unit_price: float | None
    comparables: int | None
    price_group_id: str | None


class Contract(Model):
    contract_id: str
    pncp_control_number: str | None
    supplier_id: str | None
    supplier_name: str | None
    contract_number: str | None
    contract_type_name: str | None
    object_description: str | None
    signed_at: date | None
    start_date: date | None
    end_date: date | None
    initial_value: float | None
    global_value: float | None


class Provenance(Model):
    entity_type: str
    source_system: str
    source_entity: str
    source_key: str
    endpoint_family_or_file: str | None
    raw_sha256: str
    fetched_at: datetime | None
    source_run_id: str
    access_method: str


class ProcurementDetail(Model):
    procurement: dict[str, Any]
    items: list[Item]
    awards: list[Award]
    contracts: list[Contract]
    signals: list[Signal]
    provenance: list[Provenance]


class SupplierDetail(Model):
    supplier: dict[str, Any]
    totals: dict[str, Any]
    recent_procurements: list[ProcurementSummary]
    signals: list[Signal]


class BuyerDetail(Model):
    buyer: dict[str, Any]
    totals: dict[str, Any]
    top_suppliers: list[dict[str, Any]]
    recent_procurements: list[ProcurementSummary]
    signals: list[Signal]


class PriceGroup(Model):
    group: dict[str, Any]
    awards: list[dict[str, Any]]


class DataStatus(Model):
    publication_id: int
    gold_run_id: str
    silver_run_id: str
    gold_version: str
    kind: str
    published_at: datetime
    row_counts: dict[str, int]
    embedding_model: str | None
    semantic_search: bool
    coverage: dict[str, Any]
    sources: list[dict[str, str]]


class Overview(Model):
    totals: dict[str, Any]
    signals_by_type: list[dict[str, Any]]
    monthly: list[dict[str, Any]]
    by_modality: list[dict[str, Any]]
    by_uf: list[dict[str, Any]]
