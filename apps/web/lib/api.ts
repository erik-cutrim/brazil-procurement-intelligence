// Server-side client for the FastAPI backend (never called from the browser directly:
// pages are server components). Types mirror apps/api/app/schemas.py.

const BASE = process.env.API_INTERNAL_URL ?? "http://127.0.0.1:8000";

export type Severity = "low" | "medium" | "high";

export interface ProcurementSummary {
  procurement_id: string;
  pncp_control_number: string | null;
  object_description: string | null;
  buyer_id: string | null;
  buyer_entity_name: string | null;
  buyer_unit_name: string | null;
  uf: string | null;
  municipality_name: string | null;
  modality_name: string | null;
  status: string | null;
  publication_date: string | null;
  estimated_total_value: number | null;
  awarded_total_value: number | null;
  items_count: number;
  suppliers_count: number;
  signals_count: number;
  max_signal_severity: Severity | null;
  portal_url: string | null;
  source_system: string;
}

export interface SearchResponse {
  query: string;
  mode_requested: string;
  mode_used: string;
  embedding_model: string | null;
  results: {
    procurement: ProcurementSummary;
    score: number;
    lexical_rank: number | null;
    semantic_rank: number | null;
  }[];
}

export interface Signal {
  signal_id: string;
  signal_type: string;
  severity: Severity;
  subject_type: string;
  subject_id: string;
  procurement_id: string | null;
  supplier_id: string | null;
  buyer_id: string | null;
  observed_on: string | null;
  metric_value: number | null;
  threshold: number | null;
  evidence: Record<string, unknown> | null;
  explanation: string;
  object_description?: string | null;
  buyer_entity_name?: string | null;
  supplier_name?: string | null;
  uf?: string | null;
}

export interface Item {
  item_id: string;
  source_item_number: number | null;
  item_type: string | null;
  catalog_code: string | null;
  catalog_description: string | null;
  description: string | null;
  quantity: number | null;
  unit_raw: string | null;
  estimated_unit_price: number | null;
  estimated_total_price: number | null;
  awards_count: number;
}

export interface Award {
  award_id: string;
  item_id: string | null;
  source_item_number: number | null;
  supplier_id: string | null;
  supplier_type: string;
  supplier_name: string | null;
  supplier_cnpj: string | null;
  awarded_quantity: number | null;
  awarded_unit_price: number | null;
  awarded_total_price: number | null;
  unit_normalized: string | null;
  award_date: string | null;
  status: string | null;
  ratio_to_median: number | null;
  median_unit_price: number | null;
  comparables: number | null;
  price_group_id: string | null;
}

export interface Contract {
  contract_id: string;
  pncp_control_number: string | null;
  supplier_id: string | null;
  supplier_name: string | null;
  contract_number: string | null;
  contract_type_name: string | null;
  object_description: string | null;
  signed_at: string | null;
  start_date: string | null;
  end_date: string | null;
  initial_value: number | null;
  global_value: number | null;
}

export interface Provenance {
  entity_type: string;
  source_system: string;
  source_entity: string;
  source_key: string;
  endpoint_family_or_file: string | null;
  raw_sha256: string;
  fetched_at: string | null;
  source_run_id: string;
  access_method: string;
}

type Row = Record<string, string | number | boolean | null>;

export interface ProcurementDetail {
  procurement: Row;
  items: Item[];
  awards: Award[];
  contracts: Contract[];
  signals: Signal[];
  provenance: Provenance[];
}

export interface SupplierDetail {
  supplier: Row;
  totals: Row;
  recent_procurements: ProcurementSummary[];
  signals: Signal[];
}

export interface BuyerDetail {
  buyer: Row;
  totals: Row;
  top_suppliers: Row[];
  recent_procurements: ProcurementSummary[];
  signals: Signal[];
}

export interface DataStatus {
  gold_run_id: string;
  silver_run_id: string;
  published_at: string;
  row_counts: Record<string, number>;
  embedding_model: string | null;
  semantic_search: boolean;
  coverage: {
    first_publication: string | null;
    last_publication: string | null;
    procurements: number;
    buyers: number;
  };
  sources: { name: string; url: string }[];
}

export interface Overview {
  totals: {
    procurements: number;
    estimated_total: number | null;
    awarded_total: number | null;
    buyers: number;
    suppliers: number;
  };
  signals_by_type: { signal_type: string; severity: Severity; count: number }[];
  monthly: { month: string; procurements: number; estimated_total: number | null }[];
  by_modality: { modality_name: string | null; procurements: number; estimated_total: number | null }[];
  by_uf: { uf: string; procurements: number; estimated_total: number | null }[];
}

export interface BrowseResponseLike {
  results: ProcurementSummary[];
  limit: number;
  offset: number;
}

export interface Facets {
  ufs: string[];
  modalities: string[];
}

export class ApiError extends Error {
  constructor(
    readonly status: number,
    message: string,
  ) {
    super(message);
  }
}

export async function api<T>(
  path: string,
  params?: Record<string, string | undefined>,
): Promise<T> {
  const url = new URL(`/api/v1${path}`, BASE);
  for (const [key, value] of Object.entries(params ?? {})) {
    if (value) url.searchParams.set(key, value);
  }
  const response = await fetch(url, { cache: "no-store", signal: AbortSignal.timeout(15_000) });
  if (!response.ok) {
    throw new ApiError(response.status, `${response.status} ${url.pathname}`);
  }
  return (await response.json()) as T;
}

/** null for 404 (a missing record), errors otherwise. */
export async function apiOrNull<T>(path: string): Promise<T | null> {
  try {
    return await api<T>(path);
  } catch (error) {
    if (error instanceof ApiError && (error.status === 404 || error.status === 422)) return null;
    throw error;
  }
}
