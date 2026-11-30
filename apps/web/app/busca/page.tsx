import type { Metadata } from "next";

import { ProcurementList } from "@/components/ProcurementList";
import { SearchForm, type SearchParams } from "@/components/SearchForm";
import { Unavailable } from "@/components/Unavailable";
import {
  api,
  type BrowseResponseLike,
  type DataStatus,
  type Facets,
  type SearchResponse,
} from "@/lib/api";

export const dynamic = "force-dynamic";
export const metadata: Metadata = { title: "Buscar contratações" };

const MODE_LABELS: Record<string, string> = {
  hybrid: "híbrida (palavras + significado)",
  lexical: "por palavras",
  semantic: "por significado",
};

export default async function SearchPage({ searchParams }: PageProps<"/busca">) {
  const raw = await searchParams;
  const params: SearchParams = Object.fromEntries(
    Object.entries(raw).map(([k, v]) => [k, Array.isArray(v) ? v[0] : v]),
  );
  let status: DataStatus, facets: Facets;
  try {
    [status, facets] = await Promise.all([
      api<DataStatus>("/meta/data-status"),
      api<Facets>("/facets"),
    ]);
  } catch {
    return <Unavailable what="A busca" />;
  }
  const query = params.q?.trim();
  const filters = { uf: params.uf, modality: params.modality };
  const result = query
    ? await api<SearchResponse>("/search", { q: query, mode: params.mode, ...filters })
    : null;
  const browse = query
    ? null
    : await api<BrowseResponseLike>("/procurements", { limit: "20", ...filters });

  return (
    <div className="stack-lg">
      <section className="stack">
        <h1>Buscar contratações</h1>
        <SearchForm params={params} facets={facets} semantic={status.semantic_search} />
      </section>
      {result && (
        <section className="stack" aria-live="polite">
          <p className="meta">
            {result.results.length === 0
              ? "Nada encontrado."
              : `${result.results.length} contratações mais relevantes`}{" "}
            para “{result.query}”, busca {MODE_LABELS[result.mode_used]}
            {result.mode_used !== result.mode_requested &&
              " (a busca por significado não está disponível agora)"}
            .
          </p>
          {result.results.length === 0 ? (
            <p>
              Tente palavras do objeto da compra (“aquisição de pneus”), o nome de um órgão, ou a
              busca por significado com uma descrição mais livre.
            </p>
          ) : (
            <ProcurementList
              items={result.results.map((r) => r.procurement)}
              extra={(p) => {
                const hit = result.results.find((r) => r.procurement.procurement_id === p.procurement_id);
                if (!hit || result.mode_used !== "hybrid") return null;
                return (
                  <p className="meta">
                    Posição por palavras: {hit.lexical_rank ?? "fora das 100 primeiras"}; por
                    significado: {hit.semantic_rank ?? "fora das 100 primeiras"}
                  </p>
                );
              }}
            />
          )}
        </section>
      )}
      {browse && (
        <section className="stack">
          <h2>Publicadas mais recentemente</h2>
          <ProcurementList items={browse.results} />
        </section>
      )}
    </div>
  );
}
