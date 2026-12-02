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
import { formatter } from "@/lib/format";
import type { Locale } from "@/lib/i18n";
import { getLocale } from "@/lib/locale";

export const dynamic = "force-dynamic";

const COPY = {
  "pt-BR": {
    title: "Buscar contratações",
    unavailable: "A busca",
    modes: {
      hybrid: "híbrida (palavras + significado)",
      lexical: "por palavras",
      semantic: "por significado",
    } as Record<string, string>,
    nothing: "Nada encontrado",
    found: (n: string) => `${n} contratações mais relevantes`,
    summary: (head: string, query: string, mode: string) => `${head} para “${query}”, busca ${mode}`,
    fallback: " (a busca por significado não está disponível agora)",
    tips:
      "Tente palavras do objeto da compra (“aquisição de pneus”), o nome de um órgão, ou a busca " +
      "por significado com uma descrição mais livre.",
    outside: "fora das 100 primeiras",
    ranks: (lexical: string, semantic: string) =>
      `Posição por palavras: ${lexical}; por significado: ${semantic}`,
    latest: "Publicadas mais recentemente",
  },
  en: {
    title: "Search procurements",
    unavailable: "Search",
    modes: {
      hybrid: "hybrid (words + meaning)",
      lexical: "by words",
      semantic: "by meaning",
    } as Record<string, string>,
    nothing: "Nothing found",
    found: (n: string) => `${n} most relevant procurements`,
    summary: (head: string, query: string, mode: string) => `${head} for “${query}”, ${mode} search`,
    fallback: " (search by meaning is not available right now)",
    tips:
      "Records are in Portuguese. Try words from the object of the purchase (“aquisição de " +
      "pneus”), the name of a buyer, or search by meaning with a looser description.",
    outside: "outside the top 100",
    ranks: (lexical: string, semantic: string) =>
      `Rank by words: ${lexical}; by meaning: ${semantic}`,
    latest: "Most recently published",
  },
} satisfies Record<Locale, unknown>;

export async function generateMetadata(): Promise<Metadata> {
  return { title: COPY[await getLocale()].title };
}

export default async function SearchPage({ searchParams }: PageProps<"/busca">) {
  const locale = await getLocale();
  const f = formatter(locale);
  const t = COPY[locale];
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
    return <Unavailable what={t.unavailable} locale={locale} />;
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
        <h1>{t.title}</h1>
        <SearchForm params={params} locale={locale} facets={facets} semantic={status.semantic_search} />
      </section>
      {result && (
        <section className="stack" aria-live="polite">
          <p className="meta">
            {t.summary(
              result.results.length === 0 ? t.nothing : t.found(f.number(result.results.length)),
              result.query,
              t.modes[result.mode_used] ?? result.mode_used,
            )}
            {result.mode_used !== result.mode_requested && t.fallback}.
          </p>
          {result.results.length === 0 ? (
            <p>{t.tips}</p>
          ) : (
            <ProcurementList
              items={result.results.map((r) => r.procurement)}
              f={f}
              extra={(p) => {
                const hit = result.results.find((r) => r.procurement.procurement_id === p.procurement_id);
                if (!hit || result.mode_used !== "hybrid") return null;
                return (
                  <p className="meta">
                    {t.ranks(
                      hit.lexical_rank != null ? f.number(hit.lexical_rank) : t.outside,
                      hit.semantic_rank != null ? f.number(hit.semantic_rank) : t.outside,
                    )}
                  </p>
                );
              }}
            />
          )}
        </section>
      )}
      {browse && (
        <section className="stack">
          <h2>{t.latest}</h2>
          <ProcurementList items={browse.results} f={f} />
        </section>
      )}
    </div>
  );
}
