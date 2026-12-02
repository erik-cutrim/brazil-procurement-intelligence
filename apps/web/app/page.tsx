import Link from "next/link";

import { Bars } from "@/components/Bars";
import { SearchForm } from "@/components/SearchForm";
import { SignalStamp } from "@/components/SignalStamp";
import { Unavailable } from "@/components/Unavailable";
import { api, type DataStatus, type Overview, type Signal } from "@/lib/api";
import { formatter } from "@/lib/format";
import type { Locale } from "@/lib/i18n";
import { getLocale } from "@/lib/locale";
import { explainSignal } from "@/lib/signals";

export const dynamic = "force-dynamic";

// Queries run against the records as published, in Portuguese, in either interface language.
const EXAMPLES = ["merenda escolar", "pneus", "locação de veículos", "material de limpeza"];

const COPY = {
  "pt-BR": {
    unavailable: "O painel",
    title: "O que o poder público está comprando?",
    period: (from: string, to: string) => (from === to ? `em ${from}` : `entre ${from} e ${to}`),
    lede: (n: string, period: string, buyers: string, total: string) =>
      `${n} contratações publicadas ${period} por ${buyers} unidades compradoras, somando ` +
      `${total} estimados. Cada número aqui leva ao registro oficial de onde saiu.`,
    tryThese: "Experimente:",
    signals: "Sinais para revisão",
    signalsNote:
      "Padrões estatísticos que merecem um segundo olhar: preço muito acima de compras " +
      "comparáveis, fornecedor com cadastro irregular, empresa aberta pouco antes de vencer. " +
      "Não são indícios de fraude; cada um mostra a regra, a evidência e a fonte.",
    noSignals: "Nenhum sinal na publicação atual.",
    viewRecord: "Ver registro",
    allSignals: "Todos os sinais",
    how: "Como se compra",
    byModality: "Contratações por modalidade",
    noModality: "Não informada",
    where: "Onde se compra",
    byUf: "Contratações por UF",
    source: "De onde vem",
    publication: (run: string, date: string, silver: string) =>
      `Publicação ${run}, gerada em ${date} a partir da Silver ${silver}.`,
    semanticOn: (model: string) => `A busca por significado usa o modelo ${model}, rodando localmente.`,
    semanticOff: "A busca por significado não está ativa nesta publicação.",
    path: "Veja o caminho completo, da API oficial até esta página",
  },
  en: {
    unavailable: "The overview",
    title: "What is the Brazilian state buying?",
    period: (from: string, to: string) => (from === to ? `on ${from}` : `between ${from} and ${to}`),
    lede: (n: string, period: string, buyers: string, total: string) =>
      `${n} procurements published ${period} by ${buyers} buying units, adding up to ` +
      `${total} estimated. Every number here leads to the official record it came from.`,
    tryThese: "Try (records are in Portuguese):",
    signals: "Review signals",
    signalsNote:
      "Statistical patterns worth a second look: a price far above comparable purchases, a " +
      "supplier with an irregular registration, a company opened just before winning. They are " +
      "not evidence of fraud; each one shows its rule, its evidence and its source.",
    noSignals: "No signals in the current publication.",
    viewRecord: "View record",
    allSignals: "All signals",
    how: "How it is bought",
    byModality: "Procurements by procedure",
    noModality: "Not informed",
    where: "Where it is bought",
    byUf: "Procurements by state",
    source: "Where the data comes from",
    publication: (run: string, date: string, silver: string) =>
      `Publication ${run}, built on ${date} from Silver run ${silver}.`,
    semanticOn: (model: string) => `Search by meaning uses the ${model} model, running locally.`,
    semanticOff: "Search by meaning is not active in this publication.",
    path: "Follow the whole path, from the official API to this page",
  },
} satisfies Record<Locale, unknown>;

export default async function Home() {
  const locale = await getLocale();
  const f = formatter(locale);
  const t = COPY[locale];
  let status: DataStatus, overview: Overview, signals: Signal[];
  try {
    [status, overview, signals] = await Promise.all([
      api<DataStatus>("/meta/data-status"),
      api<Overview>("/stats/overview"),
      api<Signal[]>("/signals", { limit: "6" }),
    ]);
  } catch {
    return <Unavailable what={t.unavailable} locale={locale} />;
  }
  const { coverage } = status;
  const period = t.period(f.date(coverage.first_publication), f.date(coverage.last_publication));

  return (
    <div className="stack-lg">
      <section className="stack" aria-labelledby="hero">
        <h1 id="hero" className="hero-title">
          {t.title}
        </h1>
        <p className="lede">
          {t.lede(
            f.number(overview.totals.procurements),
            period,
            f.number(overview.totals.buyers),
            f.moneyCompact(overview.totals.estimated_total),
          )}
        </p>
        <SearchForm params={{}} locale={locale} semantic={status.semantic_search} autoFocus />
        <p className="meta">
          {t.tryThese}{" "}
          {EXAMPLES.map((q, i) => (
            <span key={q}>
              {i > 0 && ", "}
              <Link href={`/busca?q=${encodeURIComponent(q)}`} lang="pt-BR">
                {q}
              </Link>
            </span>
          ))}
        </p>
      </section>

      <section className="section" aria-labelledby="sinais">
        <h2 id="sinais">{t.signals}</h2>
        <div className="stack">
          <p className="note">{t.signalsNote}</p>
          {signals.length === 0 ? (
            <p className="muted">{t.noSignals}</p>
          ) : (
            <ol className="records">
              {signals.map((s, i) => (
                <li key={s.signal_id}>
                  <article className="record">
                    <div className="stack" style={{ gap: 0 }}>
                      <h3>
                        <Link href={`/contratacoes/${s.procurement_id ?? ""}`} lang="pt-BR">
                          {s.object_description ?? s.supplier_name ?? t.viewRecord}
                        </Link>
                      </h3>
                      <p>{explainSignal(s, f)}</p>
                      <p className="meta" lang="pt-BR">
                        {s.supplier_name ? `${s.supplier_name} — ` : ""}
                        {s.buyer_entity_name ?? ""}
                        {s.uf ? `/${s.uf}` : ""}
                      </p>
                    </div>
                    <SignalStamp type={s.signal_type} severity={s.severity} f={f} land={i === 0} />
                  </article>
                </li>
              ))}
            </ol>
          )}
          <p>
            <Link href="/sinais">{t.allSignals}</Link>
          </p>
        </div>
      </section>

      <section className="section" aria-labelledby="modalidades">
        <h2 id="modalidades">{t.how}</h2>
        <Bars
          label={t.byModality}
          f={f}
          rows={overview.by_modality.map((m) => ({
            name: m.modality_name ?? t.noModality,
            value: m.procurements,
          }))}
        />
      </section>

      <section className="section" aria-labelledby="ufs">
        <h2 id="ufs">{t.where}</h2>
        <Bars
          label={t.byUf}
          f={f}
          rows={overview.by_uf.slice(0, 12).map((u) => ({ name: u.uf, value: u.procurements }))}
        />
      </section>

      <section className="section" aria-labelledby="fonte">
        <h2 id="fonte">{t.source}</h2>
        <div className="stack">
          <p>
            {t.publication(status.gold_run_id, f.date(status.published_at), status.silver_run_id)}{" "}
            {status.semantic_search ? t.semanticOn(status.embedding_model ?? "") : t.semanticOff}
          </p>
          <p>
            <Link href="/metodologia">{t.path}</Link>
          </p>
        </div>
      </section>
    </div>
  );
}
