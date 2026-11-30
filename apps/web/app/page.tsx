import Link from "next/link";

import { Bars } from "@/components/Bars";
import { SearchForm } from "@/components/SearchForm";
import { SignalStamp } from "@/components/SignalStamp";
import { Unavailable } from "@/components/Unavailable";
import { api, type DataStatus, type Overview, type Signal } from "@/lib/api";
import { formatDate, formatMoneyCompact, formatNumber } from "@/lib/format";

export const dynamic = "force-dynamic";

const EXAMPLES = ["merenda escolar", "pneus", "locação de veículos", "material de limpeza"];

export default async function Home() {
  let status: DataStatus, overview: Overview, signals: Signal[];
  try {
    [status, overview, signals] = await Promise.all([
      api<DataStatus>("/meta/data-status"),
      api<Overview>("/stats/overview"),
      api<Signal[]>("/signals", { limit: "6" }),
    ]);
  } catch {
    return <Unavailable what="O painel" />;
  }
  const { coverage } = status;
  const period =
    coverage.first_publication === coverage.last_publication
      ? `em ${formatDate(coverage.first_publication)}`
      : `entre ${formatDate(coverage.first_publication)} e ${formatDate(coverage.last_publication)}`;

  return (
    <div className="stack-lg">
      <section className="stack" aria-labelledby="hero">
        <h1 id="hero" style={{ fontSize: "var(--step-4)", fontStretch: "118%", maxWidth: "18ch" }}>
          O que o poder público está comprando?
        </h1>
        <p style={{ fontSize: "var(--step-1)" }}>
          {formatNumber(overview.totals.procurements)} contratações publicadas {period} por{" "}
          {formatNumber(overview.totals.buyers)} unidades compradoras, somando{" "}
          {formatMoneyCompact(overview.totals.estimated_total)} estimados. Cada número aqui
          leva ao registro oficial de onde saiu.
        </p>
        <SearchForm params={{}} semantic={status.semantic_search} autoFocus />
        <p className="meta">
          Experimente:{" "}
          {EXAMPLES.map((q, i) => (
            <span key={q}>
              {i > 0 && ", "}
              <Link href={`/busca?q=${encodeURIComponent(q)}`}>{q}</Link>
            </span>
          ))}
        </p>
      </section>

      <section className="section" aria-labelledby="sinais">
        <h2 id="sinais">Sinais para revisão</h2>
        <div className="stack">
          <p className="note">
            Padrões estatísticos que merecem um segundo olhar: preço muito acima de compras
            comparáveis, fornecedor com cadastro irregular, empresa aberta pouco antes de vencer.
            Não são indícios de fraude; cada um mostra a regra, a evidência e a fonte.
          </p>
          {signals.length === 0 ? (
            <p className="muted">Nenhum sinal na publicação atual.</p>
          ) : (
            <ol className="records">
              {signals.map((s, i) => (
                <li key={s.signal_id}>
                  <article className="record">
                    <div className="stack" style={{ gap: 0 }}>
                      <h3>
                        <Link href={`/contratacoes/${s.procurement_id ?? ""}`}>
                          {s.object_description ?? s.supplier_name ?? "Ver registro"}
                        </Link>
                      </h3>
                      <p>{s.explanation}</p>
                      <p className="meta">
                        {s.supplier_name ? `${s.supplier_name} — ` : ""}
                        {s.buyer_entity_name ?? ""}
                        {s.uf ? `/${s.uf}` : ""}
                      </p>
                    </div>
                    <SignalStamp type={s.signal_type} severity={s.severity} land={i === 0} />
                  </article>
                </li>
              ))}
            </ol>
          )}
          <p>
            <Link href="/sinais">Todos os sinais</Link>
          </p>
        </div>
      </section>

      <section className="section" aria-labelledby="modalidades">
        <h2 id="modalidades">Como se compra</h2>
        <Bars
          label="Contratações por modalidade"
          rows={overview.by_modality.map((m) => ({
            name: m.modality_name ?? "Não informada",
            value: m.procurements,
          }))}
        />
      </section>

      <section className="section" aria-labelledby="ufs">
        <h2 id="ufs">Onde se compra</h2>
        <Bars
          label="Contratações por UF"
          rows={overview.by_uf.slice(0, 12).map((u) => ({ name: u.uf, value: u.procurements }))}
        />
      </section>

      <section className="section" aria-labelledby="fonte">
        <h2 id="fonte">De onde vem</h2>
        <div className="stack">
          <p>
            Publicação {status.gold_run_id}, gerada em {formatDate(status.published_at)} a partir
            da Silver {status.silver_run_id}.{" "}
            {status.semantic_search
              ? `A busca por significado usa o modelo ${status.embedding_model}, rodando localmente.`
              : "A busca por significado não está ativa nesta publicação."}
          </p>
          <p>
            <Link href="/metodologia">Veja o caminho completo, da API oficial até esta página</Link>
          </p>
        </div>
      </section>
    </div>
  );
}
