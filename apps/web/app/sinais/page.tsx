import type { Metadata } from "next";
import Link from "next/link";

import { SignalStamp } from "@/components/SignalStamp";
import { Unavailable } from "@/components/Unavailable";
import { api, type Signal } from "@/lib/api";
import { SIGNAL_LABELS } from "@/lib/format";

export const dynamic = "force-dynamic";
export const metadata: Metadata = { title: "Sinais para revisão" };

const TYPES = [
  "price_outlier",
  "inactive_supplier",
  "new_company",
  "contract_over_award",
  "supplier_concentration",
];

export default async function SignalsPage({ searchParams }: PageProps<"/sinais">) {
  const raw = await searchParams;
  const type = typeof raw.tipo === "string" && TYPES.includes(raw.tipo) ? raw.tipo : undefined;
  let signals: Signal[];
  try {
    signals = await api<Signal[]>("/signals", { type, limit: "60" });
  } catch {
    return <Unavailable what="A lista de sinais" />;
  }
  return (
    <div className="stack-lg">
      <header className="stack">
        <h1>Sinais para revisão</h1>
        <p>
          Padrões calculados com regras públicas sobre os dados oficiais, ordenados pela
          gravidade. Um sinal pede um segundo olhar, não aponta irregularidade; quase todos têm
          explicações legítimas. <Link href="/metodologia#sinais">Veja cada regra</Link>.
        </p>
        <nav aria-label="Filtrar por tipo" className="filters">
          <Link href="/sinais" aria-current={type ? undefined : "page"}>
            Todos
          </Link>
          {TYPES.map((t) => (
            <Link key={t} href={`/sinais?tipo=${t}`} aria-current={type === t ? "page" : undefined}>
              {SIGNAL_LABELS[t]}
            </Link>
          ))}
        </nav>
      </header>
      {signals.length === 0 ? (
        <p className="muted">Nenhum sinal deste tipo na publicação atual.</p>
      ) : (
        <ol className="records">
          {signals.map((s) => (
            <li key={s.signal_id}>
              <article className="record">
                <div className="stack" style={{ gap: 0 }}>
                  <h3>
                    {s.procurement_id ? (
                      <Link href={`/contratacoes/${s.procurement_id}`}>
                        {s.object_description ?? "Contratação"}
                      </Link>
                    ) : s.supplier_id ? (
                      <Link href={`/fornecedores/${s.supplier_id}`}>{s.supplier_name}</Link>
                    ) : (
                      "Registro"
                    )}
                  </h3>
                  <p>{s.explanation}</p>
                  <p className="meta">
                    {s.supplier_name ?? ""}
                    {s.buyer_entity_name ? ` — ${s.buyer_entity_name}` : ""}
                    {s.uf ? `/${s.uf}` : ""}
                  </p>
                </div>
                <SignalStamp type={s.signal_type} severity={s.severity} />
              </article>
            </li>
          ))}
        </ol>
      )}
    </div>
  );
}
