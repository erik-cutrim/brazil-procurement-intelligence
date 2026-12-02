import Link from "next/link";

import { SignalStamp } from "@/components/SignalStamp";
import type { ProcurementSummary } from "@/lib/api";
import type { Formatter } from "@/lib/format";

const COPY = {
  "pt-BR": {
    noObject: "Contratação sem objeto informado",
    noBuyer: "Órgão não informado",
    noModality: "modalidade não informada",
    published: "publicada em",
    awarded: "homologado",
    estimated: "estimado",
  },
  en: {
    noObject: "Procurement with no object informed",
    noBuyer: "Buyer not informed",
    noModality: "procedure not informed",
    published: "published on",
    awarded: "awarded",
    estimated: "estimated",
  },
};

export function ProcurementList({
  items,
  f,
  extra,
}: {
  items: ProcurementSummary[];
  f: Formatter;
  extra?: (p: ProcurementSummary) => React.ReactNode;
}) {
  const t = COPY[f.locale];
  return (
    <ol className="records">
      {items.map((p) => {
        const value = p.awarded_total_value ?? p.estimated_total_value;
        return (
          <li key={p.procurement_id}>
            <article className="record">
              <div className="stack" style={{ gap: 0 }}>
                <h3>
                  <Link href={`/contratacoes/${p.procurement_id}`}>
                    {p.object_description ?? t.noObject}
                  </Link>
                </h3>
                <p className="meta">
                  {p.buyer_entity_name ?? t.noBuyer}
                  {p.uf ? `, ${p.municipality_name ? `${p.municipality_name}/` : ""}${p.uf}` : ""}
                  {" — "}
                  {p.modality_name ?? t.noModality}, {t.published} {f.date(p.publication_date)}
                </p>
                {extra?.(p)}
              </div>
              <div className="stack record-aside">
                <p className="amount">
                  {p.awarded_total_value != null ? f.money(value) : f.estimate(value)}
                  <br />
                  <span className="meta">{p.awarded_total_value != null ? t.awarded : t.estimated}</span>
                </p>
                {p.max_signal_severity && (
                  <SignalStamp
                    type={p.signals_count > 1 ? "multiple" : "review"}
                    severity={p.max_signal_severity}
                    f={f}
                  />
                )}
              </div>
            </article>
          </li>
        );
      })}
    </ol>
  );
}
