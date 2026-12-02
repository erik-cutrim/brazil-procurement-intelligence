import Link from "next/link";

import { SignalStamp } from "@/components/SignalStamp";
import type { ProcurementSummary } from "@/lib/api";
import { formatDate, formatEstimate, formatMoney } from "@/lib/format";

export function ProcurementList({
  items,
  extra,
}: {
  items: ProcurementSummary[];
  extra?: (p: ProcurementSummary) => React.ReactNode;
}) {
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
                    {p.object_description ?? "Contratação sem objeto informado"}
                  </Link>
                </h3>
                <p className="meta">
                  {p.buyer_entity_name ?? "Órgão não informado"}
                  {p.uf ? `, ${p.municipality_name ? `${p.municipality_name}/` : ""}${p.uf}` : ""}
                  {" — "}
                  {p.modality_name ?? "modalidade não informada"}, publicada em{" "}
                  {formatDate(p.publication_date)}
                </p>
                {extra?.(p)}
              </div>
              <div className="stack" style={{ textAlign: "right" }}>
                <p className="amount">
                  {p.awarded_total_value != null ? formatMoney(value) : formatEstimate(value)}
                  <br />
                  <span className="meta">
                    {p.awarded_total_value != null ? "homologado" : "estimado"}
                  </span>
                </p>
                {p.max_signal_severity && (
                  <SignalStamp
                    type={p.signals_count > 1 ? "multiple" : "review"}
                    severity={p.max_signal_severity}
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
