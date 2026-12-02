import type { Provenance as Row } from "@/lib/api";
import type { Formatter } from "@/lib/format";
import type { Locale } from "@/lib/i18n";

const COPY = {
  "pt-BR": {
    entities: { procurement: "Contratação", procurement_item: "Item", award_result: "Resultado", contract: "Contrato" } as Record<string, string>,
    summary: (n: string) => `${n} registros de origem, cada um com o arquivo bruto e o seu SHA-256`,
    record: "Registro",
    source: "Fonte",
    key: "Chave na fonte",
    fetched: "Coletado em",
    sha: "SHA-256 do arquivo bruto",
    csv: "arquivo CSV",
  },
  en: {
    entities: { procurement: "Procurement", procurement_item: "Item", award_result: "Result", contract: "Contract" } as Record<string, string>,
    summary: (n: string) => `${n} source records, each with its raw file and SHA-256`,
    record: "Record",
    source: "Source",
    key: "Key at the source",
    fetched: "Fetched on",
    sha: "SHA-256 of the raw file",
    csv: "CSV file",
  },
} satisfies Record<Locale, unknown>;

export function Provenance({ rows, f }: { rows: Row[]; f: Formatter }) {
  const t = COPY[f.locale];
  return (
    <details>
      <summary>{t.summary(f.number(rows.length))}</summary>
      <div className="table-scroll" style={{ marginTop: "1rem" }}>
        <table>
          <thead>
            <tr>
              <th scope="col">{t.record}</th>
              <th scope="col">{t.source}</th>
              <th scope="col">{t.key}</th>
              <th scope="col">{t.fetched}</th>
              <th scope="col">{t.sha}</th>
            </tr>
          </thead>
          <tbody>
            {rows.map((r) => (
              <tr key={`${r.entity_type}-${r.source_system}-${r.source_key}-${r.raw_sha256}`}>
                <td>{t.entities[r.entity_type] ?? r.entity_type}</td>
                <td>
                  {f.source(r.source_system)}
                  <br />
                  <span className="meta">
                    {r.access_method === "csv" ? t.csv : r.endpoint_family_or_file}
                  </span>
                </td>
                <td className="hash">{r.source_key}</td>
                <td>{f.date(r.fetched_at)}</td>
                <td className="hash">{r.raw_sha256}</td>
              </tr>
            ))}
          </tbody>
        </table>
      </div>
    </details>
  );
}
