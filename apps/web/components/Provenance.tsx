import type { Provenance as Row } from "@/lib/api";
import { SOURCE_LABELS, formatDate } from "@/lib/format";

const ENTITY_LABELS: Record<string, string> = {
  procurement: "Contratação",
  procurement_item: "Item",
  award_result: "Resultado",
  contract: "Contrato",
};

export function Provenance({ rows }: { rows: Row[] }) {
  return (
    <details>
      <summary>
        {rows.length} registros de origem, cada um com o arquivo bruto e o seu SHA-256
      </summary>
      <div className="table-scroll" style={{ marginTop: "1rem" }}>
        <table>
          <thead>
            <tr>
              <th scope="col">Registro</th>
              <th scope="col">Fonte</th>
              <th scope="col">Chave na fonte</th>
              <th scope="col">Coletado em</th>
              <th scope="col">SHA-256 do arquivo bruto</th>
            </tr>
          </thead>
          <tbody>
            {rows.map((r) => (
              <tr key={`${r.entity_type}-${r.source_system}-${r.source_key}-${r.raw_sha256}`}>
                <td>{ENTITY_LABELS[r.entity_type] ?? r.entity_type}</td>
                <td>
                  {SOURCE_LABELS[r.source_system] ?? r.source_system}
                  <br />
                  <span className="meta">
                    {r.access_method === "csv" ? "arquivo CSV" : r.endpoint_family_or_file}
                  </span>
                </td>
                <td className="hash">{r.source_key}</td>
                <td>{formatDate(r.fetched_at)}</td>
                <td className="hash">{r.raw_sha256}</td>
              </tr>
            ))}
          </tbody>
        </table>
      </div>
    </details>
  );
}
