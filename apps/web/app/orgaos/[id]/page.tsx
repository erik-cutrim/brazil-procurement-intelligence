import type { Metadata } from "next";
import Link from "next/link";
import { notFound } from "next/navigation";

import { ProcurementList } from "@/components/ProcurementList";
import { apiOrNull, type BuyerDetail } from "@/lib/api";
import { formatCnpj, formatMoney, formatNumber } from "@/lib/format";

export const dynamic = "force-dynamic";

const load = (id: string) => apiOrNull<BuyerDetail>(`/buyers/${id}`);
const text = (v: unknown) => (v == null || v === "" ? "—" : String(v));

export async function generateMetadata({ params }: PageProps<"/orgaos/[id]">): Promise<Metadata> {
  const detail = await load((await params).id);
  return { title: String(detail?.buyer.unit_name ?? detail?.buyer.entity_name ?? "Órgão") };
}

export default async function BuyerPage({ params }: PageProps<"/orgaos/[id]">) {
  const detail = await load((await params).id);
  if (!detail) notFound();
  const b = detail.buyer;
  const t = detail.totals;
  return (
    <article className="stack-lg">
      <header className="stack">
        <p className="protocol">
          {b.entity_cnpj ? `CNPJ ${formatCnpj(String(b.entity_cnpj))}` : "Unidade"}
          {b.unit_code ? `, unidade ${b.unit_code}` : ""}
        </p>
        <h1>{text(b.entity_name)}</h1>
        <p className="meta" style={{ fontSize: "var(--step-0)" }}>
          {text(b.unit_name)} — {text(b.municipality_name)}/{text(b.uf)}
          {b.sphere_name ? `, esfera ${String(b.sphere_name).toLowerCase()}` : ""}
          {b.power_name ? `, poder ${String(b.power_name).toLowerCase()}` : ""}
        </p>
        <p>
          {formatNumber(Number(t.procurements ?? 0))} contratações publicadas, somando{" "}
          {formatMoney(t.estimated_total as number | null)} estimados e{" "}
          {formatMoney(t.awarded_total as number | null)} homologados.
        </p>
      </header>

      <section className="section" aria-labelledby="fornecedores">
        <h2 id="fornecedores">Principais fornecedores</h2>
        {detail.top_suppliers.length === 0 ? (
          <p className="muted">Nenhum resultado com fornecedor identificado.</p>
        ) : (
          <div className="table-scroll">
            <table>
              <thead>
                <tr>
                  <th scope="col">Fornecedor</th>
                  <th scope="col" className="num">
                    Adjudicações
                  </th>
                  <th scope="col" className="num">
                    Valor adjudicado
                  </th>
                </tr>
              </thead>
              <tbody>
                {detail.top_suppliers.map((s) => (
                  <tr key={String(s.supplier_id)}>
                    <td>
                      <Link href={`/fornecedores/${s.supplier_id}`}>{text(s.name)}</Link>
                      <br />
                      <span className="meta">{formatCnpj(String(s.cnpj))}</span>
                    </td>
                    <td className="num">{formatNumber(Number(s.awards))}</td>
                    <td className="num">{formatMoney(s.awarded_total as number | null)}</td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        )}
      </section>

      <section className="section" aria-labelledby="recentes">
        <h2 id="recentes">Contratações recentes</h2>
        <ProcurementList items={detail.recent_procurements} />
      </section>
    </article>
  );
}
