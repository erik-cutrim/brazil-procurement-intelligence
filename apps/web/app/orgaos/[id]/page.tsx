import type { Metadata } from "next";
import Link from "next/link";
import { notFound } from "next/navigation";

import { ProcurementList } from "@/components/ProcurementList";
import { apiOrNull, type BuyerDetail } from "@/lib/api";
import { formatter } from "@/lib/format";
import { COMMON, type Locale } from "@/lib/i18n";
import { getLocale } from "@/lib/locale";

export const dynamic = "force-dynamic";

const load = (id: string) => apiOrNull<BuyerDetail>(`/buyers/${id}`);
const text = (v: unknown) => (v == null || v === "" ? "—" : String(v));

const COPY = {
  "pt-BR": {
    fallbackTitle: "Órgão",
    unit: "Unidade",
    unitCode: (code: string) => `, unidade ${code}`,
    sphere: (v: string) => `, esfera ${v.toLowerCase()}`,
    power: (v: string) => `, poder ${v.toLowerCase()}`,
    totals: (n: string, estimated: string, awarded: string) =>
      `${n} contratações publicadas, somando ${estimated} estimados e ${awarded} homologados.`,
    suppliers: "Principais fornecedores",
    noSuppliers: "Nenhum resultado com fornecedor identificado.",
    supplier: "Fornecedor",
    awards: "Adjudicações",
    awarded: "Valor adjudicado",
    recent: "Contratações recentes",
  },
  en: {
    fallbackTitle: "Buyer",
    unit: "Unit",
    unitCode: (code: string) => `, unit ${code}`,
    sphere: (v: string) => `, ${v.toLowerCase()} sphere`,
    power: (v: string) => `, ${v.toLowerCase()} branch`,
    totals: (n: string, estimated: string, awarded: string) =>
      `${n} published procurements, adding up to ${estimated} estimated and ${awarded} awarded.`,
    suppliers: "Main suppliers",
    noSuppliers: "No result with an identified supplier.",
    supplier: "Supplier",
    awards: "Awards",
    awarded: "Amount awarded",
    recent: "Recent procurements",
  },
} satisfies Record<Locale, unknown>;

export async function generateMetadata({ params }: PageProps<"/orgaos/[id]">): Promise<Metadata> {
  const [detail, locale] = await Promise.all([load((await params).id), getLocale()]);
  return { title: String(detail?.buyer.unit_name ?? detail?.buyer.entity_name ?? COPY[locale].fallbackTitle) };
}

export default async function BuyerPage({ params }: PageProps<"/orgaos/[id]">) {
  const [detail, locale] = await Promise.all([load((await params).id), getLocale()]);
  if (!detail) notFound();
  const f = formatter(locale);
  const t = COPY[locale];
  const b = detail.buyer;
  const totals = detail.totals;
  return (
    <article className="stack-lg">
      <header className="stack">
        <p className="protocol">
          {b.entity_cnpj ? `CNPJ ${f.cnpj(String(b.entity_cnpj))}` : t.unit}
          {b.unit_code ? t.unitCode(String(b.unit_code)) : ""}
        </p>
        <h1 lang="pt-BR">{text(b.entity_name)}</h1>
        <p className="meta" style={{ fontSize: "var(--step-0)" }}>
          <span lang="pt-BR">
            {text(b.unit_name)} — {text(b.municipality_name)}/{text(b.uf)}
          </span>
          {b.sphere_name ? t.sphere(String(b.sphere_name)) : ""}
          {b.power_name ? t.power(String(b.power_name)) : ""}
        </p>
        <p>
          {t.totals(
            f.number(Number(totals.procurements ?? 0)),
            f.money(totals.estimated_total as number | null),
            f.money(totals.awarded_total as number | null),
          )}
        </p>
        {locale === "en" && <p className="meta">{COMMON.en.sourceLanguage}</p>}
      </header>

      <section className="section" aria-labelledby="fornecedores">
        <h2 id="fornecedores">{t.suppliers}</h2>
        {detail.top_suppliers.length === 0 ? (
          <p className="muted">{t.noSuppliers}</p>
        ) : (
          <div className="table-scroll">
            <table>
              <thead>
                <tr>
                  <th scope="col">{t.supplier}</th>
                  <th scope="col" className="num">
                    {t.awards}
                  </th>
                  <th scope="col" className="num">
                    {t.awarded}
                  </th>
                </tr>
              </thead>
              <tbody>
                {detail.top_suppliers.map((s) => (
                  <tr key={String(s.supplier_id)}>
                    <td>
                      <Link href={`/fornecedores/${s.supplier_id}`} lang="pt-BR">
                        {text(s.name)}
                      </Link>
                      <br />
                      <span className="meta">{f.cnpj(String(s.cnpj))}</span>
                    </td>
                    <td className="num">{f.number(Number(s.awards))}</td>
                    <td className="num">{f.money(s.awarded_total as number | null)}</td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        )}
      </section>

      <section className="section" aria-labelledby="recentes">
        <h2 id="recentes">{t.recent}</h2>
        <ProcurementList items={detail.recent_procurements} f={f} />
      </section>
    </article>
  );
}
