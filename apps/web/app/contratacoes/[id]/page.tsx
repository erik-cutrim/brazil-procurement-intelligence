import type { Metadata } from "next";
import Link from "next/link";
import { notFound } from "next/navigation";

import { Provenance } from "@/components/Provenance";
import { SignalStamp } from "@/components/SignalStamp";
import { apiOrNull, type Award, type ProcurementDetail } from "@/lib/api";
import { formatter, type Formatter } from "@/lib/format";
import { COMMON, type Locale } from "@/lib/i18n";
import { getLocale } from "@/lib/locale";
import { explainSignal } from "@/lib/signals";

export const dynamic = "force-dynamic";

const COPY = {
  "pt-BR": {
    fallbackTitle: "Contratação",
    noComparables: "sem compras comparáveis",
    fewComparables: (n: string, min: string) => `só ${n} compras comparáveis (mínimo ${min})`,
    timesMedian: "a mediana",
    sameUnit: (n: string, median: string) => `de ${n} compras na mesma unidade (${median})`,
    openPortal: "Abrir no portal do PNCP",
    openSource: "Ver o registro na API de origem",
    signals: "Sinais para revisão",
    signalNote:
      "Um sinal indica um padrão que merece revisão, calculado com regra pública a partir dos " +
      "dados oficiais. Não é indício de fraude: há explicações legítimas para quase todos eles.",
    signalMethod: "Como cada sinal é calculado",
    data: "Dados da contratação",
    modality: "Modalidade",
    status: "Situação",
    disputeMode: "Modo de disputa",
    legalBasis: "Amparo legal",
    priceRegistration: "Registro de preços",
    yes: "Sim",
    no: "Não",
    estimated: "Valor estimado",
    awarded: "Valor homologado",
    publication: "Publicação",
    proposals: "Propostas",
    proposalsRange: (from: string, to: string) => `de ${from} a ${to}`,
    proposalsFrom: (from: string) => `a partir de ${from}`,
    proposalsUntil: (to: string) => `até ${to}`,
    process: "Processo",
    sources: "Fontes",
    andCompras: " e Compras.gov.br",
    additionalInfo: "Informação complementar",
    items: "Itens e resultados",
    noItems: "A fonte não publicou itens para esta contratação.",
    itemsCaption: "Itens, vencedores e posição de preço",
    item: "Item",
    quantity: "Quantidade",
    estimatedUnit: "Unitário estimado",
    winner: "Vencedor",
    awardedUnit: "Unitário homologado",
    comparedPrice: "Preço comparado",
    catalogue: "Catálogo",
    noResult: "sem resultado publicado",
    naturalPerson: "pessoa física (não exibida)",
    unidentified: "não identificado",
    contracts: "Contratos",
    contract: "Contrato",
    unidentifiedSupplier: "fornecedor não identificado",
    contractDates: (signed: string, start: string, end: string) =>
      `Assinado em ${signed}, vigência de ${start} a ${end}`,
    origin: "Origem dos dados",
    originBody:
      "Cada linha desta página vem de registros publicados pelas fontes oficiais, guardados como " +
      "chegaram. Quando PNCP e Compras.gov.br descrevem a mesma contratação, os dois registros " +
      "aparecem aqui e o PNCP prevalece.",
  },
  en: {
    fallbackTitle: "Procurement",
    noComparables: "no comparable purchases",
    fewComparables: (n: string, min: string) => `only ${n} comparable purchases (minimum ${min})`,
    timesMedian: "the median",
    sameUnit: (n: string, median: string) => `of ${n} purchases in the same unit (${median})`,
    openPortal: "Open on the PNCP portal",
    openSource: "See the record in the source API",
    signals: "Review signals",
    signalNote:
      "A signal points to a pattern worth reviewing, computed with a public rule from the " +
      "official data. It is not evidence of fraud: almost every one has legitimate explanations.",
    signalMethod: "How each signal is computed",
    data: "Procurement details",
    modality: "Procedure",
    status: "Status",
    disputeMode: "Bidding mode",
    legalBasis: "Legal basis",
    priceRegistration: "Price registration",
    yes: "Yes",
    no: "No",
    estimated: "Estimated value",
    awarded: "Awarded value",
    publication: "Published",
    proposals: "Proposals",
    proposalsRange: (from: string, to: string) => `from ${from} to ${to}`,
    proposalsFrom: (from: string) => `from ${from}`,
    proposalsUntil: (to: string) => `until ${to}`,
    process: "Case number",
    sources: "Sources",
    andCompras: " and Compras.gov.br",
    additionalInfo: "Additional information",
    items: "Items and results",
    noItems: "The source published no items for this procurement.",
    itemsCaption: "Items, winners and price position",
    item: "Item",
    quantity: "Quantity",
    estimatedUnit: "Estimated unit price",
    winner: "Winner",
    awardedUnit: "Awarded unit price",
    comparedPrice: "Compared price",
    catalogue: "Catalogue",
    noResult: "no result published",
    naturalPerson: "natural person (not shown)",
    unidentified: "not identified",
    contracts: "Contracts",
    contract: "Contract",
    unidentifiedSupplier: "supplier not identified",
    contractDates: (signed: string, start: string, end: string) =>
      `Signed on ${signed}, in force from ${start} to ${end}`,
    origin: "Where the data comes from",
    originBody:
      "Every line on this page comes from records published by the official sources, kept as " +
      "they arrived. When PNCP and Compras.gov.br describe the same procurement, both records " +
      "appear here and PNCP takes precedence.",
  },
} satisfies Record<Locale, unknown>;

type Copy = (typeof COPY)[Locale];

async function load(id: string) {
  return apiOrNull<ProcurementDetail>(`/procurements/${id}`);
}

export async function generateMetadata({
  params,
}: PageProps<"/contratacoes/[id]">): Promise<Metadata> {
  const [detail, locale] = await Promise.all([load((await params).id), getLocale()]);
  return { title: String(detail?.procurement.object_description ?? COPY[locale].fallbackTitle) };
}

// The same minimum as the price signal (transform/gold/dbt_project.yml).
const MIN_COMPARABLES = 5;
const text = (v: unknown) => (v == null || v === "" ? "—" : String(v));
const num = (v: unknown) => (typeof v === "number" ? v : null);
const dateOrNull = (v: unknown) => (typeof v === "string" && v !== "" ? v : null);

function PricePosition({ award, f, t }: { award: Award; f: Formatter; t: Copy }) {
  if (award.ratio_to_median == null || award.comparables == null) {
    return <span className="muted">{t.noComparables}</span>;
  }
  if (award.comparables < MIN_COMPARABLES) {
    // Below the signal rule's minimum a ratio would suggest more than the data supports.
    return (
      <span className="muted">
        {t.fewComparables(f.number(award.comparables), f.number(MIN_COMPARABLES))}
      </span>
    );
  }
  return (
    <span>
      {f.decimal(award.ratio_to_median)}× {t.timesMedian}
      <br />
      <span className="meta">
        {t.sameUnit(f.number(award.comparables), f.money(award.median_unit_price))}
      </span>
    </span>
  );
}

function proposals(opening: string | null, closing: string | null, f: Formatter, t: Copy) {
  if (opening && closing) return t.proposalsRange(f.date(opening), f.date(closing));
  if (opening) return t.proposalsFrom(f.date(opening));
  if (closing) return t.proposalsUntil(f.date(closing));
  return f.notInformed;
}

export default async function ProcurementPage({ params }: PageProps<"/contratacoes/[id]">) {
  const [detail, locale] = await Promise.all([load((await params).id), getLocale()]);
  if (!detail) notFound();
  const f = formatter(locale);
  const t = COPY[locale];
  const p = detail.procurement;
  const awardsByItem = new Map<string, Award[]>();
  for (const award of detail.awards) {
    const key = award.item_id ?? "";
    awardsByItem.set(key, [...(awardsByItem.get(key) ?? []), award]);
  }

  return (
    <article className="stack-lg">
      <header className="stack">
        <p className="protocol">{text(p.pncp_control_number ?? p.canonical_key)}</p>
        <h1 style={{ maxWidth: "30ch" }}>{text(p.object_description)}</h1>
        <p className="meta" style={{ fontSize: "var(--step-0)" }}>
          {p.buyer_id ? (
            <Link href={`/orgaos/${p.buyer_id}`}>{text(p.buyer_entity_name)}</Link>
          ) : (
            text(p.buyer_entity_name)
          )}
          {p.buyer_unit_name ? `, ${p.buyer_unit_name}` : ""}
          {p.uf ? ` — ${p.municipality_name ? `${p.municipality_name}/` : ""}${p.uf}` : ""}
        </p>
        <p style={{ display: "flex", gap: "1.5rem", flexWrap: "wrap" }}>
          {p.portal_url && <a href={String(p.portal_url)}>{t.openPortal}</a>}
          <a href={String(p.source_api_url)}>{t.openSource}</a>
        </p>
        {locale === "en" && <p className="meta">{COMMON.en.sourceLanguage}</p>}
      </header>

      {detail.signals.length > 0 && (
        <section className="section" aria-labelledby="sinais">
          <h2 id="sinais">{t.signals}</h2>
          <div className="stack">
            <ol className="records">
              {detail.signals.map((s, i) => (
                <li key={s.signal_id}>
                  <div className="record">
                    <p>{explainSignal(s, f)}</p>
                    <SignalStamp type={s.signal_type} severity={s.severity} f={f} land={i === 0} />
                  </div>
                </li>
              ))}
            </ol>
            <p className="note">
              {t.signalNote} <Link href="/metodologia#sinais">{t.signalMethod}</Link>.
            </p>
          </div>
        </section>
      )}

      <section className="section" aria-labelledby="dados">
        <h2 id="dados">{t.data}</h2>
        <dl className="fields">
          <dt>{t.modality}</dt>
          <dd>{text(p.modality_name)}</dd>
          <dt>{t.status}</dt>
          <dd>{text(p.status)}</dd>
          <dt>{t.disputeMode}</dt>
          <dd>{text(p.dispute_mode_name)}</dd>
          <dt>{t.legalBasis}</dt>
          <dd>{text(p.legal_basis_name)}</dd>
          <dt>{t.priceRegistration}</dt>
          <dd>{p.is_price_registration == null ? "—" : p.is_price_registration ? t.yes : t.no}</dd>
          <dt>{t.estimated}</dt>
          <dd>{f.estimate(num(p.estimated_total_value))}</dd>
          <dt>{t.awarded}</dt>
          <dd>{f.money(num(p.awarded_total_value))}</dd>
          <dt>{t.publication}</dt>
          <dd>{f.date(dateOrNull(p.publication_date))}</dd>
          <dt>{t.proposals}</dt>
          <dd>{proposals(dateOrNull(p.opening_at), dateOrNull(p.closing_at), f, t)}</dd>
          <dt>{t.process}</dt>
          <dd>{text(p.process_number)}</dd>
          <dt>{t.sources}</dt>
          <dd>
            {p.source_system == null ? "—" : f.source(String(p.source_system))}
            {num(p.source_count) && num(p.source_count)! > 1 ? t.andCompras : ""}
          </dd>
        </dl>
        {p.additional_info ? (
          <>
            <h3 style={{ gridColumn: "1" }} className="muted">
              {t.additionalInfo}
            </h3>
            <p>{text(p.additional_info)}</p>
          </>
        ) : null}
      </section>

      <section className="section" aria-labelledby="itens">
        <h2 id="itens">{t.items}</h2>
        {detail.items.length === 0 ? (
          <p className="muted">{t.noItems}</p>
        ) : (
          <div className="table-scroll">
            <table>
              <caption className="skip">{t.itemsCaption}</caption>
              <thead>
                <tr>
                  <th scope="col">{t.item}</th>
                  <th scope="col" className="num">
                    {t.quantity}
                  </th>
                  <th scope="col" className="num">
                    {t.estimatedUnit}
                  </th>
                  <th scope="col">{t.winner}</th>
                  <th scope="col" className="num">
                    {t.awardedUnit}
                  </th>
                  <th scope="col">{t.comparedPrice}</th>
                </tr>
              </thead>
              <tbody>
                {detail.items.map((item) => {
                  const awards = awardsByItem.get(item.item_id) ?? [];
                  const rows = awards.length ? awards : [null];
                  return rows.map((award, i) => (
                    <tr key={`${item.item_id}-${award?.award_id ?? "none"}`}>
                      {i === 0 && (
                        <td rowSpan={rows.length}>
                          <strong>{item.source_item_number ?? "—"}.</strong> {text(item.description)}
                          {item.catalog_code && (
                            <>
                              <br />
                              <span className="meta">
                                {t.catalogue} {item.catalog_code}
                                {item.catalog_description ? ` — ${item.catalog_description}` : ""}
                              </span>
                            </>
                          )}
                        </td>
                      )}
                      {i === 0 && (
                        <td rowSpan={rows.length} className="num">
                          {f.decimal(item.quantity)} {item.unit_raw ?? ""}
                        </td>
                      )}
                      {i === 0 && (
                        <td rowSpan={rows.length} className="num">
                          {f.money(item.estimated_unit_price)}
                        </td>
                      )}
                      <td>
                        {award == null ? (
                          <span className="muted">{t.noResult}</span>
                        ) : award.supplier_id ? (
                          <Link href={`/fornecedores/${award.supplier_id}`}>
                            {award.supplier_name ?? f.cnpj(award.supplier_cnpj)}
                          </Link>
                        ) : (
                          <span className="muted">
                            {award.supplier_type === "PF" ? t.naturalPerson : t.unidentified}
                          </span>
                        )}
                      </td>
                      <td className="num">{f.money(award?.awarded_unit_price)}</td>
                      <td>{award ? <PricePosition award={award} f={f} t={t} /> : null}</td>
                    </tr>
                  ));
                })}
              </tbody>
            </table>
          </div>
        )}
      </section>

      {detail.contracts.length > 0 && (
        <section className="section" aria-labelledby="contratos">
          <h2 id="contratos">{t.contracts}</h2>
          <ol className="records">
            {detail.contracts.map((c) => (
              <li key={c.contract_id} className="record">
                <div>
                  <p>
                    {c.contract_type_name ?? t.contract} {c.contract_number ?? ""} —{" "}
                    {c.supplier_id ? (
                      <Link href={`/fornecedores/${c.supplier_id}`}>{c.supplier_name}</Link>
                    ) : (
                      t.unidentifiedSupplier
                    )}
                  </p>
                  <p className="meta">
                    {t.contractDates(f.date(c.signed_at), f.date(c.start_date), f.date(c.end_date))}
                  </p>
                </div>
                <p className="amount">{f.money(c.global_value)}</p>
              </li>
            ))}
          </ol>
        </section>
      )}

      <section className="section" aria-labelledby="origem">
        <h2 id="origem">{t.origin}</h2>
        <div className="stack">
          <p>{t.originBody}</p>
          <Provenance rows={detail.provenance} f={f} />
        </div>
      </section>
    </article>
  );
}
