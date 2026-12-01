import type { Metadata } from "next";
import Link from "next/link";
import { notFound } from "next/navigation";

import { Provenance } from "@/components/Provenance";
import { SignalStamp } from "@/components/SignalStamp";
import { apiOrNull, type Award, type ProcurementDetail } from "@/lib/api";
import {
  SOURCE_LABELS,
  formatCnpj,
  formatDate,
  formatDecimal,
  formatEstimate,
  formatMoney,
} from "@/lib/format";

export const dynamic = "force-dynamic";

async function load(id: string) {
  return apiOrNull<ProcurementDetail>(`/procurements/${id}`);
}

export async function generateMetadata({
  params,
}: PageProps<"/contratacoes/[id]">): Promise<Metadata> {
  const detail = await load((await params).id);
  return { title: String(detail?.procurement.object_description ?? "Contratação") };
}

// The same minimum as the price signal (transform/gold/dbt_project.yml).
const MIN_COMPARABLES = 5;
const text = (v: unknown) => (v == null || v === "" ? "—" : String(v));
const num = (v: unknown) => (typeof v === "number" ? v : null);

function PricePosition({ award }: { award: Award }) {
  if (award.ratio_to_median == null || award.comparables == null) {
    return <span className="muted">sem compras comparáveis</span>;
  }
  if (award.comparables < MIN_COMPARABLES) {
    // Below the signal rule's minimum a ratio would suggest more than the data supports.
    return (
      <span className="muted">
        só {award.comparables} compras comparáveis (mínimo {MIN_COMPARABLES})
      </span>
    );
  }
  return (
    <span>
      {formatDecimal(award.ratio_to_median)}× a mediana
      <br />
      <span className="meta">
        de {award.comparables} compras na mesma unidade ({formatMoney(award.median_unit_price)})
      </span>
    </span>
  );
}

export default async function ProcurementPage({ params }: PageProps<"/contratacoes/[id]">) {
  const detail = await load((await params).id);
  if (!detail) notFound();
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
          {p.portal_url && <a href={String(p.portal_url)}>Abrir no portal do PNCP</a>}
          <a href={String(p.source_api_url)}>Ver o registro na API de origem</a>
        </p>
      </header>

      {detail.signals.length > 0 && (
        <section className="section" aria-labelledby="sinais">
          <h2 id="sinais">Sinais para revisão</h2>
          <div className="stack">
            <ol className="records">
              {detail.signals.map((s, i) => (
                <li key={s.signal_id}>
                  <div className="record">
                    <p>{s.explanation}</p>
                    <SignalStamp type={s.signal_type} severity={s.severity} land={i === 0} />
                  </div>
                </li>
              ))}
            </ol>
            <p className="note">
              Um sinal indica um padrão que merece revisão, calculado com regra pública a partir
              dos dados oficiais. Não é indício de fraude: há explicações legítimas para quase
              todos eles. <Link href="/metodologia#sinais">Como cada sinal é calculado</Link>.
            </p>
          </div>
        </section>
      )}

      <section className="section" aria-labelledby="dados">
        <h2 id="dados">Dados da contratação</h2>
        <dl className="fields">
          <dt>Modalidade</dt>
          <dd>{text(p.modality_name)}</dd>
          <dt>Situação</dt>
          <dd>{text(p.status)}</dd>
          <dt>Modo de disputa</dt>
          <dd>{text(p.dispute_mode_name)}</dd>
          <dt>Amparo legal</dt>
          <dd>{text(p.legal_basis_name)}</dd>
          <dt>Registro de preços</dt>
          <dd>{p.is_price_registration == null ? "—" : p.is_price_registration ? "Sim" : "Não"}</dd>
          <dt>Valor estimado</dt>
          <dd>{formatEstimate(num(p.estimated_total_value))}</dd>
          <dt>Valor homologado</dt>
          <dd>{formatMoney(num(p.awarded_total_value))}</dd>
          <dt>Publicação</dt>
          <dd>{formatDate(p.publication_date as string | null)}</dd>
          <dt>Propostas</dt>
          <dd>
            de {formatDate(p.opening_at as string | null)} a {formatDate(p.closing_at as string | null)}
          </dd>
          <dt>Processo</dt>
          <dd>{text(p.process_number)}</dd>
          <dt>Fontes</dt>
          <dd>
            {SOURCE_LABELS[String(p.source_system)] ?? text(p.source_system)}
            {num(p.source_count) && num(p.source_count)! > 1 ? " e Compras.gov.br" : ""}
          </dd>
        </dl>
        {p.additional_info ? (
          <>
            <h3 style={{ gridColumn: "1" }} className="muted">
              Informação complementar
            </h3>
            <p>{text(p.additional_info)}</p>
          </>
        ) : null}
      </section>

      <section className="section" aria-labelledby="itens">
        <h2 id="itens">Itens e resultados</h2>
        {detail.items.length === 0 ? (
          <p className="muted">A fonte não publicou itens para esta contratação.</p>
        ) : (
          <div className="table-scroll">
            <table>
              <caption className="skip">Itens, vencedores e posição de preço</caption>
              <thead>
                <tr>
                  <th scope="col">Item</th>
                  <th scope="col" className="num">
                    Quantidade
                  </th>
                  <th scope="col" className="num">
                    Unitário estimado
                  </th>
                  <th scope="col">Vencedor</th>
                  <th scope="col" className="num">
                    Unitário homologado
                  </th>
                  <th scope="col">Preço comparado</th>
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
                                Catálogo {item.catalog_code}
                                {item.catalog_description ? ` — ${item.catalog_description}` : ""}
                              </span>
                            </>
                          )}
                        </td>
                      )}
                      {i === 0 && (
                        <td rowSpan={rows.length} className="num">
                          {formatDecimal(item.quantity)} {item.unit_raw ?? ""}
                        </td>
                      )}
                      {i === 0 && (
                        <td rowSpan={rows.length} className="num">
                          {formatMoney(item.estimated_unit_price)}
                        </td>
                      )}
                      <td>
                        {award == null ? (
                          <span className="muted">sem resultado publicado</span>
                        ) : award.supplier_id ? (
                          <Link href={`/fornecedores/${award.supplier_id}`}>
                            {award.supplier_name ?? formatCnpj(award.supplier_cnpj)}
                          </Link>
                        ) : (
                          <span className="muted">
                            {award.supplier_type === "PF" ? "pessoa física (não exibida)" : "não identificado"}
                          </span>
                        )}
                      </td>
                      <td className="num">{formatMoney(award?.awarded_unit_price)}</td>
                      <td>{award ? <PricePosition award={award} /> : null}</td>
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
          <h2 id="contratos">Contratos</h2>
          <ol className="records">
            {detail.contracts.map((c) => (
              <li key={c.contract_id} className="record">
                <div>
                  <p>
                    {c.contract_type_name ?? "Contrato"} {c.contract_number ?? ""} —{" "}
                    {c.supplier_id ? (
                      <Link href={`/fornecedores/${c.supplier_id}`}>{c.supplier_name}</Link>
                    ) : (
                      "fornecedor não identificado"
                    )}
                  </p>
                  <p className="meta">
                    Assinado em {formatDate(c.signed_at)}, vigência de {formatDate(c.start_date)} a{" "}
                    {formatDate(c.end_date)}
                  </p>
                </div>
                <p className="amount">{formatMoney(c.global_value)}</p>
              </li>
            ))}
          </ol>
        </section>
      )}

      <section className="section" aria-labelledby="origem">
        <h2 id="origem">Origem dos dados</h2>
        <div className="stack">
          <p>
            Cada linha desta página vem de registros publicados pelas fontes oficiais, guardados
            como chegaram. Quando PNCP e Compras.gov.br descrevem a mesma contratação, os dois
            registros aparecem aqui e o PNCP prevalece.
          </p>
          <Provenance rows={detail.provenance} />
        </div>
      </section>
    </article>
  );
}
