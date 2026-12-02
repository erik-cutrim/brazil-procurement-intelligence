import type { Metadata } from "next";
import { notFound } from "next/navigation";

import { ProcurementList } from "@/components/ProcurementList";
import { SignalStamp } from "@/components/SignalStamp";
import { apiOrNull, type SupplierDetail } from "@/lib/api";
import { formatter } from "@/lib/format";
import { COMMON, type Locale } from "@/lib/i18n";
import { getLocale } from "@/lib/locale";
import { explainSignal } from "@/lib/signals";

export const dynamic = "force-dynamic";

const load = (id: string) => apiOrNull<SupplierDetail>(`/suppliers/${id}`);
const text = (v: unknown) => (v == null || v === "" ? "—" : String(v));

const COPY = {
  "pt-BR": {
    fallbackTitle: "Fornecedor",
    totals: (awards: string, procurements: string, buyers: string, total: string) =>
      `${awards} adjudicações em ${procurements} contratações de ${buyers} unidades compradoras, somando ${total}.`,
    registry: "Cadastro CNPJ",
    status: "Situação",
    since: "desde",
    activityStart: "Início das atividades",
    mainActivity: "Atividade principal",
    legalNature: "Natureza jurídica",
    size: "Porte",
    capital: "Capital social",
    location: "Localização",
    source: "Fonte",
    sourceText: (release: string) => `Receita Federal, dados abertos do CNPJ, release ${release}`,
    notInRegistry: "Este CNPJ não foi encontrado no release do cadastro usado nesta publicação.",
    yes: "Sim",
    no: "Não",
    signals: "Sinais para revisão",
    won: "Contratações vencidas",
  },
  en: {
    fallbackTitle: "Supplier",
    totals: (awards: string, procurements: string, buyers: string, total: string) =>
      `${awards} awards in ${procurements} procurements of ${buyers} buying units, adding up to ${total}.`,
    registry: "CNPJ register",
    status: "Status",
    since: "since",
    activityStart: "Activity start",
    mainActivity: "Main activity",
    legalNature: "Legal nature",
    size: "Size",
    capital: "Share capital",
    location: "Location",
    source: "Source",
    sourceText: (release: string) => `Receita Federal, CNPJ open data, release ${release}`,
    notInRegistry: "This CNPJ was not found in the register release used by this publication.",
    yes: "Yes",
    no: "No",
    signals: "Review signals",
    won: "Procurements won",
  },
} satisfies Record<Locale, unknown>;

export async function generateMetadata({
  params,
}: PageProps<"/fornecedores/[id]">): Promise<Metadata> {
  const [detail, locale] = await Promise.all([load((await params).id), getLocale()]);
  return { title: String(detail?.supplier.name ?? COPY[locale].fallbackTitle) };
}

export default async function SupplierPage({ params }: PageProps<"/fornecedores/[id]">) {
  const [detail, locale] = await Promise.all([load((await params).id), getLocale()]);
  if (!detail) notFound();
  const f = formatter(locale);
  const t = COPY[locale];
  const yesNo = (v: unknown) => (v == null ? "—" : v ? t.yes : t.no);
  const s = detail.supplier;
  const totals = detail.totals;
  return (
    <article className="stack-lg">
      <header className="stack">
        <p className="protocol">CNPJ {f.cnpj(String(s.cnpj))}</p>
        <h1 lang="pt-BR">{text(s.name)}</h1>
        <p className="meta" style={{ fontSize: "var(--step-0)" }}>
          {t.totals(
            f.number(Number(totals.awards ?? 0)),
            f.number(Number(totals.procurements ?? 0)),
            f.number(Number(totals.buyers ?? 0)),
            f.money(totals.awarded_total as number | null),
          )}
        </p>
        {locale === "en" && <p className="meta">{COMMON.en.sourceLanguage}</p>}
      </header>

      <section className="section" aria-labelledby="cadastro">
        <h2 id="cadastro">{t.registry}</h2>
        {s.in_registry ? (
          <dl className="fields">
            <dt>{t.status}</dt>
            <dd>
              <span lang="pt-BR">{text(s.registration_status)}</span> {t.since}{" "}
              {f.date(s.registration_status_date as string)}
              {s.registration_status_reason ? ` (${s.registration_status_reason})` : ""}
            </dd>
            <dt>{t.activityStart}</dt>
            <dd>{f.date(s.activity_start_date as string)}</dd>
            <dt>{t.mainActivity}</dt>
            <dd>
              <span lang="pt-BR">{text(s.main_cnae_description)}</span>{" "}
              <span className="meta">CNAE {text(s.main_cnae_code)}</span>
            </dd>
            <dt>{t.legalNature}</dt>
            <dd lang="pt-BR">{text(s.legal_nature_name)}</dd>
            <dt>{t.size}</dt>
            <dd lang="pt-BR">{text(s.company_size)}</dd>
            <dt>{t.capital}</dt>
            <dd>{f.money(s.share_capital as number | null)}</dd>
            <dt>Simples / MEI</dt>
            <dd>
              {yesNo(s.simples_opt_in)} / {yesNo(s.mei_opt_in)}
            </dd>
            <dt>{t.location}</dt>
            <dd>
              {text(s.municipality_name)}/{text(s.uf)}
            </dd>
            <dt>{t.source}</dt>
            <dd>{t.sourceText(text(s.registry_release))}</dd>
          </dl>
        ) : (
          <p className="muted">{t.notInRegistry}</p>
        )}
      </section>

      {detail.signals.length > 0 && (
        <section className="section" aria-labelledby="sinais">
          <h2 id="sinais">{t.signals}</h2>
          <ol className="records">
            {detail.signals.map((sig) => (
              <li key={sig.signal_id} className="record">
                <p>{explainSignal(sig, f)}</p>
                <SignalStamp type={sig.signal_type} severity={sig.severity} f={f} />
              </li>
            ))}
          </ol>
        </section>
      )}

      <section className="section" aria-labelledby="contratacoes">
        <h2 id="contratacoes">{t.won}</h2>
        <ProcurementList items={detail.recent_procurements} f={f} />
      </section>
    </article>
  );
}
