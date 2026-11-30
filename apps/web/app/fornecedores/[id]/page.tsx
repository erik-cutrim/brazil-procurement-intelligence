import type { Metadata } from "next";
import { notFound } from "next/navigation";

import { ProcurementList } from "@/components/ProcurementList";
import { SignalStamp } from "@/components/SignalStamp";
import { apiOrNull, type SupplierDetail } from "@/lib/api";
import { formatCnpj, formatDate, formatMoney, formatNumber } from "@/lib/format";

export const dynamic = "force-dynamic";

const load = (id: string) => apiOrNull<SupplierDetail>(`/suppliers/${id}`);
const text = (v: unknown) => (v == null || v === "" ? "—" : String(v));
const yesNo = (v: unknown) => (v == null ? "—" : v ? "Sim" : "Não");

export async function generateMetadata({
  params,
}: PageProps<"/fornecedores/[id]">): Promise<Metadata> {
  const detail = await load((await params).id);
  return { title: String(detail?.supplier.name ?? "Fornecedor") };
}

export default async function SupplierPage({ params }: PageProps<"/fornecedores/[id]">) {
  const detail = await load((await params).id);
  if (!detail) notFound();
  const s = detail.supplier;
  const t = detail.totals;
  return (
    <article className="stack-lg">
      <header className="stack">
        <p className="protocol">CNPJ {formatCnpj(String(s.cnpj))}</p>
        <h1>{text(s.name)}</h1>
        <p className="meta" style={{ fontSize: "var(--step-0)" }}>
          {formatNumber(Number(t.awards ?? 0))} adjudicações em{" "}
          {formatNumber(Number(t.procurements ?? 0))} contratações de{" "}
          {formatNumber(Number(t.buyers ?? 0))} unidades compradoras, somando{" "}
          {formatMoney(t.awarded_total as number | null)}.
        </p>
      </header>

      <section className="section" aria-labelledby="cadastro">
        <h2 id="cadastro">Cadastro CNPJ</h2>
        {s.in_registry ? (
          <dl className="fields">
            <dt>Situação</dt>
            <dd>
              {text(s.registration_status)} desde {formatDate(s.registration_status_date as string)}
              {s.registration_status_reason ? ` (${s.registration_status_reason})` : ""}
            </dd>
            <dt>Início das atividades</dt>
            <dd>{formatDate(s.activity_start_date as string)}</dd>
            <dt>Atividade principal</dt>
            <dd>
              {text(s.main_cnae_description)} <span className="meta">CNAE {text(s.main_cnae_code)}</span>
            </dd>
            <dt>Natureza jurídica</dt>
            <dd>{text(s.legal_nature_name)}</dd>
            <dt>Porte</dt>
            <dd>{text(s.company_size)}</dd>
            <dt>Capital social</dt>
            <dd>{formatMoney(s.share_capital as number | null)}</dd>
            <dt>Simples / MEI</dt>
            <dd>
              {yesNo(s.simples_opt_in)} / {yesNo(s.mei_opt_in)}
            </dd>
            <dt>Localização</dt>
            <dd>
              {text(s.municipality_name)}/{text(s.uf)}
            </dd>
            <dt>Fonte</dt>
            <dd>Receita Federal, dados abertos do CNPJ, release {text(s.registry_release)}</dd>
          </dl>
        ) : (
          <p className="muted">
            Este CNPJ não foi encontrado no release do cadastro usado nesta publicação.
          </p>
        )}
      </section>

      {detail.signals.length > 0 && (
        <section className="section" aria-labelledby="sinais">
          <h2 id="sinais">Sinais para revisão</h2>
          <ol className="records">
            {detail.signals.map((sig) => (
              <li key={sig.signal_id} className="record">
                <p>{sig.explanation}</p>
                <SignalStamp type={sig.signal_type} severity={sig.severity} />
              </li>
            ))}
          </ol>
        </section>
      )}

      <section className="section" aria-labelledby="contratacoes">
        <h2 id="contratacoes">Contratações vencidas</h2>
        <ProcurementList items={detail.recent_procurements} />
      </section>
    </article>
  );
}
