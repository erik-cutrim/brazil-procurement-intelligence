import type { Metadata } from "next";
import Link from "next/link";

import { SignalStamp } from "@/components/SignalStamp";
import { Unavailable } from "@/components/Unavailable";
import { api, type Signal } from "@/lib/api";
import { formatter } from "@/lib/format";
import type { Locale } from "@/lib/i18n";
import { getLocale } from "@/lib/locale";
import { explainSignal } from "@/lib/signals";

export const dynamic = "force-dynamic";

const TYPES = [
  "price_outlier",
  "inactive_supplier",
  "new_company",
  "contract_over_award",
  "supplier_concentration",
];

const COPY = {
  "pt-BR": {
    title: "Sinais para revisão",
    unavailable: "A lista de sinais",
    intro:
      "Padrões calculados com regras públicas sobre os dados oficiais, ordenados pela gravidade. " +
      "Um sinal pede um segundo olhar, não aponta irregularidade; quase todos têm explicações legítimas.",
    rules: "Veja cada regra",
    filter: "Filtrar por tipo",
    all: "Todos",
    none: "Nenhum sinal deste tipo na publicação atual.",
    procurement: "Contratação",
    record: "Registro",
  },
  en: {
    title: "Review signals",
    unavailable: "The signal list",
    intro:
      "Patterns computed with public rules over the official data, ordered by severity. A signal " +
      "asks for a second look; it does not point at wrongdoing, and almost all have legitimate explanations.",
    rules: "See each rule",
    filter: "Filter by type",
    all: "All",
    none: "No signals of this type in the current publication.",
    procurement: "Procurement",
    record: "Record",
  },
} satisfies Record<Locale, unknown>;

export async function generateMetadata(): Promise<Metadata> {
  return { title: COPY[await getLocale()].title };
}

export default async function SignalsPage({ searchParams }: PageProps<"/sinais">) {
  const locale = await getLocale();
  const f = formatter(locale);
  const t = COPY[locale];
  const raw = await searchParams;
  const type = typeof raw.tipo === "string" && TYPES.includes(raw.tipo) ? raw.tipo : undefined;
  let signals: Signal[];
  try {
    signals = await api<Signal[]>("/signals", { type, limit: "60" });
  } catch {
    return <Unavailable what={t.unavailable} locale={locale} />;
  }
  return (
    <div className="stack-lg">
      <header className="stack">
        <h1>{t.title}</h1>
        <p>
          {t.intro} <Link href="/metodologia#sinais">{t.rules}</Link>.
        </p>
        <nav aria-label={t.filter} className="filters">
          <Link href="/sinais" aria-current={type ? undefined : "page"}>
            {t.all}
          </Link>
          {TYPES.map((name) => (
            <Link key={name} href={`/sinais?tipo=${name}`} aria-current={type === name ? "page" : undefined}>
              {f.signal(name)}
            </Link>
          ))}
        </nav>
      </header>
      {signals.length === 0 ? (
        <p className="muted">{t.none}</p>
      ) : (
        <ol className="records">
          {signals.map((s) => (
            <li key={s.signal_id}>
              <article className="record">
                <div className="stack" style={{ gap: 0 }}>
                  <h3>
                    {s.procurement_id ? (
                      <Link href={`/contratacoes/${s.procurement_id}`} lang="pt-BR">
                        {s.object_description ?? t.procurement}
                      </Link>
                    ) : s.supplier_id ? (
                      <Link href={`/fornecedores/${s.supplier_id}`} lang="pt-BR">
                        {s.supplier_name}
                      </Link>
                    ) : (
                      t.record
                    )}
                  </h3>
                  <p>{explainSignal(s, f)}</p>
                  <p className="meta" lang="pt-BR">
                    {s.supplier_name ?? ""}
                    {s.buyer_entity_name ? ` — ${s.buyer_entity_name}` : ""}
                    {s.uf ? `/${s.uf}` : ""}
                  </p>
                </div>
                <SignalStamp type={s.signal_type} severity={s.severity} f={f} />
              </article>
            </li>
          ))}
        </ol>
      )}
    </div>
  );
}
