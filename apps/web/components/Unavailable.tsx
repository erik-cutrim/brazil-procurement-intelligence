import Link from "next/link";

import type { Locale } from "@/lib/i18n";

const COPY = {
  "pt-BR": {
    title: (what: string) => `${what} indisponível`,
    body:
      "A API não respondeu ou ainda não há dados publicados. Tente de novo em alguns minutos; a " +
      "publicação diária troca o banco inteiro de uma vez, sem deixar dados pela metade.",
    link: "Entenda como os dados chegam aqui",
  },
  en: {
    title: (what: string) => `${what} unavailable`,
    body:
      "The API did not answer or no data has been published yet. Try again in a few minutes; " +
      "the daily publication swaps the whole database at once, never leaving data half-loaded.",
    link: "See how the data gets here",
  },
} satisfies Record<Locale, unknown>;

export function Unavailable({ what, locale }: { what: string; locale: Locale }) {
  const t = COPY[locale];
  return (
    <div className="stack">
      <h1>{t.title(what)}</h1>
      <p>{t.body}</p>
      <p>
        <Link href="/metodologia">{t.link}</Link>
      </p>
    </div>
  );
}
