import Link from "next/link";

import { getLocale } from "@/lib/locale";

const COPY = {
  "pt-BR": {
    title: "Registro não encontrado",
    body:
      "Este endereço não corresponde a nenhum registro da publicação atual. Os identificadores " +
      "mudam só quando a fonte muda o registro; volte à busca para encontrá-lo de novo.",
    link: "Buscar contratações",
  },
  en: {
    title: "Record not found",
    body:
      "This address matches no record of the current publication. Identifiers change only when " +
      "the source changes the record; go back to search to find it again.",
    link: "Search procurements",
  },
};

export default async function NotFound() {
  const t = COPY[await getLocale()];
  return (
    <div className="stack">
      <h1>{t.title}</h1>
      <p>{t.body}</p>
      <p>
        <Link href="/busca">{t.link}</Link>
      </p>
    </div>
  );
}
