import type { Facets } from "@/lib/api";
import type { Locale } from "@/lib/i18n";

export type SearchParams = {
  q?: string;
  mode?: string;
  uf?: string;
  modality?: string;
};

const COPY = {
  "pt-BR": {
    label: "O que você procura?",
    placeholder: "ex.: merenda escolar, pneus para ambulância",
    submit: "Buscar",
    mode: "Tipo de busca",
    modes: [
      { value: "hybrid", label: "Híbrida", hint: "palavras e significado" },
      { value: "lexical", label: "Por palavras", hint: "texto exato, sem acentos" },
      { value: "semantic", label: "Por significado", hint: "embeddings locais" },
    ],
    uf: "UF",
    modality: "Modalidade",
    all: "Todas",
  },
  en: {
    label: "What are you looking for?",
    placeholder: "e.g. merenda escolar, pneus para ambulância",
    submit: "Search",
    mode: "Search type",
    modes: [
      { value: "hybrid", label: "Hybrid", hint: "words and meaning" },
      { value: "lexical", label: "By words", hint: "exact text, accent-insensitive" },
      { value: "semantic", label: "By meaning", hint: "local embeddings" },
    ],
    uf: "State",
    modality: "Procedure",
    all: "All",
  },
} satisfies Record<Locale, unknown>;

export function SearchForm({
  params,
  locale,
  facets,
  semantic = true,
  autoFocus = false,
}: {
  params: SearchParams;
  locale: Locale;
  facets?: Facets | null;
  semantic?: boolean;
  autoFocus?: boolean;
}) {
  const t = COPY[locale];
  const mode = params.mode ?? "hybrid";
  return (
    <form action="/busca" method="get" role="search">
      <div className="search">
        <label htmlFor="q" className="visually-hidden">
          {t.label}
        </label>
        <input
          id="q"
          name="q"
          type="search"
          defaultValue={params.q}
          placeholder={t.placeholder}
          minLength={2}
          maxLength={200}
          required
          autoFocus={autoFocus}
        />
        <button className="button" type="submit">
          {t.submit}
        </button>
      </div>
      <div className="filters">
        <fieldset>
          <legend>{t.mode}</legend>
          <div className="modes">
            {t.modes.map((m) => (
              <label key={m.value} title={m.hint}>
                <input
                  type="radio"
                  name="mode"
                  value={m.value}
                  defaultChecked={mode === m.value}
                  disabled={!semantic && m.value !== "lexical"}
                />
                {m.label}
              </label>
            ))}
          </div>
        </fieldset>
        {facets && (
          <>
            <label>
              {t.uf}
              <select name="uf" defaultValue={params.uf ?? ""}>
                <option value="">{t.all}</option>
                {facets.ufs.map((uf) => (
                  <option key={uf}>{uf}</option>
                ))}
              </select>
            </label>
            <label>
              {t.modality}
              <select name="modality" defaultValue={params.modality ?? ""}>
                <option value="">{t.all}</option>
                {facets.modalities.map((m) => (
                  <option key={m}>{m}</option>
                ))}
              </select>
            </label>
          </>
        )}
      </div>
    </form>
  );
}
