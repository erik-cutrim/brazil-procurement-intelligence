import type { Facets } from "@/lib/api";

export type SearchParams = {
  q?: string;
  mode?: string;
  uf?: string;
  modality?: string;
};

const MODES = [
  { value: "hybrid", label: "Híbrida", hint: "palavras e significado" },
  { value: "lexical", label: "Por palavras", hint: "texto exato, sem acentos" },
  { value: "semantic", label: "Por significado", hint: "embeddings locais" },
];

export function SearchForm({
  params,
  facets,
  semantic = true,
  autoFocus = false,
}: {
  params: SearchParams;
  facets?: Facets | null;
  semantic?: boolean;
  autoFocus?: boolean;
}) {
  const mode = params.mode ?? "hybrid";
  return (
    <form action="/busca" method="get" role="search">
      <div className="search">
        <label htmlFor="q" className="skip">
          O que você procura?
        </label>
        <input
          id="q"
          name="q"
          type="search"
          defaultValue={params.q}
          placeholder="ex.: merenda escolar, pneus para ambulância, locação de impressoras"
          minLength={2}
          maxLength={200}
          required
          autoFocus={autoFocus}
        />
        <button className="button" type="submit">
          Buscar
        </button>
      </div>
      <div className="filters">
        <fieldset>
          <legend>Tipo de busca</legend>
          {MODES.map((m) => (
            <label key={m.value} style={{ display: "flex", gap: "0.35rem", alignItems: "center" }}>
              <input
                type="radio"
                name="mode"
                value={m.value}
                defaultChecked={mode === m.value}
                disabled={!semantic && m.value !== "lexical"}
              />
              <span title={m.hint}>{m.label}</span>
            </label>
          ))}
        </fieldset>
        {facets && (
          <>
            <label>
              UF
              <select name="uf" defaultValue={params.uf ?? ""}>
                <option value="">Todas</option>
                {facets.ufs.map((uf) => (
                  <option key={uf}>{uf}</option>
                ))}
              </select>
            </label>
            <label>
              Modalidade
              <select name="modality" defaultValue={params.modality ?? ""}>
                <option value="">Todas</option>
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
