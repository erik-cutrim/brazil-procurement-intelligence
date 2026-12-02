/** Interface languages. Source records (objects, item names, buyer names) are shown as the
 * official sources published them, in Portuguese, whatever the interface language. */
export const LOCALES = ["pt-BR", "en"] as const;
export type Locale = (typeof LOCALES)[number];

export const DEFAULT_LOCALE: Locale = "pt-BR";
export const LOCALE_COOKIE = "lang";

export function isLocale(value: unknown): value is Locale {
  return typeof value === "string" && (LOCALES as readonly string[]).includes(value);
}

/** The visitor's choice when made, else the browser's preferred language. */
export function pickLocale(cookie: string | undefined, acceptLanguage: string | null): Locale {
  if (isLocale(cookie)) return cookie;
  const preferred = (acceptLanguage ?? "")
    .split(",")
    .map((part) => part.trim().split(";")[0]?.toLowerCase() ?? "")
    .filter(Boolean);
  for (const tag of preferred) {
    if (tag.startsWith("pt")) return "pt-BR";
    if (tag.startsWith("en")) return "en";
  }
  return DEFAULT_LOCALE;
}

/** Text shared by the layout and several pages. */
export const COMMON = {
  "pt-BR": {
    siteName: "Compras públicas, rastreáveis",
    brand: ["Compras públicas", "rastreáveis"],
    description:
      "Busca e análise das contratações públicas brasileiras a partir dos dados abertos do PNCP, " +
      "do Compras.gov.br e do cadastro CNPJ, com cada fato ligado à fonte oficial.",
    skip: "Ir para o conteúdo",
    sections: "Seções",
    nav: { search: "Buscar", signals: "Sinais para revisão", method: "Como funciona" },
    preferences: "Preferências de exibição",
    theme: { label: "Tema", light: "Claro", dark: "Escuro" },
    language: { label: "Idioma", switchTo: "Mudar para inglês", pt: "Português", en: "Inglês" },
    footerData: ["Dados abertos do", "do", "e do cadastro CNPJ da Receita Federal."],
    footerSource: "Cada registro aponta para a fonte oficial.",
    footerSignals: "Sinais são padrões estatísticos para revisão humana, não indícios de fraude.",
    footerMethod: "Veja o método",
    sourceLanguage: "",
  },
  en: {
    siteName: "Public procurement, traceable",
    brand: ["Public procurement", "traceable"],
    description:
      "Search and analysis of Brazilian public procurement from the open data of PNCP, " +
      "Compras.gov.br and the CNPJ company register, with every fact linked to its official source.",
    skip: "Skip to content",
    sections: "Sections",
    nav: { search: "Search", signals: "Review signals", method: "How it works" },
    preferences: "Display preferences",
    theme: { label: "Theme", light: "Light", dark: "Dark" },
    language: { label: "Language", switchTo: "Switch to Portuguese", pt: "Portuguese", en: "English" },
    footerData: ["Open data from", "", "and Receita Federal's CNPJ company register."],
    footerSource: "Every record points to its official source.",
    footerSignals: "Signals are statistical patterns for human review, not evidence of fraud.",
    footerMethod: "See the method",
    sourceLanguage:
      "Records are shown as the official sources published them, in Portuguese.",
  },
} satisfies Record<Locale, unknown>;
