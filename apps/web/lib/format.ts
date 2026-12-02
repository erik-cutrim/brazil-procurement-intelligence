import type { Locale } from "@/lib/i18n";

const SIGNAL_LABELS: Record<Locale, Record<string, string>> = {
  "pt-BR": {
    price_outlier: "Preço fora da curva",
    new_company: "Empresa recém-aberta",
    inactive_supplier: "Cadastro irregular",
    contract_over_award: "Contrato acima do adjudicado",
    supplier_concentration: "Concentração em um fornecedor",
    review: "Sinal para revisão",
    multiple: "Sinais para revisão",
  },
  en: {
    price_outlier: "Price off the curve",
    new_company: "Newly opened company",
    inactive_supplier: "Irregular registration",
    contract_over_award: "Contract above award",
    supplier_concentration: "Supplier concentration",
    review: "Review signal",
    multiple: "Review signals",
  },
};

const SEVERITY_LABELS: Record<Locale, Record<string, string>> = {
  "pt-BR": { high: "alta", medium: "média", low: "baixa" },
  en: { high: "high", medium: "medium", low: "low" },
};

const SOURCE_LABELS: Record<string, string> = {
  pncp: "PNCP",
  comprasgov: "Compras.gov.br",
  cnpj: "Receita Federal (CNPJ)",
};

const NOT_INFORMED: Record<Locale, string> = { "pt-BR": "não informado", en: "not informed" };

/** Number, money and date formatting for one interface language. Amounts stay in reais. */
export function formatter(locale: Locale) {
  const money = new Intl.NumberFormat(locale, { style: "currency", currency: "BRL" });
  const moneyCompact = new Intl.NumberFormat(locale, {
    style: "currency",
    currency: "BRL",
    notation: "compact",
    maximumFractionDigits: 1,
  });
  const number = new Intl.NumberFormat(locale);
  const decimal = new Intl.NumberFormat(locale, { maximumFractionDigits: 2 });
  const ratio = new Intl.NumberFormat(locale, { maximumFractionDigits: 1 });
  const percent = new Intl.NumberFormat(locale, { style: "percent", maximumFractionDigits: 0 });
  const date = new Intl.DateTimeFormat(locale === "en" ? "en-US" : "pt-BR", {
    timeZone: "UTC",
    ...(locale === "en" ? { dateStyle: "medium" } : { day: "2-digit", month: "2-digit", year: "numeric" }),
  });

  const formatMoney = (value: number | null | undefined) =>
    value == null ? "—" : money.format(value);

  return {
    locale,
    money: formatMoney,
    /** Sources publish 0 for an estimate they do not inform; it is not a price of zero. */
    estimate: (value: number | null | undefined) =>
      value === 0 ? NOT_INFORMED[locale] : formatMoney(value),
    moneyCompact: (value: number | null | undefined) =>
      value == null ? "—" : moneyCompact.format(value),
    number: (value: number | null | undefined) => (value == null ? "—" : number.format(value)),
    decimal: (value: number | null | undefined) => (value == null ? "—" : decimal.format(value)),
    ratio: (value: number | null | undefined) => (value == null ? "—" : `${ratio.format(value)}×`),
    percent: (share: number | null | undefined) => (share == null ? "—" : percent.format(share)),
    date: (value: string | null | undefined) => {
      if (!value) return "—";
      const parsed = new Date(`${value.slice(0, 10)}T00:00:00Z`);
      return Number.isNaN(parsed.getTime()) ? value : date.format(parsed);
    },
    cnpj: (value: string | null | undefined) => {
      if (!value || !/^\d{14}$/.test(value)) return value ?? "—";
      return value.replace(/^(\d{2})(\d{3})(\d{3})(\d{4})(\d{2})$/, "$1.$2.$3/$4-$5");
    },
    notInformed: NOT_INFORMED[locale],
    signal: (type: string) => SIGNAL_LABELS[locale][type] ?? type,
    severity: (severity: string) => SEVERITY_LABELS[locale][severity] ?? severity,
    source: (system: string) => SOURCE_LABELS[system] ?? system,
  };
}

export type Formatter = ReturnType<typeof formatter>;
