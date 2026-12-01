const money = new Intl.NumberFormat("pt-BR", { style: "currency", currency: "BRL" });
const moneyCompact = new Intl.NumberFormat("pt-BR", {
  style: "currency",
  currency: "BRL",
  notation: "compact",
  maximumFractionDigits: 1,
});
const number = new Intl.NumberFormat("pt-BR");
const decimal = new Intl.NumberFormat("pt-BR", { maximumFractionDigits: 2 });

export const formatMoney = (value: number | null | undefined) =>
  value == null ? "—" : money.format(value);
/** Sources publish 0 for an estimate they do not inform; it is not a price of zero. */
export const formatEstimate = (value: number | null | undefined) =>
  value === 0 ? "não informado" : formatMoney(value);
export const formatMoneyCompact = (value: number | null | undefined) =>
  value == null ? "—" : moneyCompact.format(value);
export const formatNumber = (value: number | null | undefined) =>
  value == null ? "—" : number.format(value);
export const formatDecimal = (value: number | null | undefined) =>
  value == null ? "—" : decimal.format(value);

export function formatDate(value: string | null | undefined): string {
  if (!value) return "—";
  const [y, m, d] = value.slice(0, 10).split("-");
  return `${d}/${m}/${y}`;
}

export function formatCnpj(value: string | null | undefined): string {
  if (!value || !/^\d{14}$/.test(value)) return value ?? "—";
  return value.replace(/^(\d{2})(\d{3})(\d{3})(\d{4})(\d{2})$/, "$1.$2.$3/$4-$5");
}

export const SIGNAL_LABELS: Record<string, string> = {
  price_outlier: "Preço fora da curva",
  new_company: "Empresa recém-aberta",
  inactive_supplier: "Cadastro irregular",
  contract_over_award: "Contrato acima do adjudicado",
  supplier_concentration: "Concentração em um fornecedor",
  review: "Sinal para revisão",
  multiple: "Sinais para revisão",
};

export const SEVERITY_LABELS: Record<string, string> = {
  high: "alta",
  medium: "média",
  low: "baixa",
};

export const SOURCE_LABELS: Record<string, string> = {
  pncp: "PNCP",
  comprasgov: "Compras.gov.br",
  cnpj: "Receita Federal (CNPJ)",
};
