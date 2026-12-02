import type { Signal } from "@/lib/api";
import type { Formatter } from "@/lib/format";

const num = (value: unknown): number | null =>
  typeof value === "number" && Number.isFinite(value) ? value : null;
const str = (value: unknown): string | null =>
  typeof value === "string" && value.length > 0 ? value : null;

/**
 * The signal's explanation in the interface language, written from its evidence with that
 * language's number and date formats. Falls back to the explanation stored with the signal
 * (Portuguese) when the evidence lacks a field the sentence needs.
 */
export function explainSignal(signal: Signal, f: Formatter): string {
  const e = signal.evidence ?? {};
  const pt = f.locale === "pt-BR";
  switch (signal.signal_type) {
    case "price_outlier": {
      const ratio = num(signal.metric_value);
      const comparables = num(e.comparables);
      const unit = str(e.unit);
      if (ratio == null || comparables == null || unit == null) break;
      const byCode = e.basis === "catalog_code";
      return pt
        ? `Preço unitário ${f.ratio(ratio)} a mediana de ${f.number(comparables)} adjudicações ` +
            `comparáveis (mesmo ${byCode ? "código de catálogo" : "descrição"} e mesma unidade "${unit}").`
        : `Unit price ${f.ratio(ratio)} the median of ${f.number(comparables)} comparable awards ` +
            `(same ${byCode ? "catalogue code" : "description"} and the same unit, "${unit}").`;
    }
    case "new_company": {
      const days = num(signal.metric_value);
      if (days == null) break;
      const release = str(e.registry_release);
      return pt
        ? `O fornecedor iniciou atividades ${f.number(days)} dias antes desta adjudicação` +
            ` (cadastro CNPJ${release ? `, release ${release}` : ""}).`
        : `The supplier started trading ${f.number(days)} days before this award` +
            ` (CNPJ register${release ? `, release ${release}` : ""}).`;
    }
    case "inactive_supplier": {
      const status = str(e.registration_status);
      const since = str(e.registration_status_date);
      if (status == null || since == null) break;
      const award = str(e.award_date);
      return pt
        ? `Cadastro CNPJ do fornecedor com situação ${status} desde ${f.date(since)}, antes desta ` +
            `adjudicação${award ? ` (${f.date(award)})` : ""}.`
        : `The supplier's CNPJ registration has been ${status} since ${f.date(since)}, before ` +
            `this award${award ? ` (${f.date(award)})` : ""}.`;
    }
    case "contract_over_award": {
      const ratio = num(signal.metric_value);
      if (ratio == null) break;
      return pt
        ? `O valor global contratado é ${f.ratio(ratio)} o total adjudicado ao mesmo fornecedor nesta contratação.`
        : `The contracted global value is ${f.ratio(ratio)} the total awarded to the same supplier in this procurement.`;
    }
    case "supplier_concentration": {
      const supplier = num(e.supplier_total);
      const buyer = num(e.buyer_total);
      const awards = num(e.buyer_awards);
      if (supplier == null || buyer == null || buyer <= 0 || awards == null) break;
      return pt
        ? `O fornecedor concentra ${f.percent(supplier / buyer)} do valor adjudicado por esta unidade ` +
            `compradora (${f.number(awards)} adjudicações no período).`
        : `The supplier holds ${f.percent(supplier / buyer)} of the amount this buying unit awarded ` +
            `(${f.number(awards)} awards in the period).`;
    }
  }
  return signal.explanation;
}
