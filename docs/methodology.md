# Methodology: prices and review signals

The project publishes **statistical signals for human review**. A signal says that a record
matches a documented pattern worth a closer look. **It is not evidence of fraud, irregularity
or wrongdoing**, and it never replaces the official record it points to. Every signal shows
its rule, threshold, evidence and the source records behind it; explanations are templates
filled with those values (no generated text).

Thresholds live in `transform/gold/dbt_project.yml` (`vars`). Changing one changes which
rows are flagged, never a source fact.

## Comparable prices

An award's unit price is compared only within a **comparable group**:

- the same catalogue code (CATMAT `M:<code>` or CATSER `S:<code>`), or, when the item has no
  catalogue code, exactly the same normalized description (trimmed, single spaces, lower
  case), **and**
- exactly the same normalized unit (`UNIDADE`, `CAIXA`, `KG`, ... as published, trimmed and
  upper case).

Prices in different units are never compared and no unit conversion is attempted. Only
awards with a unit price of at least `price_min_unit_price` (R$ 0,01) enter a group: sources
publish symbolic prices such as R$ 0,0001 as placeholders, and a group median built on them
made ratios of up to 5,000,000,000× in the live run `gold-live-2b`.

For each group (`price_reference`): observations, median, quartiles, min, max and the median
absolute deviation (MAD). For each award (`award_price_position`): the ratio to the group
median and the robust z-score `0.6745 × (price − median) / MAD` (Iglewicz and Hoaglin), null
when MAD is 0.

## Signals

| Signal | Rule | Severity |
|---|---|---|
| `price_outlier` | group has ≥ `price_min_comparables` (5) awards, ratio to median ≥ `price_outlier_ratio` (3) and robust z ≥ `price_robust_z` (3.5) when defined | ≥ 10× high, ≥ 5× medium, else low |
| `new_company` | supplier's activity start (CNPJ register) is 0–`new_company_days` (180) days before the award date | ≤ 90 days medium, else low |
| `inactive_supplier` | supplier's registration status is SUSPENSA, INAPTA, BAIXADA or NULA with a status date on or before the award date | high |
| `contract_over_award` | contracts' global value for a procurement and supplier ≥ `contract_over_award_ratio` (1.25) × the total awarded to that supplier in that procurement | ≥ 2× high, else medium |
| `supplier_concentration` | a supplier holds ≥ `concentration_share` (50%) of a buying unit's awarded total, with ≥ `concentration_min_awards` (5) awards | low |

The award date is the result date when published, else the procurement's publication date.

## Amounts reported as zero

Sources publish an estimated total of 0 when no estimate is informed (for example a
confidential budget, `orçamento sigiloso`). The value is kept as published; the interface
shows it as "não informado", and price comparisons use awarded unit prices only.

## Known limits

- Registry facts are those of one monthly CNPJ release; a status date is the register's own.
- PNCP items carry no CATMAT/CATSER link, so most of their groups are by exact description,
  which is narrower (fewer comparables) but never mixes different descriptions.
- Coverage depends on the ingested window: a group's statistics describe that window only.
- Legitimate reasons explain many signals (urgent purchases, different quality or brand
  specifications inside one code, small lots, recent but legitimate companies, contract
  amendments). Each signal links to the official record so a reader can check the context.
