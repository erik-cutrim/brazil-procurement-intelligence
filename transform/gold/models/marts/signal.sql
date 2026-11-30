-- Statistical signals for human review. A signal is a pattern worth a closer look, computed
-- from published data with a documented rule; it is not evidence of fraud or wrongdoing.
-- Every row carries its rule, threshold, evidence and a templated explanation (no LLM).
with awards as (
    select * from {{ ref('fct_award') }}
),

suppliers as (
    select * from {{ ref('dim_supplier') }}
),

price_outlier as (
    select
        'price_outlier' as signal_type,
        case
            when p.ratio_to_median >= 10 then 'high'
            when p.ratio_to_median >= 5 then 'medium'
            else 'low'
        end as severity,
        'award' as subject_type,
        a.award_id as subject_id,
        a.procurement_id,
        a.supplier_id,
        a.buyer_id,
        a.award_date as observed_on,
        p.ratio_to_median as metric_value,
        {{ var('price_outlier_ratio') }} as threshold,
        json_object(
            'unit_price', p.unit_price,
            'median_unit_price', p.median_unit_price,
            'comparables', p.comparables,
            'robust_z', p.robust_z,
            'unit', p.unit_normalized,
            'basis', p.basis,
            'group_key', p.group_key
        ) as evidence,
        printf(
            'Preço unitário %.1f vezes a mediana de %d adjudicações comparáveis (mesmo %s e mesma unidade "%s").',
            p.ratio_to_median,
            p.comparables,
            case p.basis when 'catalog_code' then 'código de catálogo' else 'descrição' end,
            p.unit_normalized
        ) as explanation
    from {{ ref('award_price_position') }} as p
    inner join awards as a using (award_id)
    where p.comparables >= {{ var('price_min_comparables') }}
      and p.ratio_to_median >= {{ var('price_outlier_ratio') }}
      and (p.robust_z is null or p.robust_z >= {{ var('price_robust_z') }})
),

new_company as (
    select
        'new_company' as signal_type,
        case
            when date_diff('day', s.activity_start_date, a.award_date) <= 90 then 'medium'
            else 'low'
        end as severity,
        'award' as subject_type,
        a.award_id as subject_id,
        a.procurement_id,
        a.supplier_id,
        a.buyer_id,
        a.award_date as observed_on,
        cast(date_diff('day', s.activity_start_date, a.award_date) as double) as metric_value,
        {{ var('new_company_days') }} as threshold,
        json_object(
            'activity_start_date', s.activity_start_date,
            'award_date', a.award_date,
            'registry_release', s.registry_release
        ) as evidence,
        printf(
            'Fornecedor iniciou atividades %d dias antes desta adjudicação (cadastro CNPJ, release %s).',
            date_diff('day', s.activity_start_date, a.award_date),
            s.registry_release
        ) as explanation
    from awards as a
    inner join suppliers as s using (supplier_id)
    where s.activity_start_date is not null
      and a.award_date is not null
      and date_diff('day', s.activity_start_date, a.award_date)
          between 0 and {{ var('new_company_days') }}
),

inactive_supplier as (
    select
        'inactive_supplier' as signal_type,
        'high' as severity,
        'award' as subject_type,
        a.award_id as subject_id,
        a.procurement_id,
        a.supplier_id,
        a.buyer_id,
        a.award_date as observed_on,
        cast(date_diff('day', s.registration_status_date, a.award_date) as double) as metric_value,
        0 as threshold,
        json_object(
            'registration_status', s.registration_status,
            'registration_status_date', s.registration_status_date,
            'registration_status_reason', s.registration_status_reason,
            'award_date', a.award_date,
            'registry_release', s.registry_release
        ) as evidence,
        printf(
            'Cadastro CNPJ do fornecedor com situação %s desde %s, antes desta adjudicação (%s).',
            s.registration_status,
            strftime(s.registration_status_date, '%d/%m/%Y'),
            strftime(a.award_date, '%d/%m/%Y')
        ) as explanation
    from awards as a
    inner join suppliers as s using (supplier_id)
    where s.registration_status in ('SUSPENSA', 'INAPTA', 'BAIXADA', 'NULA')
      and s.registration_status_date is not null
      and s.registration_status_date <= a.award_date
),

awarded as (
    select procurement_id, supplier_id, any_value(buyer_id) as buyer_id,
        sum(awarded_total_price) as awarded_total
    from awards
    where supplier_id is not null
    group by all
    having sum(awarded_total_price) > 0
),

contracted as (
    select procurement_id, supplier_id, sum(global_value) as contracted_total,
        max(signed_at) as signed_at, count(*) as contracts
    from {{ ref('fct_contract') }}
    where supplier_id is not null and global_value is not null
    group by all
),

contract_over_award as (
    select
        'contract_over_award' as signal_type,
        case when k.contracted_total / w.awarded_total >= 2 then 'high' else 'medium' end
            as severity,
        'procurement_supplier' as subject_type,
        w.procurement_id || ':' || w.supplier_id as subject_id,
        w.procurement_id,
        w.supplier_id,
        w.buyer_id,
        k.signed_at as observed_on,
        cast(k.contracted_total / w.awarded_total as double) as metric_value,
        {{ var('contract_over_award_ratio') }} as threshold,
        json_object(
            'contracted_total', k.contracted_total,
            'awarded_total', w.awarded_total,
            'contracts', k.contracts
        ) as evidence,
        printf(
            'Valor global contratado é %.2f vezes o total adjudicado ao mesmo fornecedor nesta contratação.',
            k.contracted_total / w.awarded_total
        ) as explanation
    from awarded as w
    inner join contracted as k using (procurement_id, supplier_id)
    where k.contracted_total / w.awarded_total >= {{ var('contract_over_award_ratio') }}
),

buyer_totals as (
    select buyer_id, count(*) as awards, sum(awarded_total_price) as total
    from awards
    where buyer_id is not null and awarded_total_price > 0
    group by all
),

buyer_supplier as (
    select buyer_id, supplier_id, sum(awarded_total_price) as total, max(award_date) as last_award
    from awards
    where buyer_id is not null and supplier_id is not null and awarded_total_price > 0
    group by all
),

concentration as (
    select
        'supplier_concentration' as signal_type,
        'low' as severity,
        'buyer_supplier' as subject_type,
        bs.buyer_id || ':' || bs.supplier_id as subject_id,
        cast(null as varchar) as procurement_id,
        bs.supplier_id,
        bs.buyer_id,
        bs.last_award as observed_on,
        cast(bs.total / bt.total as double) as metric_value,
        {{ var('concentration_share') }} as threshold,
        json_object(
            'supplier_total', bs.total,
            'buyer_total', bt.total,
            'buyer_awards', bt.awards
        ) as evidence,
        printf(
            'Fornecedor concentra %.0f%% do valor adjudicado por esta unidade compradora (%d adjudicações no período).',
            100 * bs.total / bt.total,
            bt.awards
        ) as explanation
    from buyer_supplier as bs
    inner join buyer_totals as bt using (buyer_id)
    where bt.awards >= {{ var('concentration_min_awards') }}
      and bs.total / bt.total >= {{ var('concentration_share') }}
),

unioned as (
    select * from price_outlier
    union all select * from new_company
    union all select * from inactive_supplier
    union all select * from contract_over_award
    union all select * from concentration
)

select
    md5(signal_type || '|' || subject_id) as signal_id,
    *
from unioned
