-- One row per procurement with its buyer, counts, totals, signals and official links.
with items as (
    select procurement_id, count(*) as items_count
    from {{ ref('stg_procurement_item') }}
    group by all
),

awards as (
    select
        procurement_id,
        count(*) as awards_count,
        count(distinct supplier_id) as suppliers_count,
        sum(awarded_total_price) as awarded_total_from_items
    from {{ ref('stg_award_result') }}
    group by all
),

contracts as (
    select procurement_id, count(*) as contracts_count, sum(global_value) as contracted_total
    from {{ ref('stg_contract') }}
    group by all
),

signals as (
    select
        procurement_id,
        count(*) as signals_count,
        max(case severity when 'high' then 3 when 'medium' then 2 else 1 end) as max_severity_rank
    from {{ ref('signal') }}
    where procurement_id is not null
    group by all
)

select
    p.procurement_id,
    p.canonical_key,
    p.pncp_control_number,
    p.buyer_id,
    b.entity_cnpj as buyer_cnpj,
    b.entity_name as buyer_entity_name,
    b.unit_name as buyer_unit_name,
    b.uf,
    b.municipality_name,
    b.sphere_name,
    p.procurement_number,
    p.process_number,
    p.modality_code,
    p.modality_name,
    p.status,
    p.object_description,
    p.additional_info,
    p.dispute_mode_name,
    p.legal_basis_name,
    p.is_price_registration,
    p.estimated_total_value,
    p.awarded_total_value,
    p.publication_at,
    cast(p.publication_at as date) as publication_date,
    p.opening_at,
    p.closing_at,
    coalesce(i.items_count, 0) as items_count,
    coalesce(a.awards_count, 0) as awards_count,
    coalesce(a.suppliers_count, 0) as suppliers_count,
    a.awarded_total_from_items,
    coalesce(k.contracts_count, 0) as contracts_count,
    k.contracted_total,
    coalesce(s.signals_count, 0) as signals_count,
    case s.max_severity_rank when 3 then 'high' when 2 then 'medium' when 1 then 'low' end
        as max_signal_severity,
    p.source_url as source_api_url,
    case
        when regexp_matches(p.pncp_control_number, '^[0-9]{14}-1-[0-9]{6}/[0-9]{4}$')
            then 'https://pncp.gov.br/app/editais/'
                || regexp_extract(p.pncp_control_number, '^([0-9]{14})', 1) || '/'
                || regexp_extract(p.pncp_control_number, '/([0-9]{4})$', 1) || '/'
                || cast(cast(regexp_extract(p.pncp_control_number, '-1-([0-9]{6})/', 1) as integer) as varchar)
    end as portal_url,
    p.source_system,
    p.source_count,
    p.source_updated_at
from {{ ref('stg_procurement') }} as p
left join {{ ref('dim_buyer') }} as b on b.buyer_id = p.buyer_id
left join items as i on i.procurement_id = p.procurement_id
left join awards as a on a.procurement_id = p.procurement_id
left join contracts as k on k.procurement_id = p.procurement_id
left join signals as s on s.procurement_id = p.procurement_id
