-- One row per award result, with what is needed to compare prices and to explain signals.
select
    a.award_id,
    a.procurement_id,
    a.item_id,
    a.supplier_id,
    a.supplier_type,
    p.buyer_id,
    p.publication_at,
    cast(p.publication_at as date) as publication_date,
    a.result_date,
    coalesce(a.result_date, cast(p.publication_at as date)) as award_date,
    p.modality_name,
    i.source_item_number,
    i.item_type,
    i.catalog_code,
    i.description_raw as item_description,
    i.description_normalized as item_description_normalized,
    i.unit_raw,
    i.unit_normalized,
    i.estimated_unit_price,
    a.awarded_quantity,
    a.awarded_unit_price,
    a.awarded_total_price,
    a.status,
    a.source_system,
    a.source_count
from {{ ref('stg_award_result') }} as a
left join {{ ref('stg_procurement_item') }} as i on i.item_id = a.item_id
left join {{ ref('stg_procurement') }} as p on p.procurement_id = a.procurement_id
