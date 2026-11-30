select
    i.item_id,
    i.procurement_id,
    i.source_item_number,
    i.item_type,
    i.catalog_code,
    cat.description as catalog_description,
    cat.pdm_name as catalog_pdm_name,
    cat.class_name as catalog_class_name,
    i.description_raw as description,
    i.quantity,
    i.unit_raw,
    i.unit_normalized,
    i.estimated_unit_price,
    i.estimated_total_price,
    count(a.award_id) as awards_count,
    sum(a.awarded_total_price) as awarded_total,
    i.source_system,
    i.source_count
from {{ ref('stg_procurement_item') }} as i
left join {{ ref('stg_award_result') }} as a on a.item_id = i.item_id
left join {{ ref('stg_catalog_item') }} as cat on cat.catalog_code = i.catalog_code
group by all
