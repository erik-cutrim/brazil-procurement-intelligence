select
    k.contract_id,
    k.pncp_control_number,
    k.procurement_id,
    k.buyer_id,
    k.supplier_id,
    k.supplier_type,
    s.name as supplier_name,
    k.contract_number,
    k.contract_type_name,
    k.object_description,
    k.signed_at,
    k.start_date,
    k.end_date,
    k.initial_value,
    k.global_value,
    k.accumulated_value,
    k.publication_at,
    k.source_updated_at,
    k.source_system
from {{ ref('stg_contract') }} as k
left join {{ ref('dim_supplier') }} as s on s.supplier_id = k.supplier_id
