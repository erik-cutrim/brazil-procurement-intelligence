-- Signals point only at procurements and suppliers that exist in Gold.
select s.signal_id
from {{ ref('signal') }} as s
left join {{ ref('fct_procurement') }} as p on p.procurement_id = s.procurement_id
left join {{ ref('dim_supplier') }} as d on d.supplier_id = s.supplier_id
where (s.procurement_id is not null and p.procurement_id is null)
   or (s.supplier_id is not null and d.supplier_id is null)
