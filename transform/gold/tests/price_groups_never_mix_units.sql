-- Every award compared in a price group has exactly that group's unit (project rule: never
-- compare prices across incompatible units). Returns offending rows.
select p.award_id, p.unit_normalized as group_unit, a.unit_normalized as award_unit
from {{ ref('award_price_position') }} as p
inner join {{ ref('fct_award') }} as a using (award_id)
where a.unit_normalized is distinct from p.unit_normalized
