-- No price reference is built on a placeholder price (below one centavo): such a median
-- would turn every comparable award into an extreme outlier. Returns offending groups.
select price_group_id, min_unit_price
from {{ ref('price_reference') }}
where min_unit_price < {{ var('price_min_unit_price') }}
