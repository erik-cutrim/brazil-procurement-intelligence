-- Awards whose unit price can be compared: a real unit price, a unit, and a group key.
-- Sources publish symbolic prices such as R$ 0,0001 as placeholders; a price below one
-- centavo (price_min_unit_price) is not a price and would make every ratio absurd.
-- A comparable group is the same catalogue code (CATMAT/CATSER) or, without a code, the same
-- normalized description, AND the same normalized unit. Different units are never compared;
-- no unit conversion is attempted.
select
    award_id,
    case when catalog_code is not null then 'catalog_code' else 'description' end as basis,
    coalesce(catalog_code, item_description_normalized) as group_key,
    unit_normalized,
    cast(awarded_unit_price as double) as unit_price,
    award_date
from {{ ref('fct_award') }}
where awarded_unit_price >= {{ var('price_min_unit_price') }}
  and unit_normalized is not null
  and coalesce(catalog_code, item_description_normalized) is not null
