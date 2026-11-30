-- Awards whose unit price can be compared: a positive unit price, a unit, and a group key.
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
where awarded_unit_price > 0
  and unit_normalized is not null
  and coalesce(catalog_code, item_description_normalized) is not null
