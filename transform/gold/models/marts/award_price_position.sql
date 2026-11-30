-- Where each comparable award sits in its group: ratio to the median and robust z-score.
select
    o.award_id,
    r.price_group_id,
    r.basis,
    r.group_key,
    r.unit_normalized,
    r.observations as comparables,
    o.unit_price,
    r.median_unit_price,
    o.unit_price / r.median_unit_price as ratio_to_median,
    case
        when r.mad_unit_price > 0
            then 0.6745 * (o.unit_price - r.median_unit_price) / r.mad_unit_price
    end as robust_z
from {{ ref('int_price_observation') }} as o
inner join {{ ref('price_reference') }} as r
    on r.basis = o.basis and r.group_key = o.group_key and r.unit_normalized = o.unit_normalized
