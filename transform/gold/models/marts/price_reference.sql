-- Robust price statistics per comparable group (median, quartiles, median absolute deviation).
with observations as (
    select * from {{ ref('int_price_observation') }}
),

medians as (
    select basis, group_key, unit_normalized, median(unit_price) as median_unit_price
    from observations
    group by all
)

select
    md5(o.basis || '|' || o.group_key || '|' || o.unit_normalized) as price_group_id,
    o.basis,
    o.group_key,
    o.unit_normalized,
    count(*) as observations,
    m.median_unit_price,
    quantile_cont(o.unit_price, 0.25) as p25_unit_price,
    quantile_cont(o.unit_price, 0.75) as p75_unit_price,
    min(o.unit_price) as min_unit_price,
    max(o.unit_price) as max_unit_price,
    median(abs(o.unit_price - m.median_unit_price)) as mad_unit_price,
    min(o.award_date) as first_award_date,
    max(o.award_date) as last_award_date
from observations as o
inner join medians as m using (basis, group_key, unit_normalized)
group by o.basis, o.group_key, o.unit_normalized, m.median_unit_price
