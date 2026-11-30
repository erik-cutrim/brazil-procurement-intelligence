-- Publication month x UF x modality: volumes and values for the overview charts.
select
    cast(date_trunc('month', publication_at) as date) as month,
    coalesce(uf, '??') as uf,
    coalesce(modality_name, 'Não informada') as modality_name,
    count(*) as procurements,
    sum(estimated_total_value) as estimated_total,
    sum(awarded_total_value) as awarded_total,
    sum(signals_count) as signals
from {{ ref('fct_procurement') }}
where publication_at is not null
group by all
