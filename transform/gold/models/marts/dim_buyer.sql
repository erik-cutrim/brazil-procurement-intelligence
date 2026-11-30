-- One row per procuring unit, with the labels of its entity and the entity's registry data.
select
    b.buyer_id,
    b.entity_cnpj,
    coalesce(b.entity_name, c.legal_name) as entity_name,
    b.unit_code,
    b.unit_name,
    b.uf,
    b.municipality_name,
    b.ibge_code,
    b.sphere_code,
    case b.sphere_code
        when 'F' then 'Federal'
        when 'E' then 'Estadual'
        when 'M' then 'Municipal'
        when 'D' then 'Distrital'
    end as sphere_name,
    b.power_code,
    case b.power_code
        when 'E' then 'Executivo'
        when 'L' then 'Legislativo'
        when 'J' then 'Judiciário'
    end as power_name,
    c.legal_nature_name as entity_legal_nature,
    e.registration_status as entity_registration_status,
    b.source_system
from {{ ref('stg_buyer') }} as b
left join {{ ref('stg_establishment') }} as e on e.cnpj = b.entity_cnpj
left join {{ ref('stg_company') }} as c on c.cnpj_root = substr(b.entity_cnpj, 1, 8)
