-- Legal-person suppliers with the registry facts of their establishment and company.
-- Registry facts are as of the release month (registry_release), not as of any award.
select
    s.supplier_id,
    s.cnpj,
    substr(s.cnpj, 1, 8) as cnpj_root,
    coalesce(c.legal_name, s.name) as name,
    s.name as name_as_published,
    e.trade_name,
    e.is_head_office,
    e.registration_status,
    e.registration_status_date,
    e.registration_status_reason,
    e.activity_start_date,
    e.main_cnae_code,
    e.main_cnae_description,
    e.uf,
    e.municipality_name,
    c.legal_nature_code,
    c.legal_nature_name,
    c.is_individual_entrepreneur,
    c.company_size,
    c.share_capital,
    c.simples_opt_in,
    c.mei_opt_in,
    coalesce(e.registry_release, c.registry_release) as registry_release,
    e.establishment_id is not null as in_registry,
    s.source_system,
    s.source_count
from {{ ref('stg_supplier') }} as s
left join {{ ref('stg_establishment') }} as e on e.cnpj = s.cnpj
left join {{ ref('stg_company') }} as c on c.cnpj_root = substr(s.cnpj, 1, 8)
