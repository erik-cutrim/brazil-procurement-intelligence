-- One searchable text per procurement: its object, complementary information and the
-- distinct descriptions of its items. text_sha256 keys the embedding cache.
with item_text as (
    select
        procurement_id,
        string_agg(distinct description_raw, ' | ' order by description_raw) as items_text
    from {{ ref('stg_procurement_item') }}
    where description_raw is not null
    group by all
),

documents as (
    select
        p.procurement_id as document_id,
        p.procurement_id,
        coalesce(p.object_description, 'Contratação sem objeto informado') as title,
        left(
            concat_ws(
                '\n',
                p.object_description,
                p.additional_info,
                case when t.items_text is not null then 'Itens: ' || t.items_text end
            ),
            6000
        ) as body
    from {{ ref('fct_procurement') }} as p
    left join item_text as t using (procurement_id)
)

select
    document_id,
    procurement_id,
    title,
    body,
    sha256(body) as text_sha256
from documents
