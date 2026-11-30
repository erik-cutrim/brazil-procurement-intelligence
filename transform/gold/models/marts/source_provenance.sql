-- Passed through for the "Fontes" panel: every source record behind every canonical row.
select * from {{ ref('stg_source_provenance') }}
