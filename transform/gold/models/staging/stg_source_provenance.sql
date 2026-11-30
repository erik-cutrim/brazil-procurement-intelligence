select * from {{ source('silver', 'source_provenance') }}
