"""Silver entity schemas (``SCHEMA_VERSION``), as Spark DDL.

Money and quantities are ``decimal(38,10)`` (exact, as in Bronze). Source timestamps are
``timestamp_ntz``: Brasília local time exactly as published, without an invented offset.
"""

from pyspark.sql.types import StructType

SILVER_ENTITIES: dict[str, str] = {
    "procurement": (
        "procurement_id string, canonical_key string, pncp_control_number string, "
        "source_system string, buyer_id string, procurement_number string, "
        "process_number string, modality_code bigint, modality_code_system string, "
        "modality_name string, status string, object_description string, "
        "additional_info string, dispute_mode_name string, legal_basis_name string, "
        "is_price_registration boolean, estimated_total_value decimal(38,10), "
        "awarded_total_value decimal(38,10), publication_at timestamp_ntz, "
        "opening_at timestamp_ntz, closing_at timestamp_ntz, "
        "source_updated_at timestamp_ntz, source_url string, "
        "canonical_record_hash string, source_count int"
    ),
    "procurement_item": (
        "item_id string, procurement_id string, canonical_key string, source_system string, "
        "source_item_number bigint, item_type string, catalog_code string, "
        "description_raw string, description_normalized string, quantity decimal(38,10), "
        "unit_raw string, unit_normalized string, estimated_unit_price decimal(38,10), "
        "estimated_total_price decimal(38,10), canonical_record_hash string, source_count int"
    ),
    "award_result": (
        "award_id string, canonical_key string, item_id string, procurement_id string, "
        "supplier_id string, supplier_type string, result_sequence bigint, "
        "awarded_quantity decimal(38,10), awarded_unit_price decimal(38,10), "
        "awarded_total_price decimal(38,10), result_date date, status string, "
        "source_system string, canonical_record_hash string, source_count int"
    ),
    "contract": (
        "contract_id string, canonical_key string, pncp_control_number string, "
        "procurement_id string, buyer_id string, supplier_id string, supplier_type string, "
        "contract_number string, contract_type_name string, object_description string, "
        "signed_at date, start_date date, end_date date, "
        "initial_value decimal(38,10), global_value decimal(38,10), "
        "accumulated_value decimal(38,10), publication_at timestamp_ntz, "
        "source_updated_at timestamp_ntz, source_system string, canonical_record_hash string, "
        "source_count int"
    ),
    "supplier": (
        "supplier_id string, canonical_key string, cnpj string, name string, "
        "source_system string, canonical_record_hash string, source_count int"
    ),
    "buyer": (
        "buyer_id string, canonical_key string, entity_cnpj string, entity_name string, "
        "unit_code string, unit_name string, uf string, municipality_name string, "
        "ibge_code string, sphere_code string, power_code string, source_system string, "
        "canonical_record_hash string, source_count int"
    ),
    "catalog_item": (
        "catalog_item_id string, catalog_code string, item_type string, code bigint, "
        "description string, group_code bigint, group_name string, class_code bigint, "
        "class_name string, pdm_code bigint, pdm_name string, section_code bigint, "
        "section_name string, division_code bigint, division_name string, "
        "subclass_code bigint, subclass_name string, ncm_code string, cpc_code bigint, "
        "status_active boolean, sustainable boolean, unit string, "
        "source_updated_at timestamp_ntz, source_system string, canonical_record_hash string, "
        "source_count int"
    ),
    "company": (
        "company_id string, canonical_key string, cnpj_root string, legal_name string, "
        "legal_nature_code string, legal_nature_name string, "
        "is_individual_entrepreneur boolean, company_size_code string, company_size string, "
        "share_capital decimal(18,2), simples_opt_in boolean, simples_since date, "
        "simples_until date, mei_opt_in boolean, mei_since date, mei_until date, "
        "registry_release string, source_system string, canonical_record_hash string, "
        "source_count int"
    ),
    "establishment": (
        "establishment_id string, canonical_key string, cnpj string, cnpj_root string, "
        "company_id string, is_head_office boolean, trade_name string, "
        "registration_status_code string, registration_status string, "
        "registration_status_date date, registration_status_reason string, "
        "activity_start_date date, main_cnae_code string, main_cnae_description string, "
        "secondary_cnae_codes string, uf string, municipality_code_rfb string, "
        "municipality_name string, special_situation string, special_situation_date date, "
        "registry_release string, source_system string, canonical_record_hash string, "
        "source_count int"
    ),
    "source_provenance": (
        "entity_type string, canonical_id string, canonical_key string, source_system string, "
        "source_entity string, source_key string, source_record_hash string, "
        "source_run_id string, endpoint_family_or_file string, raw_artifact string, "
        "raw_sha256 string, fetched_at timestamp, source_updated_at timestamp_ntz, "
        "access_method string"
    ),
}

# Canonical ID column of each entity (source_provenance has none of its own).
ID_COLUMNS: dict[str, str] = {
    "procurement": "procurement_id",
    "procurement_item": "item_id",
    "award_result": "award_id",
    "contract": "contract_id",
    "supplier": "supplier_id",
    "buyer": "buyer_id",
    "catalog_item": "catalog_item_id",
    "company": "company_id",
    "establishment": "establishment_id",
}

PROVENANCE_REQUIRED = (
    "entity_type",
    "canonical_id",
    "canonical_key",
    "source_system",
    "source_entity",
    "source_key",
    "source_record_hash",
    "source_run_id",
    "endpoint_family_or_file",
    "raw_artifact",
    "raw_sha256",
    "fetched_at",
    "access_method",
)


def silver_schema(entity: str) -> StructType:
    schema = StructType.fromDDL(SILVER_ENTITIES[entity])
    if not isinstance(schema, StructType):  # pragma: no cover - DDL above is a struct
        raise TypeError(f"{entity} schema is not a struct")
    return schema
