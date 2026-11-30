"""CNPJ registry -> canonical ``company`` and ``establishment`` (Spark, native functions only).

Policy (ADR 0008):
- Keys are the official identifiers only: ``cnpj_root:<8 digits>`` for a company and
  ``cnpj:<14 digits>`` for an establishment (the same key as the canonical supplier, so the
  two join exactly). Nothing is matched by name.
- Codes are typed and labelled with the release's own domain tables (legal nature, CNAE,
  municipality, status reason) or the documented code lists (status, size). An unknown code
  keeps its value and gets a null label; nothing is guessed.
- Dates ``YYYYMMDD`` become dates; ``00000000``, empty or impossible dates become null.
  ``capital_social`` (decimal comma) becomes ``decimal(18,2)``.
- A trailing 11-digit group in a company name (the owner's CPF in most individual
  entrepreneur names) is removed; the CPF never enters Silver.
"""

from collections.abc import Mapping

from pyspark.sql import Column, DataFrame, Window
from pyspark.sql import functions as F

from procurement_intel.silver.keys import canonical_id

CNPJ = "cnpj"
INDIVIDUAL_ENTREPRENEUR = "2135"  # natureza jurídica "Empresário (Individual)"

REGISTRATION_STATUS = {
    "01": "NULA",
    "02": "ATIVA",
    "03": "SUSPENSA",
    "04": "INAPTA",
    "08": "BAIXADA",
}
COMPANY_SIZE = {
    "00": "NAO INFORMADO",
    "01": "MICRO EMPRESA",
    "03": "EMPRESA DE PEQUENO PORTE",
    "05": "DEMAIS",
}


def strip_embedded_cpf(name: Column) -> Column:
    """Remove a trailing group of exactly 11 digits (and the space before it)."""
    return F.trim(F.regexp_replace(name, r"\s+[0-9]{11}$", ""))


def _blank_null(column: Column) -> Column:
    return F.when(F.trim(column) == "", F.lit(None)).otherwise(F.trim(column))


def registry_date(column: Column) -> Column:
    value = _blank_null(column)
    return F.when(
        value.rlike(r"^[0-9]{8}$") & (value != "00000000"),
        F.try_to_timestamp(value, F.lit("yyyyMMdd")).cast("date"),
    )


def registry_decimal(column: Column) -> Column:
    return F.regexp_replace(_blank_null(column), ",", ".").try_cast("decimal(18,2)")


def _label(code: Column, labels: Mapping[str, str]) -> Column:
    mapping = F.create_map(*[F.lit(x) for pair in labels.items() for x in pair])
    return mapping[code]


def _domain(df: DataFrame, alias: str) -> DataFrame:
    return df.select(F.col("codigo").alias(f"_{alias}_code"), F.col("descricao").alias(alias))


def _one_per_key(df: DataFrame, key: str) -> tuple[DataFrame, DataFrame]:
    """One row per key (deterministic: lowest record hash); duplicates are reported."""
    window = Window.partitionBy(key).orderBy("record_hash")
    ranked = df.withColumn("_rn", F.row_number().over(window))
    duplicates = ranked.where("_rn > 1").select(F.col(key).alias("key"))
    return ranked.where("_rn = 1").drop("_rn"), duplicates


def _prov(source_entity: str, key: Column) -> Column:
    return F.struct(
        F.lit(CNPJ).alias("source_system"),
        F.lit(source_entity).alias("source_entity"),
        key.alias("source_key"),
        F.col("record_hash").alias("source_record_hash"),
        F.col("scan_id").alias("source_run_id"),
        F.col("raw_file").alias("endpoint_family_or_file"),
        F.col("raw_artifact").alias("raw_artifact"),
        F.col("raw_sha256").alias("raw_sha256"),
        F.col("fetched_at").alias("fetched_at"),
        F.lit(None).cast("timestamp_ntz").alias("source_updated_at"),
        F.lit("file").alias("access_method"),
    )


def build_registry(cnpj: dict[str, DataFrame]) -> dict[str, DataFrame]:
    """``company``, ``establishment``, their provenance (``(canonical_key, prov)`` pairs) and
    duplicate source keys. ``cnpj`` maps CNPJ Bronze entities to DataFrames (may be empty)."""
    companies, company_dups = _one_per_key(cnpj["companies"], "cnpj_basico")
    simples, simples_dups = _one_per_key(cnpj["simples"], "cnpj_basico")
    full = F.concat("cnpj_basico", "cnpj_ordem", "cnpj_dv")
    establishments, establishment_dups = _one_per_key(
        cnpj["establishments"].withColumn("_cnpj", full), "_cnpj"
    )

    natures = F.broadcast(_domain(cnpj["legal_natures"], "legal_nature_name"))
    cnaes = F.broadcast(_domain(cnpj["cnaes"], "main_cnae_description"))
    cities = F.broadcast(_domain(cnpj["municipalities"], "municipality_name"))
    reasons = F.broadcast(_domain(cnpj["status_reasons"], "registration_status_reason"))

    simples_cols = simples.select(
        F.col("cnpj_basico").alias("_s_root"),
        (F.upper(F.col("opcao_simples")) == "S").alias("simples_opt_in"),
        registry_date(F.col("data_opcao_simples")).alias("simples_since"),
        registry_date(F.col("data_exclusao_simples")).alias("simples_until"),
        (F.upper(F.col("opcao_mei")) == "S").alias("mei_opt_in"),
        registry_date(F.col("data_opcao_mei")).alias("mei_since"),
        registry_date(F.col("data_exclusao_mei")).alias("mei_until"),
        F.col("record_hash").alias("_s_hash"),
    )
    nature = F.col("natureza_juridica")
    size = F.col("porte")
    company = (
        companies.join(natures, nature == F.col("_legal_nature_name_code"), "left")
        .join(simples_cols, F.col("cnpj_basico") == F.col("_s_root"), "left")
        .select(
            F.concat(F.lit("cnpj_root:"), "cnpj_basico").alias("canonical_key"),
            F.col("cnpj_basico").alias("cnpj_root"),
            strip_embedded_cpf(F.col("razao_social")).alias("legal_name"),
            _blank_null(nature).alias("legal_nature_code"),
            "legal_nature_name",
            (nature == INDIVIDUAL_ENTREPRENEUR).alias("is_individual_entrepreneur"),
            _blank_null(size).alias("company_size_code"),
            _label(size, COMPANY_SIZE).alias("company_size"),
            registry_decimal(F.col("capital_social")).alias("share_capital"),
            "simples_opt_in",
            "simples_since",
            "simples_until",
            "mei_opt_in",
            "mei_since",
            "mei_until",
            F.col("release").alias("registry_release"),
            F.lit(CNPJ).alias("source_system"),
            F.lit(1).alias("source_count"),
        )
        .withColumn("company_id", canonical_id("company", F.col("canonical_key")))
    )

    status = F.col("situacao_cadastral")
    establishment = (
        establishments.join(
            cnaes, F.col("cnae_fiscal_principal") == F.col("_main_cnae_description_code"), "left"
        )
        .join(cities, F.col("municipio") == F.col("_municipality_name_code"), "left")
        .join(
            reasons,
            F.col("motivo_situacao_cadastral") == F.col("_registration_status_reason_code"),
            "left",
        )
        .join(
            company.select(F.col("cnpj_root").alias("_root"), F.col("company_id")),
            F.col("cnpj_basico") == F.col("_root"),
            "left",
        )
        .select(
            F.concat(F.lit("cnpj:"), "_cnpj").alias("canonical_key"),
            F.col("_cnpj").alias("cnpj"),
            F.col("cnpj_basico").alias("cnpj_root"),
            "company_id",
            (F.col("identificador_matriz_filial") == "1").alias("is_head_office"),
            _blank_null(F.col("nome_fantasia")).alias("trade_name"),
            _blank_null(status).alias("registration_status_code"),
            _label(status, REGISTRATION_STATUS).alias("registration_status"),
            registry_date(F.col("data_situacao_cadastral")).alias("registration_status_date"),
            "registration_status_reason",
            registry_date(F.col("data_inicio_atividade")).alias("activity_start_date"),
            _blank_null(F.col("cnae_fiscal_principal")).alias("main_cnae_code"),
            "main_cnae_description",
            _blank_null(F.col("cnae_fiscal_secundaria")).alias("secondary_cnae_codes"),
            _blank_null(F.col("uf")).alias("uf"),
            _blank_null(F.col("municipio")).alias("municipality_code_rfb"),
            "municipality_name",
            _blank_null(F.col("situacao_especial")).alias("special_situation"),
            registry_date(F.col("data_situacao_especial")).alias("special_situation_date"),
            F.col("release").alias("registry_release"),
            F.lit(CNPJ).alias("source_system"),
            F.lit(1).alias("source_count"),
        )
        .withColumn("establishment_id", canonical_id("establishment", F.col("canonical_key")))
    )

    company_prov = companies.select(
        F.concat(F.lit("cnpj_root:"), "cnpj_basico").alias("canonical_key"),
        _prov("companies", F.col("cnpj_basico")).alias("prov"),
    ).unionByName(
        # Simples rows of a company are part of its record (one more source record).
        simples.join(
            companies.select(F.col("cnpj_basico").alias("_c")), F.col("cnpj_basico") == F.col("_c")
        ).select(
            F.concat(F.lit("cnpj_root:"), "cnpj_basico").alias("canonical_key"),
            _prov("simples", F.col("cnpj_basico")).alias("prov"),
        )
    )
    establishment_prov = establishments.select(
        F.concat(F.lit("cnpj:"), "_cnpj").alias("canonical_key"),
        _prov("establishments", F.col("_cnpj")).alias("prov"),
    )
    duplicates = (
        company_dups.select(F.lit("companies").alias("source_entity"), "key")
        .unionByName(simples_dups.select(F.lit("simples").alias("source_entity"), "key"))
        .unionByName(
            establishment_dups.select(F.lit("establishments").alias("source_entity"), "key")
        )
    )
    return {
        "company": company,
        "establishment": establishment,
        "company_provenance": company_prov,
        "establishment_provenance": establishment_prov,
        "duplicates": duplicates,
    }
