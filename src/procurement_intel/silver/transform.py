"""Bronze -> canonical Silver transformations (Spark, native functions only; no Python UDFs).

Policy (ADR 0007):
- Records of different sources become one canonical entity **only** through a reliable
  explicit key: the PNCP control number (procurement), the PNCP control number + PNCP item
  number (item), and item + result sequence (award). Never by description, value, date,
  buyer or any similarity. Without such a key, records stay distinct
  (``comprasgov:legacy:<id_compra>``, ``comprasgov:modern:<idCompra>``...).
- When PNCP and Compras.gov.br describe the same entity, PNCP (the national source of record)
  wins for every shared field; a PNCP null is filled by a semantically equivalent Compras
  field; a disagreement is kept in provenance and counted as a conflict, never hidden.
- Two records of one source claiming the same canonical key, or children whose own
  cross-source key contradicts their parent, are identity conflicts: a quality gate.
- Canonical IDs: sha256("<entity>|<ID_SCHEME>|<canonical_key>").
- Natural persons (``tipoPessoa = PF``) never enter the canonical supplier dimension; awards
  keep only the supplier type. CPF and names stay in Raw/Bronze.
"""

from collections.abc import Sequence
from dataclasses import dataclass
from functools import reduce

from pyspark.sql import Column, DataFrame, Window
from pyspark.sql import functions as F

from procurement_intel.silver.keys import canonical_id
from procurement_intel.silver.registry import build_registry, strip_embedded_cpf
from procurement_intel.silver.schemas import silver_schema

PNCP = "pncp"
COMPRASGOV = "comprasgov"
# Precedence: lower wins for shared fields.
RANK = {PNCP: 0, COMPRASGOV: 1}

COMPRAS_BASE = "https://dadosabertos.compras.gov.br"

PROVENANCE_FIELDS = (
    "source_system",
    "source_entity",
    "source_key",
    "source_record_hash",
    "source_run_id",
    "endpoint_family_or_file",
    "raw_artifact",
    "raw_sha256",
    "fetched_at",
    "source_updated_at",
    "access_method",
)


def latest(df: DataFrame) -> DataFrame:
    """One row per source key: the latest version (source update, then fetch) across runs."""
    order = [
        F.col("source_updated_at").desc_nulls_last(),
        F.col("fetched_at").desc_nulls_last(),
        F.col("run_id").desc(),
        F.col("record_hash").desc(),
    ]
    window = Window.partitionBy("source_key").orderBy(*order)
    return df.withColumn("_rn", F.row_number().over(window)).where("_rn = 1").drop("_rn")


def _prov(source_system: str, source_entity: str, access_method: Column | None = None) -> Column:
    return F.struct(
        F.lit(source_system).alias("source_system"),
        F.lit(source_entity).alias("source_entity"),
        F.col("source_key").alias("source_key"),
        F.col("record_hash").alias("source_record_hash"),
        F.col("run_id").alias("source_run_id"),
        F.col("endpoint_family").alias("endpoint_family_or_file"),
        F.col("raw_artifact").alias("raw_artifact"),
        F.col("raw_sha256").alias("raw_sha256"),
        F.col("fetched_at").alias("fetched_at"),
        F.col("source_updated_at").alias("source_updated_at"),
        (access_method if access_method is not None else F.lit("api")).alias("access_method"),
    )


def _blank_null(column: Column) -> Column:
    return F.when(F.trim(column) == "", F.lit(None)).otherwise(F.trim(column))


def normalize_text(column: Column) -> Column:
    """Conservative, deterministic: trim, collapse whitespace, lower case. Nothing else."""
    return F.lower(F.trim(F.regexp_replace(column, r"\s+", " ")))


def normalize_unit(column: Column) -> Column:
    """Lexical only (trim, collapse whitespace, upper case). No unit conversion."""
    return F.upper(F.trim(F.regexp_replace(column, r"\s+", " ")))


def buyer_key(cnpj: Column, unit_code: Column) -> Column:
    """A buyer is the procuring unit of an entity, identified by official codes only."""
    unit = _blank_null(unit_code)
    return (
        F.when(cnpj.isNull(), F.lit(None))
        .when(unit.isNull(), F.concat(F.lit("entity:"), cnpj))
        .otherwise(F.concat(F.lit("unit:"), cnpj, F.lit(":"), unit))
    )


def supplier_type(tipo_pessoa: Column) -> Column:
    """PJ / PF / PE as published, OTHER for any other code, null when the source gives none
    (a null is filled by the other source during the merge; UNKNOWN only in the output)."""
    code = F.upper(F.trim(tipo_pessoa))
    return (
        F.when(code.isin("PJ", "PF", "PE"), code)
        .when(code.isNull() | (code == ""), F.lit(None).cast("string"))
        .otherwise(F.lit("OTHER"))
    )


def supplier_key(kind: Column, identifier: Column) -> Column:
    """Only an unequivocal CNPJ (legal-person type and 14 digits) yields a canonical supplier."""
    digits = F.trim(identifier)
    return F.when((kind == "PJ") & digits.rlike(r"^[0-9]{14}$"), F.concat(F.lit("cnpj:"), digits))


def item_type(material_or_service: Column) -> Column:
    code = F.upper(F.trim(material_or_service))
    return F.when(code == "M", F.lit("material")).when(code == "S", F.lit("service"))


def catalog_code(kind: Column, code: Column) -> Column:
    """``M:<codigo>`` / ``S:<codigo>``: the prefix keeps CATMAT and CATSER codes apart."""
    return (
        F.when(code.isNull(), F.lit(None))
        .when(kind == "material", F.concat(F.lit("M:"), code.cast("string")))
        .when(kind == "service", F.concat(F.lit("S:"), code.cast("string")))
    )


def record_hash(columns: Sequence[str]) -> Column:
    return F.sha2(F.to_json(F.struct(*[F.col(c) for c in columns])), 256)


@dataclass
class Merged:
    entity: DataFrame  # one row per canonical key with resolved fields
    provenance: DataFrame  # one row per contributing source record
    value_conflicts: DataFrame  # entity, canonical_key, field, values, severity
    fills: DataFrame  # entity, canonical_key, field, filled_from
    identity_conflicts: DataFrame  # entity, canonical_key, rule, detail


def merge_sources(
    entity: str,
    candidates: DataFrame,
    fields: Sequence[str],
    compare: dict[str, Column] | None = None,
    identity_fields: Sequence[str] = (),
) -> Merged:
    """Resolve candidates (columns: canonical_key, rank, prov, *fields) into one row per key.

    - PNCP (rank 0) wins field by field; a null is filled by the next source's value.
    - Two different non-null values of a field (in the compared form ``compare[field]``,
      default the value itself) are a value conflict, except for ``identity_fields``, where
      they are an identity conflict.
    - More than one record of the same source for a key is an identity conflict.
    """
    compare = compare or {}
    by_source = Window.partitionBy("canonical_key", "rank")
    counted = candidates.withColumn("_n", F.count(F.lit(1)).over(by_source))
    duplicates = (
        counted.where("_n > 1")
        .groupBy("canonical_key")
        .agg(F.sort_array(F.collect_set("prov.source_key")).alias("keys"))
        .select(
            F.lit(entity).alias("entity"),
            "canonical_key",
            F.lit("duplicate_source_records").alias("rule"),
            F.concat_ws(",", "keys").alias("detail"),
        )
    )
    one = (
        counted.withColumn("_rn", F.row_number().over(by_source.orderBy(F.col("prov.source_key"))))
        .where("_rn = 1")
        .drop("_rn", "_n")
    )
    per_key = Window.partitionBy("canonical_key").orderBy("rank")
    whole = per_key.rowsBetween(Window.unboundedPreceding, Window.unboundedFollowing)
    resolved = one.select(
        "*",
        *[F.first(n, ignorenulls=True).over(whole).alias(f"_r_{n}") for n in fields],
        *[F.first(n).over(whole).alias(f"_p_{n}") for n in fields],
        F.size(F.collect_set("prov.source_system").over(whole)).alias("_systems"),
        F.first("prov.source_system").over(whole).alias("_primary_system"),
        F.row_number().over(per_key).alias("_rn"),
    ).cache()
    head = resolved.where("_rn = 1")
    entity_df = head.select(
        "canonical_key",
        *[F.col(f"_r_{n}").alias(n) for n in fields],
        F.col("_primary_system").alias("source_system"),
        F.col("_systems").cast("int").alias("source_count"),
    )

    # Field-level comparison in one pass: one row per (key, field, source).
    long = resolved.select(
        "canonical_key",
        "rank",
        F.col("prov.source_system").alias("source_system"),
        F.explode(
            F.array(
                *[
                    F.struct(
                        F.lit(n).alias("field"),
                        F.col(n).cast("string").alias("value"),
                        (compare[n] if n in compare else F.col(n)).cast("string").alias("cmp"),
                    )
                    for n in fields
                ]
            )
        ).alias("f"),
    )
    compared = long.groupBy("canonical_key", F.col("f.field").alias("field")).agg(
        F.countDistinct("f.cmp").alias("_distinct"),
        F.to_json(
            F.sort_array(
                F.collect_list(F.struct("rank", "source_system", F.col("f.value").alias("value")))
            )
        ).alias("values"),
    )
    differing = compared.where("_distinct > 1")
    identity_set = list(identity_fields) or [""]
    value_conflicts = differing.where(~F.col("field").isin(identity_set)).select(
        F.lit(entity).alias("entity"),
        "canonical_key",
        "field",
        "values",
        F.lit("warning").alias("severity"),
    )
    identity = duplicates.unionByName(
        differing.where(F.col("field").isin(identity_set)).select(
            F.lit(entity).alias("entity"),
            "canonical_key",
            F.concat(F.lit("cross_source_"), "field", F.lit("_mismatch")).alias("rule"),
            F.col("field").alias("detail"),
        )
    )
    fills = (
        head.select(
            "canonical_key",
            F.explode(
                F.array(
                    *[
                        F.when(F.col(f"_p_{n}").isNull() & F.col(f"_r_{n}").isNotNull(), F.lit(n))
                        for n in fields
                    ]
                )
            ).alias("field"),
        )
        .where(F.col("field").isNotNull())
        .select(F.lit(entity).alias("entity"), "canonical_key", "field")
    )
    return Merged(
        entity=entity_df,
        provenance=resolved.select("canonical_key", "prov"),
        value_conflicts=value_conflicts,
        fills=fills,
        identity_conflicts=identity,
    )


def provenance_rows(entity: str, frame: DataFrame, id_column: str = "canonical_key") -> DataFrame:
    """source_provenance rows from (canonical_key, prov) pairs."""
    return frame.select(
        F.lit(entity).alias("entity_type"),
        canonical_id(entity, F.col(id_column)).alias("canonical_id"),
        F.col(id_column).alias("canonical_key"),
        *[F.col(f"prov.{name}").alias(name) for name in PROVENANCE_FIELDS],
    ).distinct()  # a record contributing twice to one entity yields one row (deterministic)


@dataclass
class SilverFrames:
    entities: dict[str, DataFrame]
    value_conflicts: DataFrame
    fills: DataFrame
    identity_conflicts: DataFrame


def build_silver(bronze: dict[tuple[str, str], DataFrame]) -> SilverFrames:
    """All canonical entities from the latest Bronze version of every source record.

    ``bronze`` also holds the CNPJ registry scan under ``("cnpj", <entity>)`` (empty frames
    when the build has no registry input)."""

    # Cached: every canonical entity reads several of these.
    b = {key: latest(df).cache() for key, df in bronze.items() if key[0] != "cnpj"}
    registry = build_registry({entity: df for (src, entity), df in bronze.items() if src == "cnpj"})
    pncp_proc = b[(PNCP, "procurements")]
    pncp_items = b[(PNCP, "procurement_items")]
    pncp_results = b[(PNCP, "item_results")]
    pncp_contracts = b[(PNCP, "contracts")]
    cg_proc = b[(COMPRASGOV, "modern_procurements")]
    cg_items = b[(COMPRASGOV, "modern_items")]
    cg_results = b[(COMPRASGOV, "modern_results")]
    lg_proc = b[(COMPRASGOV, "legacy_procurements")]
    lg_items = b[(COMPRASGOV, "legacy_items")]
    cat_mat = b[(COMPRASGOV, "catalog_material_items")]
    cat_srv = b[(COMPRASGOV, "catalog_service_items")]
    access = F.col("access_method")

    # ---------------------------------------------------------------- procurement
    proc_fields = [
        "pncp_control_number",
        "buyer_key",
        "procurement_number",
        "process_number",
        "modality_code",
        "modality_code_system",
        "modality_name",
        "status",
        "object_description",
        "additional_info",
        "dispute_mode_name",
        "legal_basis_name",
        "is_price_registration",
        "estimated_total_value",
        "awarded_total_value",
        "publication_at",
        "opening_at",
        "closing_at",
        "source_url",
    ]
    pncp_proc_c = pncp_proc.select(
        F.concat(F.lit("pncp:"), "numeroControlePNCP").alias("canonical_key"),
        F.lit(RANK[PNCP]).alias("rank"),
        F.col("numeroControlePNCP").alias("pncp_control_number"),
        buyer_key(F.col("orgaoEntidade_cnpj"), F.col("unidadeOrgao_codigoUnidade")).alias(
            "buyer_key"
        ),
        _blank_null(F.col("numeroCompra")).alias("procurement_number"),
        _blank_null(F.col("processo")).alias("process_number"),
        F.col("modalidadeId").alias("modality_code"),
        F.lit("pncp").alias("modality_code_system"),
        F.col("modalidadeNome").alias("modality_name"),
        F.col("situacaoCompraNome").alias("status"),
        _blank_null(F.col("objetoCompra")).alias("object_description"),
        _blank_null(F.col("informacaoComplementar")).alias("additional_info"),
        F.col("modoDisputaNome").alias("dispute_mode_name"),
        F.col("amparoLegal_nome").alias("legal_basis_name"),
        F.col("srp").alias("is_price_registration"),
        F.col("valorTotalEstimado").alias("estimated_total_value"),
        F.col("valorTotalHomologado").alias("awarded_total_value"),
        F.col("dataPublicacaoPncp").alias("publication_at"),
        F.col("dataAberturaProposta").alias("opening_at"),
        F.col("dataEncerramentoProposta").alias("closing_at"),
        F.concat(
            F.lit("https://pncp.gov.br/api/consulta/v1/orgaos/"),
            "orgaoEntidade_cnpj",
            F.lit("/compras/"),
            F.col("anoCompra").cast("string"),
            F.lit("/"),
            F.col("sequencialCompra").cast("string"),
        ).alias("source_url"),
        F.col("source_updated_at").alias("_updated"),
        _prov(PNCP, "procurements").alias("prov"),
    )
    cg_proc_c = cg_proc.select(
        F.when(
            F.col("pncp_control_number").isNotNull(),
            F.concat(F.lit("pncp:"), "pncp_control_number"),
        )
        .otherwise(F.concat(F.lit("comprasgov:modern:"), "idCompra"))
        .alias("canonical_key"),
        F.lit(RANK[COMPRASGOV]).alias("rank"),
        F.col("pncp_control_number"),
        buyer_key(F.col("orgaoEntidadeCnpj"), F.col("unidadeOrgaoCodigoUnidade")).alias(
            "buyer_key"
        ),
        _blank_null(F.col("numeroCompra")).alias("procurement_number"),
        _blank_null(F.col("processo")).alias("process_number"),
        F.col("modalidadeIdPncp").alias("modality_code"),
        F.when(F.col("modalidadeIdPncp").isNotNull(), F.lit("pncp")).alias("modality_code_system"),
        F.col("modalidadeNome").alias("modality_name"),
        F.col("situacaoCompraNomePncp").alias("status"),
        _blank_null(F.col("objetoCompra")).alias("object_description"),
        _blank_null(F.col("informacaoComplementar")).alias("additional_info"),
        F.col("modoDisputaNomePncp").alias("dispute_mode_name"),
        F.col("amparoLegalNome").alias("legal_basis_name"),
        F.col("srp").alias("is_price_registration"),
        F.col("valorTotalEstimado").alias("estimated_total_value"),
        F.col("valorTotalHomologado").alias("awarded_total_value"),
        F.col("dataPublicacaoPncp").alias("publication_at"),
        F.col("dataAberturaPropostaPncp").alias("opening_at"),
        F.col("dataEncerramentoPropostaPncp").alias("closing_at"),
        F.concat(
            F.lit(
                f"{COMPRAS_BASE}/modulo-contratacoes/1.1_consultarContratacoes_PNCP_14133_Id"
                "?tipo=idCompra&codigo="
            ),
            "idCompra",
        ).alias("source_url"),
        F.col("source_updated_at").alias("_updated"),
        _prov(COMPRASGOV, "modern_procurements", access).alias("prov"),
    )
    lg_proc_c = lg_proc.select(
        F.concat(F.lit("comprasgov:legacy:"), "id_compra").alias("canonical_key"),
        F.lit(RANK[COMPRASGOV]).alias("rank"),
        F.lit(None).cast("string").alias("pncp_control_number"),
        F.concat(F.lit("comprasgov:uasg:"), F.col("uasg").cast("string")).alias("buyer_key"),
        F.col("numero_aviso").cast("string").alias("procurement_number"),
        _blank_null(F.col("numero_processo")).alias("process_number"),
        F.col("modalidade").alias("modality_code"),
        F.lit("siasg_legacy").alias("modality_code_system"),
        F.col("nome_modalidade").alias("modality_name"),
        F.col("situacao_aviso").alias("status"),
        _blank_null(F.col("objeto")).alias("object_description"),
        # informacoes_gerais is kept only in source_extra_json (not modelled in Bronze).
        F.lit(None).cast("string").alias("additional_info"),
        F.lit(None).cast("string").alias("dispute_mode_name"),
        F.lit(None).cast("string").alias("legal_basis_name"),
        F.lit(None).cast("boolean").alias("is_price_registration"),
        F.col("valor_estimado_total").alias("estimated_total_value"),
        F.col("valor_homologado_total").alias("awarded_total_value"),
        F.col("data_publicacao").cast("timestamp_ntz").alias("publication_at"),
        F.col("data_abertura_proposta").cast("timestamp_ntz").alias("opening_at"),
        F.lit(None).cast("timestamp_ntz").alias("closing_at"),
        F.concat(
            F.lit(f"{COMPRAS_BASE}/modulo-legado/1.1_consultarLicitacao_Id?id_compra="),
            "id_compra",
        ).alias("source_url"),
        F.col("source_updated_at").alias("_updated"),
        _prov(COMPRASGOV, "legacy_procurements", access).alias("prov"),
    )
    proc_candidates = pncp_proc_c.unionByName(cg_proc_c).unionByName(lg_proc_c).cache()
    proc = merge_sources(
        "procurement",
        proc_candidates,
        proc_fields,
        compare={
            "procurement_number": F.upper(F.trim(F.col("procurement_number"))),
            "process_number": F.upper(F.trim(F.col("process_number"))),
            "modality_name": normalize_text(F.col("modality_name")),
            "status": normalize_text(F.col("status")),
            "object_description": normalize_text(F.col("object_description")),
            "additional_info": normalize_text(F.col("additional_info")),
            "dispute_mode_name": normalize_text(F.col("dispute_mode_name")),
            "legal_basis_name": normalize_text(F.col("legal_basis_name")),
            # Each source has its own record URL by nature: not a conflict.
            "source_url": F.lit(0),
        },
        identity_fields=("pncp_control_number",),
    )
    # The latest source update seen for the entity (any source), not only the primary's.
    latest_update = proc_candidates.groupBy("canonical_key").agg(
        F.max("_updated").alias("source_updated_at")
    )
    procurement = (
        proc.entity.join(latest_update, "canonical_key")
        .withColumn("procurement_id", canonical_id("procurement", F.col("canonical_key")))
        .withColumn(
            "buyer_id",
            F.when(F.col("buyer_key").isNotNull(), canonical_id("buyer", F.col("buyer_key"))),
        )
    )

    # ---------------------------------------------------------------- items
    item_fields = [
        "procurement_key",
        "source_item_number",
        "item_type",
        "catalog_code",
        "description_raw",
        "quantity",
        "unit_raw",
        "estimated_unit_price",
        "estimated_total_price",
    ]
    pncp_items_c = pncp_items.select(
        F.concat(
            F.lit("pncp:"),
            "procurement_control_number",
            F.lit("#item="),
            F.col("numeroItem").cast("string"),
        ).alias("canonical_key"),
        F.lit(RANK[PNCP]).alias("rank"),
        F.concat(F.lit("pncp:"), "procurement_control_number").alias("procurement_key"),
        F.col("numeroItem").alias("source_item_number"),
        item_type(F.col("materialOuServico")).alias("item_type"),
        # PNCP's catalogue code is not tied to CATMAT/CATSER in the contract: not linked.
        F.lit(None).cast("string").alias("catalog_code"),
        F.col("descricao").alias("description_raw"),
        F.col("quantidade").alias("quantity"),
        F.col("unidadeMedida").alias("unit_raw"),
        F.col("valorUnitarioEstimado").alias("estimated_unit_price"),
        F.col("valorTotal").alias("estimated_total_price"),
        F.lit(None).cast("string").alias("_own_control"),
        _prov(PNCP, "procurement_items").alias("prov"),
    )
    # Compras items reach their procurement through idCompra (explicit relation), and the
    # procurement's control number gives the PNCP identity; numeroItemPncp gives the item.
    cg_parent = cg_proc_c.select(
        F.col("prov.source_key").alias("idCompra"), F.col("canonical_key").alias("_parent_key")
    )
    cg_items_j = cg_items.join(cg_parent, "idCompra", "left")
    # A Compras item whose own control number contradicts its parent procurement's cannot be
    # placed with confidence: it is excluded from Silver and reported (ADR 0007, amended).
    item_contradicts_parent = F.coalesce(
        F.col("pncp_control_number").isNotNull()
        & F.col("_parent_key").isNotNull()
        & (F.col("_parent_key") != F.concat(F.lit("pncp:"), "pncp_control_number")),
        F.lit(False),
    )
    item_identity = cg_items_j.where(item_contradicts_parent).select(
        F.lit("procurement_item").alias("entity"),
        F.concat(F.lit("comprasgov:modern:"), "idCompraItem").alias("canonical_key"),
        F.lit("item_control_differs_from_parent").alias("rule"),
        F.col("pncp_control_number").alias("detail"),
    )
    excluded_items = cg_items_j.where(item_contradicts_parent).select(
        F.col("idCompraItem").alias("_excluded_item")
    )
    cg_items_j = cg_items_j.where(~item_contradicts_parent)
    cg_item_type = item_type(F.col("materialOuServico"))
    cg_items_c = cg_items_j.select(
        F.when(
            F.col("_parent_key").startswith("pncp:") & F.col("numeroItemPncp").isNotNull(),
            F.concat("_parent_key", F.lit("#item="), F.col("numeroItemPncp").cast("string")),
        )
        .otherwise(F.concat(F.lit("comprasgov:modern:"), "idCompraItem"))
        .alias("canonical_key"),
        F.lit(RANK[COMPRASGOV]).alias("rank"),
        F.col("_parent_key").alias("procurement_key"),
        F.coalesce("numeroItemPncp", "numeroItemCompra").alias("source_item_number"),
        cg_item_type.alias("item_type"),
        catalog_code(cg_item_type, F.col("codItemCatalogo")).alias("catalog_code"),
        F.col("descricaoResumida").alias("description_raw"),
        F.col("quantidade").alias("quantity"),
        F.col("unidadeMedida").alias("unit_raw"),
        F.col("valorUnitarioEstimado").alias("estimated_unit_price"),
        F.col("valorTotal").alias("estimated_total_price"),
        F.col("pncp_control_number").alias("_own_control"),
        _prov(COMPRASGOV, "modern_items", access).alias("prov"),
    )
    lg_parent = lg_proc_c.select(
        F.col("prov.source_key").alias("id_compra"), F.col("canonical_key").alias("_parent_key")
    )
    lg_items_j = lg_items.join(lg_parent, "id_compra", "left")
    lg_item_type = F.when(F.col("codigo_item_material").isNotNull(), F.lit("material")).when(
        F.col("codigo_item_servico").isNotNull(), F.lit("service")
    )
    lg_items_c = lg_items_j.select(
        F.concat(F.lit("comprasgov:legacy:"), "id_compra_item").alias("canonical_key"),
        F.lit(RANK[COMPRASGOV]).alias("rank"),
        F.col("_parent_key").alias("procurement_key"),
        F.col("numero_item_licitacao").alias("source_item_number"),
        lg_item_type.alias("item_type"),
        catalog_code(lg_item_type, F.coalesce("codigo_item_material", "codigo_item_servico")).alias(
            "catalog_code"
        ),
        F.coalesce(
            _blank_null(F.col("descricao_item")),
            _blank_null(F.col("nome_material")),
            _blank_null(F.col("nome_servico")),
        ).alias("description_raw"),
        F.col("quantidade").alias("quantity"),
        F.col("unidade").alias("unit_raw"),
        # "valor_estimado" is documented only as "Valor estimado" (unit or total is not
        # stated): no price is derived from it.
        F.lit(None).cast("decimal(38,10)").alias("estimated_unit_price"),
        F.lit(None).cast("decimal(38,10)").alias("estimated_total_price"),
        F.lit(None).cast("string").alias("_own_control"),
        _prov(COMPRASGOV, "legacy_items", access).alias("prov"),
    )
    item_candidates = pncp_items_c.unionByName(cg_items_c).unionByName(lg_items_c).cache()
    items = merge_sources(
        "procurement_item",
        item_candidates,
        item_fields,
        compare={
            "description_raw": normalize_text(F.col("description_raw")),
            "unit_raw": normalize_unit(F.col("unit_raw")),
        },
        identity_fields=("procurement_key",),
    )
    procurement_item = (
        items.entity.withColumn("item_id", canonical_id("procurement_item", F.col("canonical_key")))
        .withColumn(
            "procurement_id",
            F.when(
                F.col("procurement_key").isNotNull(),
                canonical_id("procurement", F.col("procurement_key")),
            ),
        )
        .withColumn("description_normalized", normalize_text(F.col("description_raw")))
        .withColumn("unit_normalized", normalize_unit(F.col("unit_raw")))
    )

    # ---------------------------------------------------------------- awards
    award_fields = [
        "item_key",
        "supplier_key",
        "supplier_type",
        "result_sequence",
        "awarded_quantity",
        "awarded_unit_price",
        "awarded_total_price",
        "result_date",
        "status",
    ]
    pncp_type = supplier_type(F.col("tipoPessoa"))
    pncp_results_c = pncp_results.select(
        F.concat(
            F.lit("pncp:"),
            "parent_source_key",
            F.lit("#result="),
            F.col("sequencialResultado").cast("string"),
        ).alias("canonical_key"),
        F.lit(RANK[PNCP]).alias("rank"),
        F.concat(F.lit("pncp:"), "parent_source_key").alias("item_key"),
        supplier_key(pncp_type, F.col("niFornecedor")).alias("supplier_key"),
        pncp_type.alias("supplier_type"),
        F.col("sequencialResultado").alias("result_sequence"),
        F.col("quantidadeHomologada").alias("awarded_quantity"),
        F.col("valorUnitarioHomologado").alias("awarded_unit_price"),
        F.col("valorTotalHomologado").alias("awarded_total_price"),
        F.col("dataResultado").alias("result_date"),
        F.col("situacaoCompraItemResultadoNome").alias("status"),
        F.col("nomeRazaoSocialFornecedor").alias("_supplier_name"),
        _prov(PNCP, "item_results").alias("prov"),
    )
    cg_item_keys = cg_items_j.select(
        F.col("source_key").alias("idCompraItem"),
        F.col("idCompra").alias("_item_id_compra"),
        F.col("_parent_key").alias("_item_parent_key"),
    ).join(
        cg_items_c.select(
            F.col("prov.source_key").alias("idCompraItem"),
            F.col("canonical_key").alias("_item_key"),
            F.col("source_item_number").alias("_item_number"),
        ),
        "idCompraItem",
    )
    cg_results_j = cg_results.join(cg_item_keys, "idCompraItem", "left").join(
        excluded_items, F.col("idCompraItem") == F.col("_excluded_item"), "left"
    )
    # A Compras result whose own identity (PNCP item number, PNCP control number, idCompra)
    # contradicts the item it points to through idCompraItem, or whose item was excluded,
    # is excluded from Silver and reported, like the item rule above.
    result_key_for_report = F.concat(F.lit("comprasgov:modern:"), "idCompraItem")
    result_rules = (
        (
            "result_item_number_differs_from_item",
            F.col("numeroItemPncp").isNotNull()
            & F.col("_item_number").isNotNull()
            & (F.col("numeroItemPncp") != F.col("_item_number")),
            F.col("numeroItemPncp"),
        ),
        (
            "result_control_differs_from_item",
            F.col("pncp_control_number").isNotNull()
            & F.col("_item_parent_key").isNotNull()
            & (F.col("_item_parent_key") != F.concat(F.lit("pncp:"), "pncp_control_number")),
            F.col("pncp_control_number"),
        ),
        (
            "result_idcompra_differs_from_item",
            F.col("_item_id_compra").isNotNull() & (F.col("idCompra") != F.col("_item_id_compra")),
            F.col("idCompra"),
        ),
        (
            "result_item_excluded",
            F.col("_excluded_item").isNotNull(),
            F.col("idCompraItem"),
        ),
    )
    result_identity = reduce(
        DataFrame.unionByName,
        [
            cg_results_j.where(F.coalesce(condition, F.lit(False))).select(
                F.lit("award_result").alias("entity"),
                result_key_for_report.alias("canonical_key"),
                F.lit(rule).alias("rule"),
                detail.cast("string").alias("detail"),
            )
            for rule, condition, detail in result_rules
        ],
    )
    result_contradicts = reduce(
        lambda a, b: a | b, [F.coalesce(c, F.lit(False)) for _, c, _ in result_rules]
    )
    cg_results_j = cg_results_j.where(~result_contradicts).drop("_excluded_item")
    cg_type = supplier_type(F.col("tipoPessoa"))
    cg_results_c = cg_results_j.select(
        F.concat(
            F.coalesce("_item_key", F.concat(F.lit("comprasgov:modern:"), "idCompraItem")),
            F.lit("#result="),
            F.col("sequencialResultado").cast("string"),
        ).alias("canonical_key"),
        F.lit(RANK[COMPRASGOV]).alias("rank"),
        F.col("_item_key").alias("item_key"),
        supplier_key(cg_type, F.col("niFornecedor")).alias("supplier_key"),
        cg_type.alias("supplier_type"),
        F.col("sequencialResultado").alias("result_sequence"),
        F.col("quantidadeHomologada").alias("awarded_quantity"),
        F.col("valorUnitarioHomologado").alias("awarded_unit_price"),
        F.col("valorTotalHomologado").alias("awarded_total_price"),
        F.col("dataResultadoPncp").alias("result_date"),
        F.col("situacaoCompraItemResultadoNome").alias("status"),
        F.col("nomeRazaoSocialFornecedor").alias("_supplier_name"),
        _prov(COMPRASGOV, "modern_results", access).alias("prov"),
    )
    # Legacy: the item's winner is explicit ("CNPJ Vencedor" / "CPF Vencedor"); the source
    # publishes no awarded price, so none is set.
    lg_cnpj = F.trim(F.col("cnpj_fornecedor"))
    lg_type = F.when(lg_cnpj.rlike(r"^[0-9]{14}$"), F.lit("PJ")).when(
        _blank_null(F.col("cpf_vencedor")).isNotNull(), F.lit("PF")
    )
    lg_winners_c = lg_items.where(lg_type.isNotNull()).select(
        F.concat(F.lit("comprasgov:legacy:"), "id_compra_item", F.lit("#winner")).alias(
            "canonical_key"
        ),
        F.lit(RANK[COMPRASGOV]).alias("rank"),
        F.concat(F.lit("comprasgov:legacy:"), "id_compra_item").alias("item_key"),
        supplier_key(lg_type, lg_cnpj).alias("supplier_key"),
        lg_type.alias("supplier_type"),
        F.lit(None).cast("bigint").alias("result_sequence"),
        F.lit(None).cast("decimal(38,10)").alias("awarded_quantity"),
        F.lit(None).cast("decimal(38,10)").alias("awarded_unit_price"),
        F.lit(None).cast("decimal(38,10)").alias("awarded_total_price"),
        F.lit(None).cast("date").alias("result_date"),
        F.lit(None).cast("string").alias("status"),
        F.when(lg_type == "PJ", F.col("nome_fornecedor")).alias("_supplier_name"),
        _prov(COMPRASGOV, "legacy_items", access).alias("prov"),
    )
    award_candidates = pncp_results_c.unionByName(cg_results_c).unionByName(lg_winners_c).cache()
    awards = merge_sources(
        "award_result",
        award_candidates.drop("_supplier_name"),
        award_fields,
        compare={"status": normalize_text(F.col("status"))},
        # Who won a given result is identity-level: sources that disagree block the build.
        identity_fields=("item_key", "supplier_key", "supplier_type"),
    )
    award_result = (
        awards.entity.withColumn("award_id", canonical_id("award_result", F.col("canonical_key")))
        .withColumn("supplier_type", F.coalesce("supplier_type", F.lit("UNKNOWN")))
        .withColumn(
            "item_id",
            F.when(
                F.col("item_key").isNotNull(), canonical_id("procurement_item", F.col("item_key"))
            ),
        )
        .withColumn(
            "supplier_id",
            F.when(
                F.col("supplier_key").isNotNull(), canonical_id("supplier", F.col("supplier_key"))
            ),
        )
        # The award's procurement is its item's (never re-derived from other fields).
        .join(
            procurement_item.select(F.col("item_id").alias("_iid"), "procurement_id"),
            F.col("item_id") == F.col("_iid"),
            "left",
        )
        .drop("_iid")
    )

    # ---------------------------------------------------------------- contracts (PNCP only)
    contract_type = supplier_type(F.col("tipoPessoa"))
    contracts_c = pncp_contracts.select(
        F.concat(F.lit("pncp:"), "numeroControlePNCP").alias("canonical_key"),
        F.col("numeroControlePNCP").alias("pncp_control_number"),
        F.concat(F.lit("pncp:"), "procurement_control_number").alias("procurement_key"),
        buyer_key(F.col("orgaoEntidade_cnpj"), F.col("unidadeOrgao_codigoUnidade")).alias(
            "buyer_key"
        ),
        supplier_key(contract_type, F.col("niFornecedor")).alias("supplier_key"),
        F.coalesce(contract_type, F.lit("UNKNOWN")).alias("supplier_type"),
        F.col("numeroContratoEmpenho").alias("contract_number"),
        F.col("tipoContrato_nome").alias("contract_type_name"),
        _blank_null(F.col("objetoContrato")).alias("object_description"),
        F.col("dataAssinatura").alias("signed_at"),
        F.col("dataVigenciaInicio").alias("start_date"),
        F.col("dataVigenciaFim").alias("end_date"),
        F.col("valorInicial").alias("initial_value"),
        F.col("valorGlobal").alias("global_value"),
        F.col("valorAcumulado").alias("accumulated_value"),
        F.col("dataPublicacaoPncp").alias("publication_at"),
        F.col("source_updated_at"),
        F.lit(PNCP).alias("source_system"),
        F.lit(1).alias("source_count"),
        F.col("nomeRazaoSocialFornecedor").alias("_supplier_name"),
        _prov(PNCP, "contracts").alias("prov"),
    )
    contract = (
        contracts_c.withColumn("contract_id", canonical_id("contract", F.col("canonical_key")))
        .withColumn("procurement_id", canonical_id("procurement", F.col("procurement_key")))
        .withColumn(
            "buyer_id",
            F.when(F.col("buyer_key").isNotNull(), canonical_id("buyer", F.col("buyer_key"))),
        )
        .withColumn(
            "supplier_id",
            F.when(
                F.col("supplier_key").isNotNull(), canonical_id("supplier", F.col("supplier_key"))
            ),
        )
    )

    # ---------------------------------------------------------------- supplier (legal persons)
    supplier_sources = (
        award_candidates.where(F.col("supplier_key").isNotNull())
        .select("supplier_key", "rank", F.col("_supplier_name").alias("name"), "prov")
        .unionByName(
            contracts_c.where(F.col("supplier_key").isNotNull()).select(
                "supplier_key",
                F.lit(RANK[PNCP]).alias("rank"),
                F.col("_supplier_name").alias("name"),
                "prov",
            )
        )
    )
    # A trailing CPF in an individual entrepreneur's name never enters Silver (ADR 0008).
    supplier, supplier_variants = _dimension(
        supplier_sources, "supplier_key", {"name": strip_embedded_cpf(F.col("name"))}, "supplier"
    )
    supplier = supplier.withColumn("cnpj", F.substring(F.col("canonical_key"), 6, 14))

    # ---------------------------------------------------------------- buyer
    buyer_sources = (
        pncp_proc.select(
            buyer_key(F.col("orgaoEntidade_cnpj"), F.col("unidadeOrgao_codigoUnidade")).alias(
                "buyer_key"
            ),
            F.lit(RANK[PNCP]).alias("rank"),
            F.col("orgaoEntidade_cnpj").alias("entity_cnpj"),
            F.col("orgaoEntidade_razaoSocial").alias("entity_name"),
            _blank_null(F.col("unidadeOrgao_codigoUnidade")).alias("unit_code"),
            F.col("unidadeOrgao_nomeUnidade").alias("unit_name"),
            F.col("unidadeOrgao_ufSigla").alias("uf"),
            F.col("unidadeOrgao_municipioNome").alias("municipality_name"),
            _blank_null(F.col("unidadeOrgao_codigoIbge")).alias("ibge_code"),
            F.col("orgaoEntidade_esferaId").alias("sphere_code"),
            F.col("orgaoEntidade_poderId").alias("power_code"),
            _prov(PNCP, "procurements").alias("prov"),
        )
        .unionByName(
            pncp_contracts.select(
                buyer_key(F.col("orgaoEntidade_cnpj"), F.col("unidadeOrgao_codigoUnidade")).alias(
                    "buyer_key"
                ),
                F.lit(RANK[PNCP]).alias("rank"),
                F.col("orgaoEntidade_cnpj").alias("entity_cnpj"),
                F.col("orgaoEntidade_razaoSocial").alias("entity_name"),
                _blank_null(F.col("unidadeOrgao_codigoUnidade")).alias("unit_code"),
                F.lit(None).cast("string").alias("unit_name"),
                F.col("unidadeOrgao_ufSigla").alias("uf"),
                F.lit(None).cast("string").alias("municipality_name"),
                _blank_null(F.col("unidadeOrgao_codigoIbge")).alias("ibge_code"),
                F.lit(None).cast("string").alias("sphere_code"),
                F.lit(None).cast("string").alias("power_code"),
                _prov(PNCP, "contracts").alias("prov"),
            )
        )
        .unionByName(
            cg_proc.select(
                buyer_key(F.col("orgaoEntidadeCnpj"), F.col("unidadeOrgaoCodigoUnidade")).alias(
                    "buyer_key"
                ),
                F.lit(RANK[COMPRASGOV]).alias("rank"),
                F.col("orgaoEntidadeCnpj").alias("entity_cnpj"),
                F.col("orgaoEntidadeRazaoSocial").alias("entity_name"),
                _blank_null(F.col("unidadeOrgaoCodigoUnidade")).alias("unit_code"),
                F.col("unidadeOrgaoNomeUnidade").alias("unit_name"),
                F.col("unidadeOrgaoUfSigla").alias("uf"),
                F.col("unidadeOrgaoMunicipioNome").alias("municipality_name"),
                F.col("unidadeOrgaoCodigoIbge").cast("string").alias("ibge_code"),
                F.col("orgaoEntidadeEsferaId").alias("sphere_code"),
                F.col("orgaoEntidadePoderId").alias("power_code"),
                _prov(COMPRASGOV, "modern_procurements", access).alias("prov"),
            )
        )
        .unionByName(
            lg_proc.select(
                F.concat(F.lit("comprasgov:uasg:"), F.col("uasg").cast("string")).alias(
                    "buyer_key"
                ),
                F.lit(RANK[COMPRASGOV]).alias("rank"),
                F.lit(None).cast("string").alias("entity_cnpj"),
                F.lit(None).cast("string").alias("entity_name"),
                F.col("uasg").cast("string").alias("unit_code"),
                F.lit(None).cast("string").alias("unit_name"),
                F.lit(None).cast("string").alias("uf"),
                # codigo_municipio_uasg is not documented as an IBGE code: not mapped.
                F.lit(None).cast("string").alias("municipality_name"),
                F.lit(None).cast("string").alias("ibge_code"),
                F.lit(None).cast("string").alias("sphere_code"),
                F.lit(None).cast("string").alias("power_code"),
                _prov(COMPRASGOV, "legacy_procurements", access).alias("prov"),
            )
        )
        .where(F.col("buyer_key").isNotNull())
    )
    buyer, buyer_variants = _dimension(
        buyer_sources,
        "buyer_key",
        {
            "entity_cnpj": F.col("entity_cnpj"),
            "entity_name": F.col("entity_name"),
            "unit_code": F.col("unit_code"),
            "unit_name": F.col("unit_name"),
            "uf": F.col("uf"),
            "municipality_name": F.col("municipality_name"),
            "ibge_code": F.col("ibge_code"),
            "sphere_code": F.col("sphere_code"),
            "power_code": F.col("power_code"),
        },
        "buyer",
    )

    # ---------------------------------------------------------------- catalogue
    catalog_item = (
        cat_mat.select(
            F.concat(F.lit("M:"), F.col("codigoItem").cast("string")).alias("catalog_code"),
            F.lit("material").alias("item_type"),
            F.col("codigoItem").alias("code"),
            F.col("descricaoItem").alias("description"),
            F.col("codigoGrupo").alias("group_code"),
            F.col("nomeGrupo").alias("group_name"),
            F.col("codigoClasse").alias("class_code"),
            F.col("nomeClasse").alias("class_name"),
            F.col("codigoPdm").alias("pdm_code"),
            F.col("nomePdm").alias("pdm_name"),
            F.lit(None).cast("bigint").alias("section_code"),
            F.lit(None).cast("string").alias("section_name"),
            F.lit(None).cast("bigint").alias("division_code"),
            F.lit(None).cast("string").alias("division_name"),
            F.lit(None).cast("bigint").alias("subclass_code"),
            F.lit(None).cast("string").alias("subclass_name"),
            F.col("codigo_ncm").alias("ncm_code"),
            F.lit(None).cast("bigint").alias("cpc_code"),
            F.col("statusItem").alias("status_active"),
            F.col("itemSustentavel").alias("sustainable"),
            F.col("source_updated_at"),
            _prov(COMPRASGOV, "catalog_material_items", access).alias("prov"),
        )
        .unionByName(
            cat_srv.select(
                F.concat(F.lit("S:"), F.col("codigoServico").cast("string")).alias("catalog_code"),
                F.lit("service").alias("item_type"),
                F.col("codigoServico").alias("code"),
                F.col("nomeServico").alias("description"),
                F.col("codigoGrupo").alias("group_code"),
                F.col("nomeGrupo").alias("group_name"),
                F.col("codigoClasse").alias("class_code"),
                F.col("nomeClasse").alias("class_name"),
                F.lit(None).cast("bigint").alias("pdm_code"),
                F.lit(None).cast("string").alias("pdm_name"),
                F.col("codigoSecao").alias("section_code"),
                F.col("nomeSecao").alias("section_name"),
                F.col("codigoDivisao").alias("division_code"),
                F.col("nomeDivisao").alias("division_name"),
                F.col("codigoSubclasse").alias("subclass_code"),
                F.col("nomeSubclasse").alias("subclass_name"),
                F.lit(None).cast("string").alias("ncm_code"),
                F.col("codigoCpc").alias("cpc_code"),
                F.col("statusServico").alias("status_active"),
                F.lit(None).cast("boolean").alias("sustainable"),
                F.col("source_updated_at"),
                _prov(COMPRASGOV, "catalog_service_items", access).alias("prov"),
            )
        )
        .withColumn("catalog_item_id", canonical_id("catalog_item", F.col("catalog_code")))
        .withColumn("canonical_key", F.col("catalog_code"))
        # A catalogue entry may accept several supply/measure units (1:N per PDM/service):
        # no single intrinsic unit is chosen.
        .withColumn("unit", F.lit(None).cast("string"))
        .withColumn("source_system", F.lit(COMPRASGOV))
        .withColumn("source_count", F.lit(1))
    )

    # ---------------------------------------------------------------- provenance
    provenance = reduce(
        DataFrame.unionByName,
        [
            provenance_rows("procurement", proc.provenance),
            provenance_rows("procurement_item", items.provenance),
            provenance_rows("award_result", awards.provenance),
            provenance_rows("contract", contracts_c.select("canonical_key", "prov")),
            provenance_rows(
                "supplier",
                supplier_sources.select(F.col("supplier_key").alias("canonical_key"), "prov"),
            ),
            provenance_rows(
                "buyer", buyer_sources.select(F.col("buyer_key").alias("canonical_key"), "prov")
            ),
            provenance_rows("catalog_item", catalog_item.select("canonical_key", "prov")),
            provenance_rows("company", registry["company_provenance"]),
            provenance_rows("establishment", registry["establishment_provenance"]),
        ],
    )

    entities = {
        "procurement": _finalize(procurement, "procurement"),
        "procurement_item": _finalize(procurement_item, "procurement_item"),
        "award_result": _finalize(award_result, "award_result"),
        "contract": _finalize(contract, "contract"),
        "supplier": _finalize(supplier, "supplier"),
        "buyer": _finalize(buyer, "buyer"),
        "catalog_item": _finalize(catalog_item, "catalog_item"),
        "company": _finalize(registry["company"], "company"),
        "establishment": _finalize(registry["establishment"], "establishment"),
        "source_provenance": provenance,
    }
    identity = reduce(
        DataFrame.unionByName,
        [
            proc.identity_conflicts,
            items.identity_conflicts,
            item_identity,
            awards.identity_conflicts,
            result_identity,
        ],
    )
    return SilverFrames(
        entities=entities,
        value_conflicts=reduce(
            DataFrame.unionByName,
            [
                proc.value_conflicts,
                items.value_conflicts,
                awards.value_conflicts,
                supplier_variants,
                buyer_variants,
                registry["duplicates"].select(
                    F.when(F.col("source_entity") == "establishments", F.lit("establishment"))
                    .otherwise(F.lit("company"))
                    .alias("entity"),
                    F.col("key").alias("canonical_key"),
                    F.concat(F.lit("registry_duplicate_"), "source_entity").alias("field"),
                    F.lit(None).cast("string").alias("values"),
                    F.lit("warning").alias("severity"),
                ),
            ],
        ),
        fills=reduce(DataFrame.unionByName, [proc.fills, items.fills, awards.fills]),
        identity_conflicts=identity,
    )


def _dimension(
    sources: DataFrame, key: str, attributes: dict[str, Column], entity: str
) -> tuple[DataFrame, DataFrame]:
    """A dimension from many source records per key: attributes by precedence (PNCP first,
    then the latest source update, then the source key), variants reported as diagnostics."""
    order = [
        F.col("rank"),
        F.col("prov.source_updated_at").desc_nulls_last(),
        F.col("prov.source_entity"),
        F.col("prov.source_key"),
    ]
    ordered = Window.partitionBy(key).orderBy(*order)
    whole = ordered.rowsBetween(Window.unboundedPreceding, Window.unboundedFollowing)
    values = sources.select(
        key, "rank", "prov", *[column.alias(f"_v_{name}") for name, column in attributes.items()]
    )
    frame = values.select(
        "*",
        *[F.first(f"_v_{n}", ignorenulls=True).over(whole).alias(n) for n in attributes],
        *[
            F.size(F.collect_set(normalize_text(F.col(f"_v_{n}"))).over(whole)).alias(f"_n_{n}")
            for n in attributes
        ],
        F.first("prov.source_system").over(whole).alias("source_system"),
        F.size(F.collect_set("prov.source_system").over(whole)).cast("int").alias("source_count"),
        F.row_number().over(ordered).alias("_rn"),
    ).where("_rn = 1")
    result = frame.select(
        F.col(key).alias("canonical_key"), *attributes, "source_system", "source_count"
    ).withColumn(f"{entity}_id", canonical_id(entity, F.col("canonical_key")))
    variants = (
        frame.select(
            F.col(key).alias("canonical_key"),
            F.explode(F.array(*[F.when(F.col(f"_n_{n}") > 1, F.lit(n)) for n in attributes])).alias(
                "field"
            ),
        )
        .where(F.col("field").isNotNull())
        .select(
            F.lit(entity).alias("entity"),
            "canonical_key",
            "field",
            F.lit(None).cast("string").alias("values"),
            F.lit("info").alias("severity"),
        )
    )
    return result, variants


def _finalize(df: DataFrame, entity: str) -> DataFrame:
    """Project to the Silver schema (column order and types) and add the record hash."""
    schema = silver_schema(entity)
    content = [f for f in schema.fields if f.name != "canonical_record_hash"]
    projected = df.select(*[F.col(f.name).cast(f.dataType).alias(f.name) for f in content])
    return projected.withColumn(
        "canonical_record_hash", record_hash([f.name for f in content])
    ).select(*schema.fieldNames())
