"""Builds small in-memory Bronze inputs (real Bronze schemas) for Silver policy tests."""

from datetime import UTC, datetime
from decimal import Decimal
from typing import Any

from pyspark.sql import DataFrame, SparkSession

from procurement_intel.silver.build import BRONZE_SCHEMAS, spark_ddl

FETCHED = datetime(2026, 9, 19, 12, 0, tzinfo=UTC)
# Source timestamps are local and naive (timestamp_ntz), as PNCP/Compras publish them.
UPDATED = datetime.fromisoformat("2026-09-18T10:00:00")
PUBLISHED = datetime.fromisoformat("2026-09-18T09:00:00")


def provenance(source: str, key: str, *, parent: str | None = None, **extra: Any) -> dict[str, Any]:
    row: dict[str, Any] = {
        "source_system": source,
        "source_key": key,
        "parent_source_key": parent,
        "endpoint_family": "fixture",
        "request_fingerprint": "f" * 64,
        "run_id": "t",
        "raw_artifact": f"raw/source={source}/run_id=t/x.json",
        "raw_sha256": "a" * 64,
        "fetched_at": FETCHED,
        "source_updated_at": UPDATED,
        "record_hash": f"h-{key}",
    }
    if source == "comprasgov":
        row["access_method"] = "api"
    row.update(extra)
    return row


def pncp_procurement(control: str, **fields: Any) -> dict[str, Any]:
    cnpj, rest = control.split("-1-")
    seq, year = rest.split("/")
    row = provenance(
        "pncp", control, pncp_control_number=control, procurement_control_number=control
    )
    row.update(
        numeroControlePNCP=control,
        orgaoEntidade_cnpj=cnpj,
        orgaoEntidade_razaoSocial="ORGAO SINTETICO",
        unidadeOrgao_codigoUnidade="90001",
        anoCompra=int(year),
        sequencialCompra=int(seq),
        numeroCompra="N1",
        processo="P1",
        modalidadeId=8,
        modalidadeNome="Dispensa",
        situacaoCompraNome="Divulgada no PNCP",
        objetoCompra="Objeto sintético",
        valorTotalEstimado=Decimal("100"),
        dataPublicacaoPncp=PUBLISHED,
    )
    row.update(fields)
    return row


def compras_procurement(id_compra: str, control: str | None, **fields: Any) -> dict[str, Any]:
    row = provenance("comprasgov", id_compra, pncp_control_number=control)
    row.update(
        idCompra=id_compra,
        numeroControlePNCP=control,
        orgaoEntidadeCnpj=control.split("-")[0] if control else "99000000000999",
        unidadeOrgaoCodigoUnidade="90001",
        numeroCompra="N1",
        processo="P1",
        modalidadeIdPncp=8,
        modalidadeNome="Dispensa",
        situacaoCompraNomePncp="Divulgada no PNCP",
        objetoCompra="Objeto sintético",
        valorTotalEstimado=Decimal("100"),
        dataPublicacaoPncp=PUBLISHED,
    )
    row.update(fields)
    return row


def pncp_item(control: str, numero: int, **fields: Any) -> dict[str, Any]:
    key = f"{control}#item={numero}"
    row = provenance("pncp", key, parent=control, procurement_control_number=control)
    row.update(
        numeroItem=numero,
        descricao="Item sintético",
        materialOuServico="M",
        quantidade=Decimal("1"),
        unidadeMedida="UN",
        valorUnitarioEstimado=Decimal("10"),
        valorTotal=Decimal("10"),
        temResultado=True,
    )
    row.update(fields)
    return row


def compras_item(
    id_compra: str, suffix: str, numero: int | None, control: str | None, **fields: Any
) -> dict[str, Any]:
    key = f"{id_compra}{suffix}"
    row = provenance("comprasgov", key, parent=id_compra, pncp_control_number=control)
    row.update(
        idCompra=id_compra,
        idCompraItem=key,
        numeroControlePNCPCompra=control,
        idContratacaoPNCP=control,
        numeroItemPncp=numero,
        descricaoResumida="Item sintético",
        materialOuServico="M",
        quantidade=Decimal("1"),
        unidadeMedida="UN",
        valorUnitarioEstimado=Decimal("10"),
        valorTotal=Decimal("10"),
    )
    row.update(fields)
    return row


def pncp_result(control: str, numero: int, seq: int, ni: str, tipo: str) -> dict[str, Any]:
    parent = f"{control}#item={numero}"
    row = provenance(
        "pncp", f"{parent}#resultado={seq}", parent=parent, procurement_control_number=control
    )
    row.update(
        numeroItem=numero,
        sequencialResultado=seq,
        niFornecedor=ni,
        tipoPessoa=tipo,
        nomeRazaoSocialFornecedor="NOME SINTETICO",
        quantidadeHomologada=Decimal("1"),
        valorUnitarioHomologado=Decimal("9"),
        valorTotalHomologado=Decimal("9"),
    )
    return row


def compras_result(
    item_key: str, id_compra: str, numero: int, seq: int, ni: str, tipo: str, control: str
) -> dict[str, Any]:
    row = provenance(
        "comprasgov", f"{item_key}#resultado={seq}", parent=item_key, pncp_control_number=control
    )
    row.update(
        idCompra=id_compra,
        idCompraItem=item_key,
        numeroControlePNCPCompra=control,
        numeroItemPncp=numero,
        sequencialResultado=seq,
        niFornecedor=ni,
        tipoPessoa=tipo,
        nomeRazaoSocialFornecedor="NOME SINTETICO",
        quantidadeHomologada=Decimal("1"),
        valorUnitarioHomologado=Decimal("9"),
        valorTotalHomologado=Decimal("9"),
    )
    return row


def legacy_item(id_compra: str, suffix: str, **fields: Any) -> dict[str, Any]:
    key = f"{id_compra}{suffix}"
    row = provenance("comprasgov", key, parent=id_compra)
    row.update(id_compra=id_compra, id_compra_item=key, numero_item_licitacao=1, descricao_item="x")
    row.update(fields)
    return row


def legacy_procurement(id_compra: str) -> dict[str, Any]:
    row = provenance("comprasgov", id_compra)
    row.update(id_compra=id_compra, uasg=990030, modalidade=5, data_publicacao=PUBLISHED.date())
    return row


def catalog_row(kind: str, code: int) -> dict[str, Any]:
    prefix = "M" if kind == "material" else "S"
    row = provenance("comprasgov", f"{prefix}:{code}")
    if kind == "material":
        row.update(codigoItem=code, descricaoItem=f"MATERIAL {code}")
    else:
        row.update(codigoServico=code, nomeServico=f"SERVICO {code}")
    return row


def bronze_frames(
    spark: SparkSession, rows: dict[tuple[str, str], list[dict[str, Any]]]
) -> dict[tuple[str, str], DataFrame]:
    frames = {}
    for key, schema in BRONZE_SCHEMAS.items():
        names = [field.name for field in schema]
        data = [tuple(row.get(name) for name in names) for row in rows.get(key, [])]
        frames[key] = spark.createDataFrame(data, spark_ddl(schema))
    return frames
