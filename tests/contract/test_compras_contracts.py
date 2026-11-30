"""Contract tests: the executable Compras.gov.br contracts against committed fixtures."""

import copy
import json
from datetime import date, datetime
from decimal import Decimal
from typing import Any

import pytest
from comprasgov_testkit import CTRL1, ID1, SAMPLE

from procurement_intel.ingestion.comprasgov.contracts import (
    CatalogMaterialItem,
    CatalogServiceItem,
    LegacyItem,
    LegacyProcurement,
    ModernItem,
    ModernProcurement,
    ModernResult,
    catalog_key,
    modern_result_key,
    parse_envelope,
    require_complete,
)
from procurement_intel.ingestion.contracts import (
    SourceContractError,
    SourceModel,
    safe_preview,
    validate_record,
)
from procurement_intel.ingestion.files import loads_source_json


def records(name: str) -> list[Any]:
    payload = loads_source_json((SAMPLE / name).read_bytes())
    return list(payload["resultado"])


def test_every_fixture_envelope_has_the_generic_api_shape() -> None:
    for path in sorted(SAMPLE.glob("*.json")):
        if path.name == "routes.json":
            continue
        envelope = parse_envelope(loads_source_json(path.read_bytes()), endpoint=path.name)
        assert envelope.unknown_fields() == []
        assert envelope.totalRegistros >= len(envelope.resultado)


def test_valid_fixture_records_satisfy_their_contracts() -> None:
    pairs: list[tuple[type[SourceModel], str]] = [
        (ModernItem, "itens_p1.json"),
        (ModernResult, "resultados_p1.json"),
        (LegacyProcurement, "licitacoes_p1.json"),
        (LegacyItem, "itens_licitacao_l1.json"),
        (CatalogMaterialItem, "catmat_p1.json"),
        (CatalogMaterialItem, "catmat_p2.json"),
        (CatalogServiceItem, "catser_p1.json"),
    ]
    for model, name in pairs:
        for raw in records(name):
            record, violations, drift = validate_record(model, raw)
            assert record is not None, (name, violations)
            assert drift == [], (name, drift)


def test_modern_procurement_identity_is_checked_against_its_control_number() -> None:
    good, broken = records("contratacoes_m6_p1.json")
    record, _, _ = validate_record(ModernProcurement, good)
    assert record is not None and record.numeroControlePNCP == CTRL1
    assert record.idCompra == ID1
    record, violations, _ = validate_record(ModernProcurement, broken)
    assert record is None
    assert "numeroControlePNCP does not match" in violations[0].message


def test_children_must_not_carry_two_different_control_numbers() -> None:
    item = copy.deepcopy(records("itens_p1.json")[0])
    item["idContratacaoPNCP"] = "99000000000101-1-000099/2026"
    record, violations, _ = validate_record(ModernItem, item)
    assert record is None
    assert "differs" in violations[0].message


def test_observed_date_formats_are_accepted() -> None:
    item = records("itens_p1.json")[1]
    assert item["dataResultado"] == "2026-09-18 00:00:00.0000000"  # live format
    record, _, _ = validate_record(ModernItem, item)
    assert record is not None and record.dataResultado == date(2026, 9, 18)
    result = records("resultados_p1.json")[0]
    parsed, _, _ = validate_record(ModernResult, result)
    assert parsed is not None and parsed.dataResultadoPncp == date(2026, 9, 18)
    catalog = records("catmat_p1.json")[0]
    material, _, _ = validate_record(CatalogMaterialItem, catalog)
    assert material is not None
    assert material.dataHoraAtualizacao == datetime.fromisoformat("2021-10-16T09:43:08.030221")


def test_timestamps_with_an_offset_are_rejected() -> None:
    raw = dict(records("contratacoes_m6_p1.json")[0], dataPublicacaoPncp="2026-09-18T10:00:00Z")
    record, violations, _ = validate_record(ModernProcurement, raw)
    assert record is None
    assert violations[0].field == "dataPublicacaoPncp"


def test_code_fields_published_as_numbers_are_kept_as_text() -> None:
    raw = dict(records("itens_p1.json")[0], unidadeOrgaoCodigoUnidade=90012)
    record, _, _ = validate_record(ModernItem, raw)
    assert record is not None and record.unidadeOrgaoCodigoUnidade == "90012"


def test_money_stays_exact() -> None:
    # Source JSON is parsed with parse_float=Decimal: 47.9 never becomes a binary float.
    raw = records("itens_p1.json")[1]
    assert raw["valorUnitarioEstimado"] == Decimal("47.9")
    record, _, _ = validate_record(ModernItem, raw)
    assert record is not None and record.valorUnitarioEstimado == Decimal("47.9")
    assert json.loads('{"v": 47.9}', parse_float=Decimal)["v"] == record.valorUnitarioEstimado


def test_legacy_quirks_are_modelled_defensively() -> None:
    items = records("itens_licitacao_l1.json")
    for raw in items:
        record, _, _ = validate_record(LegacyItem, raw)
        assert record is not None
        assert record.decreto_7174 is False  # published as the string "false"
    both = dict(items[0], codigo_item_servico=12)
    record, violations, _ = validate_record(LegacyItem, both)
    assert record is None
    assert "both a material and a service" in violations[0].message


def test_unknown_fields_are_drift_and_documented_ones_are_not() -> None:
    raw = dict(records("contratacoes_m6_p1.json")[0], campoNovo=1)
    record, _, drift = validate_record(ModernProcurement, raw)
    assert record is not None
    assert drift == ["campoNovo"]
    assert "orgaoSubrogadoCnpj" in (record.model_extra or {})  # documented, preserved


def test_malformed_envelope_fails_without_echoing_values() -> None:
    with pytest.raises(SourceContractError) as error:
        parse_envelope({"resultado": "CPF 99999999999", "totalRegistros": 1}, endpoint="x")
    assert "99999999999" not in str(error.value)


def test_id_answers_must_be_complete() -> None:
    envelope = parse_envelope(
        {"resultado": [{}], "totalRegistros": 2, "totalPaginas": 1, "paginasRestantes": 0},
        endpoint="contratacao_itens",
    )
    with pytest.raises(SourceContractError, match="1 of 2"):
        require_complete(envelope, endpoint="contratacao_itens", key=ID1)
    # The legacy _Id answer carries totalPaginas 0 with one record (observed): accepted.
    legacy = parse_envelope(
        {"resultado": [{}], "totalRegistros": 1, "totalPaginas": 0, "paginasRestantes": 0},
        endpoint="legado_itens",
    )
    require_complete(legacy, endpoint="legado_itens", key="x")


def test_natural_keys_are_explicit_identifiers() -> None:
    assert modern_result_key(ID1 + "00002", 2) == f"{ID1}00002#resultado=2"
    assert catalog_key("M", 12345) == "M:12345"
    assert catalog_key("S", 12345) == "S:12345"
    assert catalog_key("M", 12345) != catalog_key("S", 12345)
    with pytest.raises(ValueError, match="kind"):
        catalog_key("X", 1)


@pytest.mark.parametrize(
    "field",
    [
        "niFornecedor",
        "nomeRazaoSocialFornecedor",
        "cpf_vencedor",
        "nome_vencedor_pf",
        "nome_responsavel",
        "cnpj_fornecedor",
        "ni_fornecedor",
        "usuario_nome",
    ],
)
def test_quarantine_previews_redact_personal_fields(field: str) -> None:
    preview = safe_preview(field, "99999999999")
    assert preview is not None and "99999999999" not in preview
