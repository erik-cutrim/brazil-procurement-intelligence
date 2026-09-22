"""Contract tests: the executable PNCP contracts against committed fixtures (no network)."""

import copy
import json
from pathlib import Path
from typing import Any

import pytest
from pncp_testkit import SAMPLE

from procurement_intel.ingestion.files import loads_source_json
from procurement_intel.ingestion.pncp.contracts import (
    Contract,
    ItemResult,
    Modalidade,
    Procurement,
    ProcurementItem,
    ProcurementKey,
    SourceContractError,
    item_key,
    parse_array,
    parse_envelope,
    result_key,
    safe_preview,
    validate_record,
)


def load(name: str) -> Any:
    return loads_source_json((SAMPLE / name).read_bytes())


def test_listing_page_envelope_and_records() -> None:
    envelope = parse_envelope(load("publicacao_m8_p1.json"), endpoint="publicacao")
    assert (envelope.numeroPagina, envelope.totalPaginas, envelope.paginasRestantes) == (1, 2, 1)
    assert envelope.totalRegistros == 4
    records = [validate_record(Procurement, raw) for raw in envelope.data]
    assert all(record is not None and not violations for record, violations, _ in records)


def test_multiple_pages_are_consistent() -> None:
    first = parse_envelope(load("publicacao_m8_p1.json"), endpoint="publicacao")
    last = parse_envelope(load("publicacao_m8_p2.json"), endpoint="publicacao")
    assert first.totalPaginas == last.totalPaginas == 2
    assert last.paginasRestantes == 0


def test_zero_result_page_is_a_204_route_without_body() -> None:
    routes = json.loads((SAMPLE / "routes.json").read_text())["routes"]
    empty = [r for r in routes if r["params"].get("codigoModalidadeContratacao") == "3"]
    assert empty[0]["responses"] == [{"status": 204}]
    zero = parse_envelope(
        {
            "data": [],
            "totalRegistros": 0,
            "totalPaginas": 0,
            "numeroPagina": 1,
            "paginasRestantes": 0,
            "empty": True,
        },
        endpoint="publicacao",
    )
    assert zero.data == []


def test_procurement_shape_and_identity() -> None:
    raw = load("publicacao_m6_p1.json")["data"][0]
    record, violations, drift = validate_record(Procurement, raw)
    assert record is not None and violations == [] and drift == []
    assert record.key == ProcurementKey("99000000000303", 2026, 3)
    assert record.key.control_number == record.numeroControlePNCP == "99000000000303-1-000003/2026"
    assert str(record.valorTotalHomologado) == "91250.40"
    assert record.dataPublicacaoPncp.tzinfo is None
    assert ProcurementKey.parse(record.numeroControlePNCP) == record.key


def test_items_with_and_without_results() -> None:
    items = parse_array(load("itens_p2_page1.json"), endpoint="itens")
    parsed = [validate_record(ProcurementItem, raw)[0] for raw in items]
    assert [(i.numeroItem, i.temResultado) for i in parsed if i] == [(1, False), (2, True)]


def test_result_list() -> None:
    results = parse_array(load("resultados_p2_i2.json"), endpoint="resultados")
    parsed = [validate_record(ItemResult, raw)[0] for raw in results]
    assert [(r.sequencialResultado, r.tipoPessoa) for r in parsed if r] == [(1, "PJ"), (2, "PF")]


def test_contracts_populated_and_empty() -> None:
    envelope = parse_envelope(load("contratos_p1.json"), endpoint="contratos")
    contract, violations, _ = validate_record(Contract, envelope.data[0])
    assert contract is not None and violations == []
    assert contract.numeroControlePNCP == "99000000000101-2-000001/2026"
    assert contract.tipoContrato is not None and contract.tipoContrato.nome == "Empenho"

    not_found = load("contratos_404_no_contract.json")
    assert not_found["message"] == "Não há contrato publicado no PNCP para esta contratação."


def test_modalidade_domain_entries() -> None:
    entries = [validate_record(Modalidade, raw)[0] for raw in load("modalidades.json")]
    assert [(m.id, m.statusAtivo) for m in entries if m] == [(3, True), (6, True), (8, True)]


def test_additive_unknown_field_is_accepted_and_reported() -> None:
    raw = load("publicacao_m8_p1.json")["data"][0]
    record, violations, drift = validate_record(Procurement, raw)
    assert record is not None and violations == []
    assert drift == ["campoExperimental"]

    nested = copy.deepcopy(raw)
    del nested["campoExperimental"]
    nested["orgaoEntidade"]["novoCampo"] = 1
    assert validate_record(Procurement, nested)[2] == ["orgaoEntidade.novoCampo"]


def test_documented_but_unmodelled_fields_are_not_drift() -> None:
    raw = load("contratos_p1.json")["data"][0]
    assert "orgaoParteEnvolvida" in raw  # documented in api/pncp RecuperarContratoDTO
    assert validate_record(Contract, raw)[2] == []


def test_missing_required_field_is_a_violation() -> None:
    raw = load("publicacao_m8_p2.json")["data"][1]
    record, violations, _ = validate_record(Procurement, raw)
    assert record is None
    assert [(v.rule, v.field, v.value_preview) for v in violations] == [
        ("missing", "objetoCompra", None)
    ]


def test_wrong_type_is_a_violation_with_safe_preview() -> None:
    raw = load("itens_p3_page1.json")[0]
    record, violations, _ = validate_record(ProcurementItem, raw)
    assert record is None
    assert (violations[0].rule, violations[0].field) == ("decimal_parsing", "quantidade")
    assert violations[0].value_preview == "'muitos'"


def test_code_fields_accept_the_live_integer_and_the_documented_string() -> None:
    raw = load("publicacao_m6_p1.json")["data"][0]
    as_string = {**raw, "situacaoCompraId": "1"}
    assert validate_record(Procurement, raw)[0] is not None
    record = validate_record(Procurement, as_string)[0]
    assert record is not None and record.situacaoCompraId == 1


def test_inconsistent_control_number_is_rejected() -> None:
    raw = {**load("publicacao_m6_p1.json")["data"][0], "sequencialCompra": 4}
    record, violations, _ = validate_record(Procurement, raw)
    assert record is None
    assert violations[0].rule == "value_error"


def test_timestamps_with_offset_are_rejected() -> None:
    raw = {**load("publicacao_m6_p1.json")["data"][0], "dataPublicacaoPncp": "2026-09-18T14:00:00Z"}
    assert validate_record(Procurement, raw)[0] is None


@pytest.mark.parametrize(
    "payload",
    [
        {"items": []},
        {
            "data": {},
            "totalRegistros": 0,
            "totalPaginas": 0,
            "numeroPagina": 1,
            "paginasRestantes": 0,
        },
        {
            "data": [],
            "totalRegistros": "x",
            "totalPaginas": 0,
            "numeroPagina": 1,
            "paginasRestantes": 0,
        },
        [],
    ],
)
def test_malformed_envelope_fails(payload: Any) -> None:
    with pytest.raises(SourceContractError):
        parse_envelope(payload, endpoint="publicacao")


def test_non_array_item_payload_fails() -> None:
    with pytest.raises(SourceContractError):
        parse_array({"data": []}, endpoint="itens")


def test_non_object_record_is_a_violation() -> None:
    record, violations, _ = validate_record(Procurement, "not an object")
    assert record is None and violations[0].rule == "not_an_object"


def test_natural_keys() -> None:
    control = "99000000000101-1-000011/2026"
    assert item_key(control, 3) == f"{control}#item=3"
    assert result_key(control, 3, 2) == f"{control}#item=3#resultado=2"
    with pytest.raises(ValueError, match="control number"):
        ProcurementKey.parse("99000000000101-2-000011/2026")


def test_personal_identifiers_are_redacted_in_previews() -> None:
    assert safe_preview("niFornecedor", "99999999999") == "<redacted str len=11>"
    assert safe_preview("x.nomeRazaoSocialFornecedor", "Nome") == "<redacted str len=4>"
    assert safe_preview("quantidade", "a" * 200) is not None
    assert len(safe_preview("quantidade", "a" * 200) or "") == 80


def test_fixtures_contain_no_real_identifiers() -> None:
    text = "\n".join(p.read_text(encoding="utf-8") for p in Path(SAMPLE).glob("*.json"))
    for cnpj in {
        m for m in json.loads(json.dumps(text)).split('"') if m.isdigit() and len(m) == 14
    }:
        assert cnpj.startswith("99"), cnpj
    assert "SINTETIC" in text
