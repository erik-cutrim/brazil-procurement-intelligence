"""Source-contract building blocks shared by every source (PNCP, Compras.gov.br).

Policy (applies to every source):
- Only fields the project uses are modelled and typed; they are the contract.
- Other fields the publisher documents (``KNOWN_FIELDS``) are accepted and preserved untyped.
- Anything else is schema drift: accepted, preserved and reported, never silently dropped.
- A record that breaks a modelled field (missing, wrong type, inconsistent key) is quarantined.
- A page whose envelope is structurally invalid fails the run.
"""

import re
from dataclasses import dataclass
from datetime import datetime
from decimal import Decimal
from typing import Annotated, Any, ClassVar

from pydantic import (
    AfterValidator,
    BaseModel,
    ConfigDict,
    Field,
    StringConstraints,
    ValidationError,
)

# PNCP control number of a procurement: CNPJ(14)-1-sequencial(6)/ano. Compras.gov.br
# publishes the same number for procurements it sends to PNCP.
PROCUREMENT_CONTROL_RE = re.compile(r"^(?P<cnpj>\d{14})-1-(?P<seq>\d{6})/(?P<year>\d{4})$")
CONTRACT_CONTROL_RE = re.compile(r"^(?P<cnpj>\d{14})-2-(?P<seq>\d{6})/(?P<year>\d{4})$")

# Fields that may identify natural persons (CPF, names of suppliers or of the civil servant
# who registered a record): their values are never echoed into quarantine previews.
SENSITIVE_FIELDS = frozenset(
    {
        # PNCP
        "niFornecedor",
        "nomeRazaoSocialFornecedor",
        "niFornecedorSubContratado",
        "nomeFornecedorSubContratado",
        "usuarioNome",
        # Compras.gov.br (API and CSV names)
        "codFornecedor",
        "nomeFornecedor",
        "cnpj_fornecedor",
        "nome_fornecedor",
        "cpf_vencedor",
        "cpfVencedor",
        "nome_vencedor_pf",
        "nome_responsavel",
        "ni_fornecedor",
        "nome_razao_social_fornecedor",
        "cod_fornecedor",
        "usuario_nome",
    }
)


class SourceContractError(Exception):
    """A response is structurally unusable (e.g. malformed envelope). Fails the run."""


def _naive(value: datetime) -> datetime:
    # Both sources publish Brasília local timestamps without offset; an offset would be a
    # semantic change of the contract.
    if value.tzinfo is not None:
        raise ValueError("timestamp carries a UTC offset; source timestamps have none")
    return value


LocalDateTime = Annotated[datetime, AfterValidator(_naive)]
Amount = Annotated[Decimal, Field(max_digits=38, decimal_places=10)]
Cnpj = Annotated[str, StringConstraints(pattern=r"^\d{14}$")]
ProcurementControl = Annotated[str, StringConstraints(pattern=PROCUREMENT_CONTROL_RE.pattern)]
ContractControl = Annotated[str, StringConstraints(pattern=CONTRACT_CONTROL_RE.pattern)]


class SourceModel(BaseModel):
    model_config = ConfigDict(extra="allow", frozen=True)

    # Documented by the publisher but intentionally not modelled (kept in `source_extra_json`).
    KNOWN_FIELDS: ClassVar[frozenset[str]] = frozenset()

    def unknown_fields(self, prefix: str = "") -> list[str]:
        """Field paths not in the verified source schema (schema drift), including nested ones."""
        found = [
            f"{prefix}{name}" for name in (self.model_extra or {}) if name not in self.KNOWN_FIELDS
        ]
        for name in type(self).model_fields:
            value = getattr(self, name)
            if isinstance(value, SourceModel):
                found.extend(value.unknown_fields(f"{prefix}{name}."))
        return sorted(found)


@dataclass(frozen=True)
class Violation:
    rule: str
    field: str | None
    message: str
    value_preview: str | None


def safe_preview(field_path: str | None, value: Any) -> str | None:
    """Short, non-sensitive rendering of an offending value for the quarantine."""
    if value is None:
        return None
    leaf = (field_path or "").rsplit(".", 1)[-1]
    if leaf in SENSITIVE_FIELDS:
        return f"<redacted {type(value).__name__} len={len(str(value))}>"
    text = repr(value)
    return text if len(text) <= 80 else text[:77] + "..."


def validate_record[M: SourceModel](
    model: type[M], raw: Any
) -> tuple[M | None, list[Violation], list[str]]:
    """Validate one source record. Returns (model or None, violations, drift field paths)."""
    if not isinstance(raw, dict):
        return None, [Violation("not_an_object", None, "record is not a JSON object", None)], []
    try:
        record = model.model_validate(raw)
    except ValidationError as exc:
        violations = []
        for error in exc.errors(include_url=False):
            loc = ".".join(str(part) for part in error["loc"]) or None
            violations.append(
                Violation(
                    rule=error["type"],
                    field=loc,
                    message=error["msg"],
                    # No preview for a missing field, nor for a record-level rule (no field):
                    # its input is the whole record, which may hold personal data.
                    value_preview=None
                    if error["type"] == "missing" or loc is None
                    else safe_preview(loc, error.get("input")),
                )
            )
        return None, violations, []
    return record, [], record.unknown_fields()


def envelope_problems(exc: ValidationError) -> str:
    """Location and rule only: the message reaches the manifest and stdout, and the
    offending input may contain supplier (possibly natural-person) data."""
    return "; ".join(
        f"{'.'.join(str(part) for part in error['loc']) or '<root>'}: {error['type']}"
        for error in exc.errors(include_url=False, include_input=False)
    )


def parse_array(payload: Any, *, endpoint: str) -> list[Any]:
    if not isinstance(payload, list):
        raise SourceContractError(
            f"expected a JSON array from {endpoint}, got {type(payload).__name__}"
        )
    return payload


def procurement_control(cnpj: str, ano: int, sequencial: int) -> str:
    return f"{cnpj}-1-{sequencial:06d}/{ano}"
