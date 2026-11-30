"""Which CNPJs the registry scan looks for: those the procurement sources reference.

Suppliers count only when the source declares a legal person (``tipoPessoa = PJ``) with a
14-digit identifier (the same rule as the canonical supplier, ADR 0007); buyers count
through the entity CNPJ. Reading Bronze (not Silver) keeps the scan independent of a
Silver build, so one Silver build can already join the registry (ADR 0008).
"""

import hashlib
from collections.abc import Iterable
from dataclasses import dataclass
from pathlib import Path

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

# (source, Bronze entity) -> [(CNPJ column, person-type column or None)]
REFERENCES: dict[tuple[str, str], list[tuple[str, str | None]]] = {
    ("pncp", "procurements"): [("orgaoEntidade_cnpj", None)],
    ("pncp", "item_results"): [("niFornecedor", "tipoPessoa")],
    ("pncp", "contracts"): [("niFornecedor", "tipoPessoa"), ("orgaoEntidade_cnpj", None)],
    ("comprasgov", "modern_procurements"): [("orgaoEntidadeCnpj", None)],
    ("comprasgov", "modern_results"): [("niFornecedor", "tipoPessoa")],
    ("comprasgov", "legacy_items"): [("cnpj_fornecedor", None)],
}


@dataclass(frozen=True)
class Scope:
    cnpjs: frozenset[str]  # 14 digits

    @property
    def roots(self) -> frozenset[str]:
        return frozenset(c[:8] for c in self.cnpjs)

    @property
    def digest(self) -> str:
        return hashlib.sha256("\n".join(sorted(self.cnpjs)).encode()).hexdigest()


def _cnpjs(table: pa.Table, column: str, kind: str | None) -> set[str]:
    values = pc.utf8_trim_whitespace(table[column])
    mask = pc.match_substring_regex(values, r"^[0-9]{14}$")
    if kind is not None:
        mask = pc.and_kleene(
            mask, pc.equal(pc.utf8_upper(pc.utf8_trim_whitespace(table[kind])), "PJ")
        )
    selected = pc.filter(values, pc.fill_null(mask, False))
    return {v for v in selected.to_pylist() if v is not None}


def referenced_cnpjs(data_root: Path, files: Iterable[tuple[str, str, str]]) -> Scope:
    """``files``: (source, Bronze entity, path relative to DATA_ROOT) of eligible runs."""
    found: set[str] = set()
    for source, entity, relative in files:
        for column, kind in REFERENCES.get((source, entity), []):
            columns = [column] if kind is None else [column, kind]
            found |= _cnpjs(pq.read_table(data_root / relative, columns=columns), column, kind)
    return Scope(frozenset(found))
