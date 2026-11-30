"""Canonical Silver (Stage 3): PNCP and Compras.gov.br Bronze integrated into canonical
entities with deterministic IDs, detailed cross-source provenance and quality gates.

Batch only, on local Spark (ADR 0006). Nothing here serves online requests.
"""

# Version of the Silver schemas below; a change of any column or type bumps it.
SCHEMA_VERSION = "silver-v2"
# Version of the canonical ID scheme: id = sha256("<entity>|<ID_SCHEME>|<canonical_key>").
# Changing the key format or the hash input is a new scheme, never a silent change.
ID_SCHEME = "v1"
