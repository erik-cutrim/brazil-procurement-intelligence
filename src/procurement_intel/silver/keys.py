"""Canonical IDs: ``sha256("<entity>|<ID_SCHEME>|<canonical_key>")`` (ADR 0007)."""

from pyspark.sql import Column
from pyspark.sql import functions as F

from procurement_intel.silver import ID_SCHEME


def canonical_id(entity: str, key: Column) -> Column:
    return F.sha2(F.concat_ws("|", F.lit(entity), F.lit(ID_SCHEME), key), 256)
