"""Primitives shared by Raw, Bronze and run state: atomic writes, hashing, canonical JSON."""

import hashlib
import json
import os
import tempfile
from collections.abc import Mapping, Sequence
from decimal import Decimal
from pathlib import Path
from typing import Any


def sha256_hex(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(1 << 20), b""):
            digest.update(chunk)
    return digest.hexdigest()


def atomic_write_bytes(path: Path, data: bytes) -> None:
    """Write `data` to `path` so readers never observe a partial file.

    The bytes go to a temporary file in the same directory, are fsynced, and the
    temporary file is renamed over `path` (atomic on POSIX filesystems).
    """
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp_name = tempfile.mkstemp(prefix=f".{path.name}.", suffix=".tmp", dir=path.parent)
    try:
        with os.fdopen(fd, "wb") as handle:
            handle.write(data)
            handle.flush()
            os.fsync(handle.fileno())
        Path(tmp_name).replace(path)
    except BaseException:
        Path(tmp_name).unlink(missing_ok=True)
        raise


def atomic_write_json(path: Path, payload: Any) -> None:
    text = json.dumps(payload, ensure_ascii=False, indent=2, sort_keys=True, default=str)
    atomic_write_bytes(path, (text + "\n").encode("utf-8"))


def loads_source_json(data: bytes) -> Any:
    """Parse source JSON keeping decimal numbers exact (no binary floats)."""
    return json.loads(data, parse_float=Decimal)


def canonical_json(value: Any) -> str:
    """Deterministic JSON text: sorted keys, no whitespace, decimals as written by the source.

    Used for hashing only. Decimals are emitted as JSON numbers with their original
    textual precision (e.g. ``905.00`` stays ``905.00``).
    """
    if value is None:
        return "null"
    if value is True:
        return "true"
    if value is False:
        return "false"
    if isinstance(value, int):
        return str(value)
    if isinstance(value, Decimal):
        if not value.is_finite():
            raise ValueError(f"non-finite number cannot be canonicalised: {value}")
        return str(value)
    if isinstance(value, float):
        raise TypeError("floats are not canonicalised; parse source JSON with loads_source_json")
    if isinstance(value, str):
        return json.dumps(value, ensure_ascii=False)
    if isinstance(value, Mapping):
        items = sorted(value.items(), key=lambda item: str(item[0]))
        return (
            "{"
            + ",".join(
                f"{json.dumps(str(k), ensure_ascii=False)}:{canonical_json(v)}" for k, v in items
            )
            + "}"
        )
    if isinstance(value, Sequence):
        return "[" + ",".join(canonical_json(v) for v in value) + "]"
    raise TypeError(f"unsupported type for canonical JSON: {type(value).__name__}")


def canonical_hash(value: Any) -> str:
    return sha256_hex(canonical_json(value).encode("utf-8"))
