"""Raw layer: every source response is stored before any transformation.

Layout (under DATA_ROOT)::

    raw/source=<source>/run_id=<run_id>/endpoint=<family>/<fingerprint>.json       # body
    raw/source=<source>/run_id=<run_id>/endpoint=<family>/<fingerprint>.meta.json  # metadata

Artifacts are immutable within a run: the same request (same fingerprint) is stored
once and later reads are served from disk. The meta file is written last and acts as
the commit marker, so an interrupted write never leaves a half-registered artifact.

Responses the caller does not accept (e.g. an unexpected 4xx) are kept as evidence under
``raw/source=<s>/run_id=<run>/errors/endpoint=<family>/<fingerprint>.<n>.*``; they are
append-only and never reused, so resuming the run asks the source again.

Imported official files (e.g. Compras.gov.br CSV) are copied, not referenced, under
``raw/source=<s>/run_id=<run>/file=<dataset>/<filename>`` with a ``.meta.json`` sidecar
(SHA-256, size, declared origin URL, import time), written last as the commit marker.
"""

import logging
from collections.abc import Collection, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import datetime
from pathlib import Path
from typing import Literal, Protocol

from pydantic import BaseModel, ConfigDict

from procurement_intel.ingestion.files import (
    atomic_copy_file,
    atomic_write_bytes,
    atomic_write_json,
    canonical_hash,
    sha256_file,
    sha256_hex,
)
from procurement_intel.ingestion.http import HttpClient, HttpResponse

logger = logging.getLogger(__name__)

type ContextValue = str | int


class RawIntegrityError(Exception):
    """A stored Raw body does not match its recorded checksum."""


@dataclass(frozen=True)
class RequestSpec:
    endpoint_family: str
    url: str
    params: tuple[tuple[str, str], ...] = ()
    # Values that tie the response to its parent record (never sent to the source).
    context: Mapping[str, ContextValue] = field(default_factory=dict)

    @classmethod
    def make(
        cls,
        endpoint_family: str,
        url: str,
        params: Mapping[str, str | int] | None = None,
        context: Mapping[str, ContextValue] | None = None,
    ) -> "RequestSpec":
        normalized = tuple(sorted((k, str(v)) for k, v in (params or {}).items()))
        return cls(endpoint_family, url, normalized, dict(context or {}))

    @property
    def fingerprint(self) -> str:
        """Deterministic identity of the request: method, URL and sorted query parameters."""
        return canonical_hash({"method": "GET", "url": self.url, "params": list(self.params)})

    def params_dict(self) -> dict[str, str]:
        return dict(self.params)


class RawArtifact(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    format_version: Literal[1] = 1
    source: str
    run_id: str
    endpoint_family: str
    request_fingerprint: str
    method: Literal["GET"] = "GET"
    url: str
    params: dict[str, str]
    context: dict[str, ContextValue]
    http_status: int
    content_type: str | None
    fetched_at: datetime
    attempts: int
    sha256: str
    size_bytes: int
    body_path: str  # relative to DATA_ROOT


class RawFileArtifact(BaseModel):
    """An official file imported as-is (access method ``csv``)."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    format_version: Literal[1] = 1
    source: str
    run_id: str
    dataset: str
    filename: str
    original_path: str  # as given on the command line
    source_url: str | None  # declared official origin, if any (not downloaded by us)
    access_method: Literal["csv"] = "csv"
    imported_at: datetime
    sha256: str
    size_bytes: int
    body_path: str  # relative to DATA_ROOT

    @property
    def request_fingerprint(self) -> str:
        """Stable identity of the imported file within the run (for ``raw_digest``)."""
        return canonical_hash({"dataset": self.dataset, "file": self.filename})

    @property
    def endpoint_family(self) -> str:
        return f"csv:{self.dataset}"


class RawStore:
    def __init__(self, data_root: Path, source: str, run_id: str) -> None:
        self.data_root = data_root
        self.source = source
        self.run_id = run_id
        self.run_dir = data_root / "raw" / f"source={source}" / f"run_id={run_id}"

    def _meta_path(self, spec: RequestSpec) -> Path:
        return self.run_dir / f"endpoint={spec.endpoint_family}" / f"{spec.fingerprint}.meta.json"

    def load(self, spec: RequestSpec) -> tuple[RawArtifact, bytes] | None:
        meta_path = self._meta_path(spec)
        if not meta_path.exists():
            return None
        artifact = RawArtifact.model_validate_json(meta_path.read_bytes())
        return artifact, self.read_body(artifact)

    def read_body(self, artifact: RawArtifact) -> bytes:
        body = (self.data_root / artifact.body_path).read_bytes()
        if sha256_hex(body) != artifact.sha256:
            raise RawIntegrityError(f"checksum mismatch for {artifact.body_path}")
        return body

    def save(self, spec: RequestSpec, response: HttpResponse) -> RawArtifact:
        """Persist a response; if the run already stored this request, keep the first copy."""
        existing = self.load(spec)
        if existing is not None:
            return existing[0]
        return self._write(spec, response, self._meta_path(spec).parent, spec.fingerprint)

    def save_error(self, spec: RequestSpec, response: HttpResponse) -> RawArtifact:
        """Keep a rejected response as evidence (append-only, never served back)."""
        directory = self.run_dir / "errors" / f"endpoint={spec.endpoint_family}"
        attempt = len(list(directory.glob(f"{spec.fingerprint}.*.meta.json"))) + 1
        return self._write(spec, response, directory, f"{spec.fingerprint}.{attempt:03d}")

    def _write(
        self, spec: RequestSpec, response: HttpResponse, directory: Path, stem: str
    ) -> RawArtifact:
        is_json = (response.content_type or "").split(";")[0].strip() == "application/json"
        body_path = directory / f"{stem}.{'json' if is_json else 'bin'}"
        atomic_write_bytes(body_path, response.body)
        artifact = RawArtifact(
            source=self.source,
            run_id=self.run_id,
            endpoint_family=spec.endpoint_family,
            request_fingerprint=spec.fingerprint,
            url=spec.url,
            params=spec.params_dict(),
            context=dict(spec.context),
            http_status=response.status,
            content_type=response.content_type,
            fetched_at=response.fetched_at,
            attempts=response.attempts,
            sha256=sha256_hex(response.body),
            size_bytes=len(response.body),
            body_path=body_path.relative_to(self.data_root).as_posix(),
        )
        atomic_write_json(directory / f"{stem}.meta.json", artifact.model_dump(mode="json"))
        return artifact

    def save_file(
        self, dataset: str, source: Path, *, source_url: str | None, imported_at: datetime
    ) -> RawFileArtifact:
        """Copy an official file into the run (once: a stored copy is kept as the evidence)."""
        directory = self.run_dir / f"file={dataset}"
        meta_path = directory / f"{source.name}.meta.json"
        if meta_path.exists():
            return RawFileArtifact.model_validate_json(meta_path.read_bytes())
        body = directory / source.name
        digest, size = atomic_copy_file(source, body)
        artifact = RawFileArtifact(
            source=self.source,
            run_id=self.run_id,
            dataset=dataset,
            filename=source.name,
            original_path=str(source),
            source_url=source_url,
            imported_at=imported_at,
            sha256=digest,
            size_bytes=size,
            body_path=body.relative_to(self.data_root).as_posix(),
        )
        atomic_write_json(meta_path, artifact.model_dump(mode="json"))
        return artifact

    def file_artifacts(self) -> list[RawFileArtifact]:
        metas = sorted(self.run_dir.glob("file=*/*.meta.json"))
        return [RawFileArtifact.model_validate_json(path.read_bytes()) for path in metas]

    def verify_file(self, artifact: RawFileArtifact) -> None:
        if sha256_file(self.data_root / artifact.body_path) != artifact.sha256:
            raise RawIntegrityError(f"checksum mismatch for {artifact.body_path}")

    def artifacts(self) -> list[RawArtifact]:
        """All committed (accepted) artifacts of the run, in deterministic order."""
        metas = sorted(self.run_dir.glob("endpoint=*/*.meta.json"))
        return [RawArtifact.model_validate_json(path.read_bytes()) for path in metas]

    def error_artifacts(self) -> list[RawArtifact]:
        """Rejected responses kept as evidence, in deterministic order."""
        metas = sorted(self.run_dir.glob("errors/endpoint=*/*.meta.json"))
        return [RawArtifact.model_validate_json(path.read_bytes()) for path in metas]


class _Digestible(Protocol):
    @property
    def request_fingerprint(self) -> str: ...

    @property
    def sha256(self) -> str: ...


def raw_digest(artifacts: Sequence[_Digestible]) -> str:
    """One checksum over the whole Raw set of a run (fingerprint + body checksum pairs)."""
    return canonical_hash(sorted([a.request_fingerprint, a.sha256] for a in artifacts))


class RawFetcher:
    """Fetch through the Raw layer: reuse the stored response of this run, else GET and store it."""

    def __init__(self, client: HttpClient, store: RawStore) -> None:
        self.client = client
        self.store = store
        self.reused = 0

    async def fetch(
        self, spec: RequestSpec, accepted: Collection[int]
    ) -> tuple[RawArtifact, bytes]:
        """Return the stored answer to `spec`, or GET it. An answer whose status is in
        `accepted` is stored as the request's artifact; any other status is stored as error
        evidence and returned, and the caller decides how to fail."""
        stored = self.store.load(spec)
        if stored is not None:
            self.reused += 1
            return stored
        response = await self.client.get(
            spec.url, spec.params_dict(), endpoint_family=spec.endpoint_family
        )
        if response.status in accepted:
            return self.store.save(spec, response), response.body
        return self.store.save_error(spec, response), response.body
