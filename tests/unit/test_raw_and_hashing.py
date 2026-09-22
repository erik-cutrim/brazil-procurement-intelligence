import asyncio
from datetime import UTC, datetime
from decimal import Decimal
from pathlib import Path

import httpx2
import pytest

from procurement_intel.ingestion.files import (
    atomic_write_bytes,
    canonical_hash,
    canonical_json,
    loads_source_json,
    sha256_hex,
)
from procurement_intel.ingestion.http import HttpClient, HttpResponse, RetryPolicy
from procurement_intel.ingestion.raw import (
    RawFetcher,
    RawIntegrityError,
    RawStore,
    RequestSpec,
    raw_digest,
)

NOW = datetime(2026, 9, 19, 12, 0, tzinfo=UTC)


def response(body: bytes, status: int = 200) -> HttpResponse:
    return HttpResponse(
        url="https://pncp.gov.br/x",
        status=status,
        content_type="application/json",
        body=body,
        attempts=1,
        fetched_at=NOW,
        elapsed_ms=3,
    )


def test_sha256_checksum() -> None:
    assert sha256_hex(b"") == "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"


def test_request_fingerprint_is_deterministic_and_order_independent() -> None:
    a = RequestSpec.make("itens", "https://h/v1/x", {"pagina": 1, "tamanhoPagina": 50})
    b = RequestSpec.make("itens", "https://h/v1/x", {"tamanhoPagina": "50", "pagina": "1"})
    c = RequestSpec.make("itens", "https://h/v1/x", {"pagina": 2, "tamanhoPagina": 50})

    assert a.fingerprint == b.fingerprint
    assert a.fingerprint != c.fingerprint
    assert len(a.fingerprint) == 64


def test_context_does_not_change_the_fingerprint() -> None:
    a = RequestSpec.make("itens", "https://h/v1/x", {"p": 1}, {"numeroControlePNCP": "k1"})
    b = RequestSpec.make("itens", "https://h/v1/x", {"p": 1}, {"numeroControlePNCP": "k2"})
    assert a.fingerprint == b.fingerprint


def test_record_hash_is_canonical() -> None:
    first = loads_source_json(b'{"b": 905.00, "a": {"y": null, "x": [1, "\xc3\xa7"]}}')
    second = loads_source_json(b'{"a": {"x": [1, "\xc3\xa7"], "y": null}, "b": 905.00}')
    changed = loads_source_json(b'{"a": {"x": [1, "\xc3\xa7"], "y": null}, "b": 905.01}')

    assert canonical_json(first) == '{"a":{"x":[1,"ç"],"y":null},"b":905.00}'
    assert canonical_hash(first) == canonical_hash(second)
    assert canonical_hash(first) != canonical_hash(changed)


def test_source_numbers_keep_their_exact_decimal_text() -> None:
    parsed = loads_source_json(b'{"v": 0.1, "i": 3}')
    assert parsed == {"v": Decimal("0.1"), "i": 3}
    with pytest.raises(TypeError):
        canonical_json({"v": 0.1})


def test_atomic_write_leaves_no_temporary_files(tmp_path: Path) -> None:
    target = tmp_path / "nested" / "file.bin"
    atomic_write_bytes(target, b"first")
    atomic_write_bytes(target, b"second")

    assert target.read_bytes() == b"second"
    assert [p.name for p in target.parent.iterdir()] == ["file.bin"]


def test_atomic_write_failure_keeps_previous_content(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    target = tmp_path / "file.bin"
    atomic_write_bytes(target, b"stable")

    def boom(self: Path, other: Path) -> Path:
        raise OSError("disk full")

    monkeypatch.setattr(Path, "replace", boom)
    with pytest.raises(OSError, match="disk full"):
        atomic_write_bytes(target, b"partial")
    monkeypatch.undo()

    assert target.read_bytes() == b"stable"
    assert [p.name for p in tmp_path.iterdir()] == ["file.bin"]


def test_raw_store_records_forensic_metadata(tmp_path: Path) -> None:
    store = RawStore(tmp_path, "pncp", "run-1")
    spec = RequestSpec.make("itens", "https://pncp.gov.br/api/pncp/v1/x", {"pagina": 1}, {"k": "v"})
    artifact = store.save(spec, response(b"[]"))

    assert artifact.request_fingerprint == spec.fingerprint
    assert artifact.sha256 == sha256_hex(b"[]")
    assert artifact.http_status == 200
    assert artifact.params == {"pagina": "1"}
    assert artifact.context == {"k": "v"}
    assert (
        artifact.body_path == f"raw/source=pncp/run_id=run-1/endpoint=itens/{spec.fingerprint}.json"
    )
    assert (tmp_path / artifact.body_path).read_bytes() == b"[]"


def test_raw_is_immutable_within_a_run(tmp_path: Path) -> None:
    store = RawStore(tmp_path, "pncp", "run-1")
    spec = RequestSpec.make("itens", "https://h/x")
    first = store.save(spec, response(b"[1]"))
    second = store.save(spec, response(b"[2]"))  # same request again in the same run

    assert second == first
    assert store.load(spec) == (first, b"[1]")
    assert len(store.artifacts()) == 1


def test_raw_detects_tampered_bodies(tmp_path: Path) -> None:
    store = RawStore(tmp_path, "pncp", "run-1")
    spec = RequestSpec.make("itens", "https://h/x")
    artifact = store.save(spec, response(b"[1]"))
    (tmp_path / artifact.body_path).write_bytes(b"[9]")

    with pytest.raises(RawIntegrityError):
        store.load(spec)


def test_raw_digest_is_order_independent(tmp_path: Path) -> None:
    store = RawStore(tmp_path, "pncp", "run-1")
    for page in (1, 2, 3):
        store.save(RequestSpec.make("itens", "https://h/x", {"pagina": page}), response(b"[]"))
    artifacts = store.artifacts()

    assert raw_digest(artifacts) == raw_digest(list(reversed(artifacts)))


def test_rejected_responses_are_kept_as_evidence_and_never_reused(tmp_path: Path) -> None:
    answers = iter([422, 422, 200])

    def handle(request: httpx2.Request) -> httpx2.Response:
        return httpx2.Response(next(answers), json={"n": 1})

    async def fetch_three_times() -> list[int]:
        client = HttpClient(
            user_agent="t",
            connect_timeout=1,
            read_timeout=1,
            total_timeout=5,
            retry=RetryPolicy(max_attempts=1),
            max_concurrency=1,
            min_interval_seconds=0,
            run_id="run-1",
            source="pncp",
            transport=httpx2.MockTransport(handle),
        )
        fetcher = RawFetcher(client, RawStore(tmp_path, "pncp", "run-1"))
        spec = RequestSpec.make("itens", "https://h/x")
        async with client:
            return [(await fetcher.fetch(spec, {200, 204}))[0].http_status for _ in range(4)]

    statuses = asyncio.run(fetch_three_times())
    store = RawStore(tmp_path, "pncp", "run-1")
    # 422 twice (each asked again, each kept), then 200, then served from Raw.
    assert statuses == [422, 422, 200, 200]
    assert [a.body_path.rsplit("/", 1)[-1].split(".")[1] for a in store.error_artifacts()] == [
        "001",
        "002",
    ]
    assert [a.http_status for a in store.artifacts()] == [200]
