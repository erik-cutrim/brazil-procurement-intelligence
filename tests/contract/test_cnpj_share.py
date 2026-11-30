"""Receita Federal share client: listing, resumable downloads, release ingestion."""

import io
import zipfile
from datetime import UTC, datetime
from pathlib import Path

import httpx2
import pytest

from procurement_intel.ingestion.cnpj.layout import RELEASE_FILES
from procurement_intel.ingestion.cnpj.pipeline import ingest_release, load_raw_zip, release_dir
from procurement_intel.ingestion.cnpj.share import (
    RemoteEntry,
    ShareClient,
    parse_multistatus,
)
from procurement_intel.ingestion.http import HttpFetchError, RetryPolicy
from procurement_intel.ingestion.run import RunStatus

BASE = "https://arquivos.receitafederal.gov.br/public.php/dav/files/TOKEN/Dados/Cadastros/CNPJ"
BASE_PATH = "/public.php/dav/files/TOKEN/Dados/Cadastros/CNPJ"


def multistatus(folder: str, entries: list[tuple[str, bool, int | None, str | None]]) -> bytes:
    responses = [
        f"<d:response><d:href>{folder}/</d:href><d:propstat><d:prop>"
        "<d:resourcetype><d:collection/></d:resourcetype></d:prop></d:propstat>"
        "</d:response>"
    ]
    for name, is_dir, size, etag in entries:
        kind = "<d:collection/>" if is_dir else ""
        length = f"<d:getcontentlength>{size}</d:getcontentlength>" if size is not None else ""
        tag = f"<d:getetag>{etag}</d:getetag>" if etag else ""
        responses.append(
            f"<d:response><d:href>{folder}/{name}{'/' if is_dir else ''}</d:href>"
            f"<d:propstat><d:prop><d:resourcetype>{kind}</d:resourcetype>{length}{tag}"
            "<d:getlastmodified>Mon, 16 Nov 2026 10:00:00 GMT</d:getlastmodified>"
            "</d:prop></d:propstat></d:response>"
        )
    body = "".join(responses)
    return f'<?xml version="1.0"?><d:multistatus xmlns:d="DAV:">{body}</d:multistatus>'.encode()


def zipped(text: str) -> bytes:
    buffer = io.BytesIO()
    with zipfile.ZipFile(buffer, "w") as archive:
        archive.writestr("K3241.MEMBER.CSV", text.encode("latin-1"))
    return buffer.getvalue()


class FakeShare:
    """Answers PROPFIND and GET (with Range / If-Range) like the Nextcloud share."""

    def __init__(self, files: dict[str, bytes], etag: str = '"v1"') -> None:
        self.files = files
        self.etag = etag
        self.requests: list[httpx2.Request] = []
        self.fail_next_get = False  # the next GET fails at the transport level

    def handler(self, request: httpx2.Request) -> httpx2.Response:
        self.requests.append(request)
        path = request.url.path.removeprefix(BASE_PATH).strip("/")
        if request.method == "PROPFIND":
            if path == "":
                return httpx2.Response(
                    207,
                    content=multistatus(
                        BASE_PATH,
                        [
                            ("2026-10", True, None, None),
                            ("2026-11", True, None, None),
                            ("README.txt", False, 3, '"r"'),
                        ],
                    ),
                )
            folder = f"{BASE_PATH}/{path}"
            return httpx2.Response(
                207,
                content=multistatus(
                    folder, [(n, False, len(b), self.etag) for n, b in self.files.items()]
                ),
            )
        name = path.rsplit("/", 1)[-1]
        body = self.files[name]
        headers = {"ETag": self.etag}
        range_header = request.headers.get("Range")
        if range_header and request.headers.get("If-Range") == self.etag:
            start = int(range_header.removeprefix("bytes=").rstrip("-"))
            return httpx2.Response(206, content=body[start:], headers=headers)
        if self.fail_next_get:
            self.fail_next_get = False
            raise httpx2.ConnectError("connection reset", request=request)
        return httpx2.Response(200, content=body, headers=headers)


def client(share: FakeShare) -> ShareClient:
    return ShareClient(
        BASE,
        user_agent="test",
        connect_timeout=1,
        read_timeout=1,
        retry=RetryPolicy(max_attempts=3, backoff_base_seconds=0),
        transport=httpx2.MockTransport(share.handler),
        sleep=lambda _: None,
        wall_clock=lambda: datetime(2026, 11, 30, tzinfo=UTC),
    )


def test_multistatus_parsing_skips_the_folder_itself() -> None:
    entries = parse_multistatus(
        multistatus(BASE_PATH, [("2026-11", True, None, None), ("a.zip", False, 10, '"e"')]),
        BASE_PATH + "/",
    )
    assert entries == [
        RemoteEntry("2026-11", True, None, None, "Mon, 16 Nov 2026 10:00:00 GMT"),
        RemoteEntry("a.zip", False, 10, '"e"', "Mon, 16 Nov 2026 10:00:00 GMT"),
    ]


def test_releases_are_sorted_month_folders_only() -> None:
    with client(FakeShare({})) as share:
        assert share.releases() == ["2026-10", "2026-11"]


def test_partial_download_resumes_with_range_while_the_etag_is_unchanged(tmp_path: Path) -> None:
    body = bytes(range(256)) * 400
    fake = FakeShare({"Simples.zip": body})
    (tmp_path / "Simples.zip.part").write_bytes(body[:1000])
    (tmp_path / "Simples.zip.part.json").write_text('{"etag": "\\"v1\\""}')
    with client(fake) as share:
        result = share.download("2026-11", share.listing("2026-11")[0], tmp_path / "Simples.zip")
    assert (tmp_path / "Simples.zip").read_bytes() == body
    assert result.resumed_from == 1000
    resumed = fake.requests[-1]
    assert resumed.headers["Range"] == "bytes=1000-"
    assert resumed.headers["If-Range"] == '"v1"'
    assert not (tmp_path / "Simples.zip.part").exists()
    assert not (tmp_path / "Simples.zip.part.json").exists()


def test_network_errors_are_retried(tmp_path: Path) -> None:
    fake = FakeShare({"Simples.zip": b"y" * 3000})
    fake.fail_next_get = True
    with client(fake) as share:
        result = share.download("2026-11", share.listing("2026-11")[0], tmp_path / "Simples.zip")
    assert result.attempts == 2
    assert (tmp_path / "Simples.zip").read_bytes() == b"y" * 3000


def test_changed_file_is_downloaded_again_from_the_start(tmp_path: Path) -> None:
    fake = FakeShare({"Simples.zip": b"x" * 5000}, etag='"v2"')
    (tmp_path / "Simples.zip.part").write_bytes(b"stale")
    (tmp_path / "Simples.zip.part.json").write_text('{"etag": "\\"v1\\""}')
    with client(fake) as share:
        share.download("2026-11", share.listing("2026-11")[0], tmp_path / "Simples.zip")
    assert (tmp_path / "Simples.zip").read_bytes() == b"x" * 5000
    assert "Range" not in fake.requests[-1].headers


def test_size_mismatch_fails(tmp_path: Path) -> None:
    fake = FakeShare({"Simples.zip": b"abc"})
    with client(fake) as share:
        entry = RemoteEntry("Simples.zip", False, 10, '"v1"', None)
        with pytest.raises(HttpFetchError, match="share lists 10"):
            share.download("2026-11", entry, tmp_path / "Simples.zip")


def test_release_ingestion_records_evidence_and_reuses_files(tmp_path: Path) -> None:
    fake = FakeShare({name: zipped(f"{name}\n") for name in RELEASE_FILES})
    with client(fake) as share:
        first = ingest_release(tmp_path, share, "2026-11")
        assert first.status is RunStatus.SUCCEEDED
        assert sorted(first.downloaded) == sorted(RELEASE_FILES)
        meta = load_raw_zip(release_dir(tmp_path, "2026-11") / "Empresas0.zip")
        assert meta is not None
        assert meta.member == "K3241.MEMBER.CSV"
        assert meta.etag == '"v1"'
        second = ingest_release(tmp_path, share, "2026-11")
    assert second.downloaded == []
    assert sorted(second.reused) == sorted(RELEASE_FILES)


def test_incomplete_release_fails_without_downloading(tmp_path: Path) -> None:
    fake = FakeShare({"Simples.zip": zipped("x\n")})
    with client(fake) as share:
        manifest = ingest_release(tmp_path, share, "2026-11")
    assert manifest.status is RunStatus.FAILED
    assert manifest.error_summary is not None
    assert manifest.error_summary.category == "incomplete_release"
    assert not any(r.method == "GET" for r in fake.requests)
