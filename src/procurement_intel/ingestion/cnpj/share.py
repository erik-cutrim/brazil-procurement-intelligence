"""Receita Federal's public share of the CNPJ open data (Nextcloud WebDAV, no authentication).

Verified on 2026-11-30 (DATA_SOURCES.md): ``PROPFIND`` with ``Depth: 1`` lists the monthly
release folders (``YYYY-MM/``) and the files of a release with size, ETag and Last-Modified;
``GET`` serves each zip and honours ``Range`` (206) and ``If-Range``. Both are read-only.

Downloads are resumable: bytes go to ``<file>.part`` next to the target, the ETag they belong
to is recorded beside it, and an interrupted download continues from the bytes already on
disk only while the ETag is unchanged (``If-Range`` makes the server answer the full file
otherwise). The final file appears atomically, after its size has been checked.
"""

import json
import logging
import random
import re
import time
from collections.abc import Callable
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from types import TracebackType
from typing import Self
from urllib.parse import unquote, urlsplit

import httpx2
from defusedxml import ElementTree

from procurement_intel.ingestion.files import atomic_write_json
from procurement_intel.ingestion.http import HttpFetchError, RetryPolicy, WallClock, utc_now

logger = logging.getLogger(__name__)

RELEASE_PATTERN = re.compile(r"^\d{4}-(0[1-9]|1[0-2])$")
DAV = "{DAV:}"
PROPFIND_BODY = (
    b'<?xml version="1.0"?>'
    b'<d:propfind xmlns:d="DAV:"><d:prop>'
    b"<d:resourcetype/><d:getcontentlength/><d:getetag/><d:getlastmodified/>"
    b"</d:prop></d:propfind>"
)
CHUNK_BYTES = 1 << 20

type Sleep = Callable[[float], None]


@dataclass(frozen=True)
class RemoteEntry:
    name: str
    is_dir: bool
    size: int | None
    etag: str | None
    last_modified: str | None


@dataclass(frozen=True)
class Download:
    path: Path
    url: str
    size: int
    etag: str | None
    last_modified: str | None
    fetched_at: datetime
    resumed_from: int
    attempts: int


def validate_release(release: str) -> str:
    if not RELEASE_PATTERN.match(release):
        raise ValueError(f"release must be YYYY-MM, got {release!r}")
    return release


def parse_multistatus(body: bytes, base_path: str) -> list[RemoteEntry]:
    """Entries of a PROPFIND answer, excluding the listed folder itself."""
    root = ElementTree.fromstring(body)
    entries = []
    base = base_path.rstrip("/")
    for response in root.iter(f"{DAV}response"):
        href = unquote(response.findtext(f"{DAV}href") or "").rstrip("/")
        if not href or href == base:
            continue
        prop = response.find(f"{DAV}propstat/{DAV}prop")
        if prop is None:
            continue
        resource_type = prop.find(f"{DAV}resourcetype")
        is_dir = resource_type is not None and resource_type.find(f"{DAV}collection") is not None
        length = prop.findtext(f"{DAV}getcontentlength")
        entries.append(
            RemoteEntry(
                name=href.rsplit("/", 1)[-1],
                is_dir=is_dir,
                size=int(length) if length and length.isdigit() else None,
                etag=prop.findtext(f"{DAV}getetag"),
                last_modified=prop.findtext(f"{DAV}getlastmodified"),
            )
        )
    return entries


class ShareClient:
    """Read-only client for the share: listing (PROPFIND) and resumable downloads (GET)."""

    def __init__(
        self,
        base_url: str,
        *,
        user_agent: str,
        connect_timeout: float,
        read_timeout: float,
        retry: RetryPolicy,
        transport: httpx2.BaseTransport | None = None,
        sleep: Sleep = time.sleep,
        wall_clock: WallClock = utc_now,
        rng: random.Random | None = None,
    ) -> None:
        self.base_url = base_url.rstrip("/")
        self._client = httpx2.Client(
            headers={"User-Agent": user_agent},
            timeout=httpx2.Timeout(read_timeout, connect=connect_timeout),
            follow_redirects=False,
            transport=transport,
        )
        self._retry = retry
        self._sleep = sleep
        self._wall_clock = wall_clock
        self._rng = rng if rng is not None else random.Random()  # noqa: S311

    def __enter__(self) -> Self:
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        self._client.close()

    def url(self, *parts: str) -> str:
        return "/".join([self.base_url, *parts])

    def _backoff(self, attempt: int, url: str, reason: str) -> None:
        if attempt >= self._retry.max_attempts:
            raise HttpFetchError(
                f"{reason} after {attempt} attempts",
                category="exhausted",
                url=url,
                attempts=attempt,
            )
        delay = self._retry.backoff_seconds(attempt, self._rng)
        logger.warning("cnpj.retry", extra={"url": url, "attempt": attempt, "reason": reason})
        self._sleep(delay)

    def listing(self, *parts: str) -> list[RemoteEntry]:
        url = self.url(*parts) + "/"
        for attempt in range(1, self._retry.max_attempts + 1):
            try:
                response = self._client.request(
                    "PROPFIND",
                    url,
                    headers={"Depth": "1", "Content-Type": "application/xml"},
                    content=PROPFIND_BODY,
                )
            except (httpx2.TransportError, httpx2.TimeoutException) as exc:
                self._backoff(attempt, url, type(exc).__name__)
                continue
            if response.status_code == 207:
                return parse_multistatus(response.content, urlsplit(url).path)
            if self._retry.is_retryable_status(response.status_code):
                self._backoff(attempt, url, f"HTTP {response.status_code}")
                continue
            raise HttpFetchError(
                f"PROPFIND answered HTTP {response.status_code}",
                category="unexpected_status",
                url=url,
                attempts=attempt,
                status=response.status_code,
            )
        raise AssertionError("unreachable")  # pragma: no cover

    def releases(self) -> list[str]:
        return sorted(e.name for e in self.listing() if e.is_dir and RELEASE_PATTERN.match(e.name))

    def download(self, release: str, entry: RemoteEntry, target: Path) -> Download:
        """Download ``release/entry.name`` to ``target`` (resumable, size-checked, atomic)."""
        url = self.url(validate_release(release), entry.name)
        part = target.with_name(target.name + ".part")
        state = target.with_name(target.name + ".part.json")
        target.parent.mkdir(parents=True, exist_ok=True)
        if part.exists() and _state_etag(state) == entry.etag and entry.etag is not None:
            resumed_from = part.stat().st_size
        else:
            part.unlink(missing_ok=True)
            resumed_from = 0
            atomic_write_json(state, {"url": url, "etag": entry.etag})
        offset = resumed_from
        etag, last_modified = entry.etag, entry.last_modified
        attempt = 0
        while True:
            attempt += 1
            headers = {}
            if offset:
                headers["Range"] = f"bytes={offset}-"
                if entry.etag:
                    headers["If-Range"] = entry.etag
            try:
                with self._client.stream("GET", url, headers=headers) as response:
                    status = response.status_code
                    if status == 416 and entry.size is not None and offset == entry.size:
                        break  # everything is already on disk
                    if status not in (200, 206):
                        if self._retry.is_retryable_status(status):
                            self._backoff(attempt, url, f"HTTP {status}")
                            continue
                        raise HttpFetchError(
                            f"GET answered HTTP {status}",
                            category="unexpected_status",
                            url=url,
                            attempts=attempt,
                            status=status,
                        )
                    etag = response.headers.get("ETag", etag)
                    last_modified = response.headers.get("Last-Modified", last_modified)
                    mode = "ab" if status == 206 else "wb"
                    if status == 200:
                        offset = 0  # full answer: the file changed or Range was ignored
                    with part.open(mode) as handle:
                        for chunk in response.iter_bytes(CHUNK_BYTES):
                            handle.write(chunk)
                            offset += len(chunk)
                break
            except (httpx2.TransportError, httpx2.TimeoutException) as exc:
                offset = part.stat().st_size if part.exists() else 0
                self._backoff(attempt, url, type(exc).__name__)
        size = part.stat().st_size
        if entry.size is not None and size != entry.size:
            raise HttpFetchError(
                f"downloaded {size} bytes, the share lists {entry.size}",
                category="size_mismatch",
                url=url,
                attempts=attempt,
            )
        part.replace(target)
        state.unlink(missing_ok=True)
        return Download(
            path=target,
            url=url,
            size=size,
            etag=etag,
            last_modified=last_modified,
            fetched_at=self._wall_clock(),
            resumed_from=resumed_from,
            attempts=attempt,
        )


def _state_etag(state: Path) -> str | None:
    if not state.exists():
        return None
    try:
        value = json.loads(state.read_text(encoding="utf-8")).get("etag")
    except (OSError, ValueError):
        return None
    return value if isinstance(value, str) else None
