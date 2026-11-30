"""`procintel ingest cnpj`: one Receita Federal release into Raw.

Layout (under DATA_ROOT)::

    raw/source=cnpj/release=<YYYY-MM>/<File>.zip             # the official zip, as served
    raw/source=cnpj/release=<YYYY-MM>/<File>.zip.meta.json   # URL, size, SHA-256, ETag, member
    manifests/source=cnpj/releases/<YYYY-MM>.json             # status of the release download

A release is immutable on the share once published; a file whose ETag changed is downloaded
again and recorded. Only the datasets in ``layout.DATASETS`` are fetched (no ``Socios*``).
"""

import logging
import zipfile
from datetime import datetime
from pathlib import Path
from typing import Literal

from pydantic import BaseModel, ConfigDict, Field

from procurement_intel.ingestion.cnpj import SOURCE
from procurement_intel.ingestion.cnpj.layout import RELEASE_FILES
from procurement_intel.ingestion.cnpj.share import RemoteEntry, ShareClient, validate_release
from procurement_intel.ingestion.files import atomic_write_json, sha256_file
from procurement_intel.ingestion.http import HttpFetchError, WallClock, utc_now
from procurement_intel.ingestion.run import ErrorSummary, RunStatus

logger = logging.getLogger(__name__)


class RawZip(BaseModel):
    """Evidence of one downloaded file (format version 1)."""

    model_config = ConfigDict(extra="forbid")

    format_version: Literal[1] = 1
    source: str = SOURCE
    release: str
    file: str
    url: str
    size: int
    sha256: str
    etag: str | None
    last_modified: str | None
    member: str  # the single CSV inside the zip (its name is not documented: recorded)
    fetched_at: datetime


class ReleaseManifest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    format_version: Literal[1] = 1
    source: str = SOURCE
    release: str
    status: RunStatus
    mode: Literal["production", "sample"] = "production"
    started_at: datetime
    finished_at: datetime | None = None
    files: dict[str, RawZip] = Field(default_factory=dict)
    downloaded: list[str] = Field(default_factory=list)
    reused: list[str] = Field(default_factory=list)
    error_summary: ErrorSummary | None = None


def release_dir(data_root: Path, release: str) -> Path:
    return data_root / "raw" / f"source={SOURCE}" / f"release={validate_release(release)}"


def manifest_path(data_root: Path, release: str) -> Path:
    return data_root / "manifests" / f"source={SOURCE}" / "releases" / f"{release}.json"


def load_release(data_root: Path, release: str) -> ReleaseManifest | None:
    path = manifest_path(data_root, validate_release(release))
    if not path.exists():
        return None
    return ReleaseManifest.model_validate_json(path.read_bytes())


def save_release(data_root: Path, manifest: ReleaseManifest) -> None:
    atomic_write_json(manifest_path(data_root, manifest.release), manifest.model_dump(mode="json"))


def load_raw_zip(path: Path) -> RawZip | None:
    meta = path.with_name(path.name + ".meta.json")
    return RawZip.model_validate_json(meta.read_bytes()) if meta.exists() else None


def zip_member(path: Path) -> str:
    """The single data file inside an official zip (anything else is a layout change)."""
    with zipfile.ZipFile(path) as archive:
        names = [i.filename for i in archive.infolist() if not i.is_dir()]
    if len(names) != 1:
        raise ValueError(f"{path.name}: expected one member, found {len(names)}")
    return names[0]


def record_raw_zip(
    path: Path,
    *,
    release: str,
    url: str,
    etag: str | None,
    last_modified: str | None,
    fetched_at: datetime,
) -> RawZip:
    raw = RawZip(
        release=release,
        file=path.name,
        url=url,
        size=path.stat().st_size,
        sha256=sha256_file(path),
        etag=etag,
        last_modified=last_modified,
        member=zip_member(path),
        fetched_at=fetched_at,
    )
    atomic_write_json(path.with_name(path.name + ".meta.json"), raw.model_dump(mode="json"))
    return raw


def latest_release(client: ShareClient) -> str:
    releases = client.releases()
    if not releases:
        raise HttpFetchError(
            "the share lists no release", category="empty_listing", url=client.url(), attempts=1
        )
    return releases[-1]


def ingest_release(
    data_root: Path,
    client: ShareClient,
    release: str | None = None,
    *,
    wall_clock: WallClock = utc_now,
) -> ReleaseManifest:
    """Download (or reuse) every file this project reads from one release."""
    release = validate_release(release) if release else latest_release(client)
    manifest = ReleaseManifest(release=release, status=RunStatus.RUNNING, started_at=wall_clock())
    save_release(data_root, manifest)
    directory = release_dir(data_root, release)
    try:
        listing = {e.name: e for e in client.listing(release) if not e.is_dir}
        missing = sorted(set(RELEASE_FILES) - set(listing))
        if missing:
            raise HttpFetchError(
                f"release {release} lacks {', '.join(missing)}",
                category="incomplete_release",
                url=client.url(release),
                attempts=1,
            )
        for name in RELEASE_FILES:
            manifest.files[name] = _fetch(client, directory, release, listing[name], manifest)
            save_release(data_root, manifest)
    except (HttpFetchError, OSError, ValueError, zipfile.BadZipFile) as exc:
        manifest.status = RunStatus.FAILED
        manifest.error_summary = ErrorSummary(
            stage="ingest",
            category=getattr(exc, "category", type(exc).__name__),
            message=str(exc),
        )
        logger.exception("cnpj.ingest_failed", extra={"release": release})
    else:
        manifest.status = RunStatus.SUCCEEDED
    manifest.finished_at = wall_clock()
    save_release(data_root, manifest)
    return manifest


def _fetch(
    client: ShareClient,
    directory: Path,
    release: str,
    entry: RemoteEntry,
    manifest: ReleaseManifest,
) -> RawZip:
    target = directory / entry.name
    existing = load_raw_zip(target) if target.exists() else None
    if (
        existing is not None
        and existing.etag == entry.etag
        and existing.size == target.stat().st_size
        and (entry.size is None or entry.size == existing.size)
    ):
        manifest.reused.append(entry.name)
        return existing
    logger.info("cnpj.download", extra={"release": release, "file": entry.name, "size": entry.size})
    download = client.download(release, entry, target)
    manifest.downloaded.append(entry.name)
    return record_raw_zip(
        target,
        release=release,
        url=download.url,
        etag=download.etag,
        last_modified=download.last_modified,
        fetched_at=download.fetched_at,
    )
