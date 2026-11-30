"""An offline CNPJ release built from committed synthetic CSV fixtures (``pipeline sample``).

Each fixture ``<File>.csv`` becomes ``<File>.zip`` in Raw exactly as the share would serve it
(one member, deterministic timestamps); files without a fixture get an empty member, so the
release has the complete file set. The release manifest is recorded with mode ``sample``.
"""

import zipfile
from datetime import UTC, datetime
from pathlib import Path

from procurement_intel.ingestion.cnpj.layout import RELEASE_FILES
from procurement_intel.ingestion.cnpj.pipeline import (
    ReleaseManifest,
    record_raw_zip,
    release_dir,
    save_release,
)
from procurement_intel.ingestion.run import RunStatus

SAMPLE_RELEASE = "2026-11"
SAMPLE_FETCHED_AT = datetime(2026, 11, 16, 12, 0, tzinfo=UTC)
FIXED_ZIP_TIME = (2026, 11, 16, 0, 0, 0)


def stage_sample_release(
    fixtures: Path, data_root: Path, release: str = SAMPLE_RELEASE
) -> ReleaseManifest:
    directory = release_dir(data_root, release)
    directory.mkdir(parents=True, exist_ok=True)
    manifest = ReleaseManifest(
        release=release,
        status=RunStatus.RUNNING,
        mode="sample",
        started_at=SAMPLE_FETCHED_AT,
    )
    for name in RELEASE_FILES:
        stem = name.removesuffix(".zip")
        source = fixtures / f"{stem}.csv"
        payload = source.read_bytes() if source.exists() else b""
        target = directory / name
        info = zipfile.ZipInfo(f"K3241.SAMPLE.{stem.upper()}CSV", date_time=FIXED_ZIP_TIME)
        info.compress_type = zipfile.ZIP_DEFLATED
        with zipfile.ZipFile(target, "w") as archive:
            archive.writestr(info, payload)
        manifest.files[name] = record_raw_zip(
            target,
            release=release,
            url=f"fixture://cnpj/{release}/{name}",
            etag=None,
            last_modified=None,
            fetched_at=SAMPLE_FETCHED_AT,
        )
        manifest.downloaded.append(name)
    manifest.status = RunStatus.SUCCEEDED
    manifest.finished_at = SAMPLE_FETCHED_AT
    save_release(data_root, manifest)
    return manifest
