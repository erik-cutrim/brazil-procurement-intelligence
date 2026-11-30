"""`procintel bronze cnpj`: scan one release's Raw zips into scoped Bronze Parquet.

Every zip is read as a stream (no extraction to disk) by Arrow's CSV reader with the
official column names, ISO-8859-1 and quoted-field parsing. Registry datasets keep only
rows of the CNPJs in scope (``scope.py``): companies and Simples by CNPJ root, and
establishments when the full CNPJ is in scope or the row is the head office of a root in
scope. Domain tables are kept whole. Lines with the wrong number of fields are quarantined
(file, line number when known, field counts and a hash of the text, never the text) and
counted; they are never dropped silently.

Layout (under DATA_ROOT)::

    bronze/source=cnpj/scan_id=<id>/entity=<entity>/part-<file>.parquet
    bronze/source=cnpj/scan_id=<id>/scope.parquet          # the CNPJs searched
    quarantine/source=cnpj/scan_id=<id>/quarantine.parquet
    manifests/source=cnpj/scans/<id>.json

Values stay strings exactly as published (typing and policy are Silver's job), plus
provenance: release, Raw file and SHA-256, zip member and a record hash.
"""

import hashlib
import logging
import time
import zipfile
from collections.abc import Iterator, Sequence
from collections.abc import Set as AbstractSet
from datetime import datetime
from pathlib import Path
from typing import Any, Literal

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.csv as pacsv
from pydantic import BaseModel, ConfigDict, Field

from procurement_intel.ingestion.bronze_common import write_parquet
from procurement_intel.ingestion.cnpj import SOURCE
from procurement_intel.ingestion.cnpj.layout import (
    DATASETS,
    HEAD_OFFICE,
    Dataset,
)
from procurement_intel.ingestion.cnpj.pipeline import load_raw_zip, load_release, release_dir
from procurement_intel.ingestion.cnpj.scope import Scope
from procurement_intel.ingestion.files import atomic_write_json, canonical_hash, sha256_file
from procurement_intel.ingestion.http import WallClock, utc_now
from procurement_intel.ingestion.run import ErrorSummary, RunStatus, validate_run_id

logger = logging.getLogger(__name__)

PROVENANCE: tuple[tuple[str, pa.DataType], ...] = (
    ("scan_id", pa.string()),
    ("release", pa.string()),
    ("raw_file", pa.string()),
    ("raw_artifact", pa.string()),  # path relative to DATA_ROOT
    ("raw_sha256", pa.string()),
    ("zip_member", pa.string()),
    ("fetched_at", pa.timestamp("us", tz="UTC")),  # when the zip was downloaded
    ("record_hash", pa.string()),
)
BLOCK_BYTES = 1 << 24
QUARANTINE = pa.schema(
    [
        ("raw_file", pa.string()),
        ("line_number", pa.int64()),
        ("expected_fields", pa.int64()),
        ("actual_fields", pa.int64()),
        ("text_sha256", pa.string()),
    ]
)


class ScanOutput(BaseModel):
    model_config = ConfigDict(extra="forbid")

    rows: int
    files: dict[str, str] = Field(default_factory=dict)  # relative path -> SHA-256


class FileScan(BaseModel):
    model_config = ConfigDict(extra="forbid")

    raw_sha256: str
    rows_read: int
    rows_kept: int
    rows_invalid: int


class Coverage(BaseModel):
    model_config = ConfigDict(extra="forbid")

    cnpjs_requested: int
    roots_requested: int
    roots_with_company: int
    cnpjs_with_establishment: int
    missing_cnpjs: list[str] = Field(default_factory=list)  # capped sample, sorted


class ScanManifest(BaseModel):
    """Persistent record of one scan (format version 1)."""

    model_config = ConfigDict(extra="forbid")

    format_version: Literal[1] = 1
    source: str = SOURCE
    scan_id: str
    release: str
    mode: Literal["production", "sample"]
    status: RunStatus
    started_at: datetime
    finished_at: datetime | None = None
    inputs: list[str] = Field(default_factory=list)  # procurement runs that defined the scope
    scope_digest: str | None = None
    files: dict[str, FileScan] = Field(default_factory=dict)
    outputs: dict[str, ScanOutput] = Field(default_factory=dict)
    coverage: Coverage | None = None
    quarantine_rows: int = 0
    seconds: float | None = None
    error_summary: ErrorSummary | None = None


def scan_dir(data_root: Path, scan_id: str) -> Path:
    return data_root / "bronze" / f"source={SOURCE}" / f"scan_id={validate_run_id(scan_id)}"


def scan_manifest_path(data_root: Path, scan_id: str) -> Path:
    return data_root / "manifests" / f"source={SOURCE}" / "scans" / f"{scan_id}.json"


def load_scan(data_root: Path, scan_id: str) -> ScanManifest | None:
    path = scan_manifest_path(data_root, validate_run_id(scan_id))
    return ScanManifest.model_validate_json(path.read_bytes()) if path.exists() else None


def _save(data_root: Path, manifest: ScanManifest) -> None:
    atomic_write_json(
        scan_manifest_path(data_root, manifest.scan_id), manifest.model_dump(mode="json")
    )


def _string_array(values: AbstractSet[str]) -> pa.Array:
    return pa.array(sorted(values), type=pa.string())


class _Reader:
    """One zip member as a stream of Arrow record batches; malformed lines quarantined."""

    def __init__(self, path: Path, member: str, dataset: Dataset) -> None:
        self.path = path
        self.member = member
        self.dataset = dataset
        self.invalid: list[dict[str, Any]] = []

    def _invalid(self, row: Any) -> str:
        self.invalid.append(
            {
                "raw_file": self.path.name,
                "line_number": row.number,
                "expected_fields": row.expected_columns,
                "actual_fields": row.actual_columns,
                "text_sha256": hashlib.sha256(row.text.encode("utf-8", "replace")).hexdigest(),
            }
        )
        return "skip"

    def batches(self) -> Iterator[pa.RecordBatch]:
        archive = zipfile.ZipFile(self.path)
        if archive.getinfo(self.member).file_size == 0:  # Arrow rejects an empty input
            archive.close()
            return
        stream = archive.open(self.member)
        reader = pacsv.open_csv(
            stream,
            read_options=pacsv.ReadOptions(
                column_names=list(self.dataset.columns),
                encoding="latin1",
                block_size=BLOCK_BYTES,
                use_threads=True,
            ),
            parse_options=pacsv.ParseOptions(
                delimiter=";", quote_char='"', invalid_row_handler=self._invalid
            ),
            convert_options=pacsv.ConvertOptions(
                column_types={c: pa.string() for c in self.dataset.columns},
                include_columns=list(self.dataset.kept),
                strings_can_be_null=False,
                quoted_strings_can_be_null=False,
            ),
        )
        try:
            yield from reader
        finally:
            stream.close()
            archive.close()


def _select(batch: pa.RecordBatch, dataset: Dataset, roots: pa.Array, cnpjs: pa.Array) -> pa.Table:
    table = pa.Table.from_batches([batch])
    if not dataset.registry:
        return table
    in_roots = pc.is_in(table["cnpj_basico"], value_set=roots)
    if dataset.entity != "establishments":
        return table.filter(in_roots)
    full = pc.binary_join_element_wise(
        table["cnpj_basico"], table["cnpj_ordem"], table["cnpj_dv"], ""
    )
    head_office = pc.and_(in_roots, pc.equal(table["identificador_matriz_filial"], HEAD_OFFICE))
    return table.filter(pc.or_(pc.is_in(full, value_set=cnpjs), head_office))


def _with_provenance(
    table: pa.Table, dataset: Dataset, scan_id: str, raw: Any, raw_artifact: str
) -> pa.Table:
    rows = table.to_pylist()
    count = len(rows)
    constants = {
        "scan_id": scan_id,
        "release": raw.release,
        "raw_file": raw.file,
        "raw_artifact": raw_artifact,
        "raw_sha256": raw.sha256,
        "zip_member": raw.member,
        "fetched_at": raw.fetched_at,
    }
    for name, dtype in PROVENANCE[:-1]:
        table = table.append_column(name, pa.array([constants[name]] * count, dtype))
    hashes = [canonical_hash({c: row[c] for c in dataset.kept}) for row in rows]
    return table.append_column("record_hash", pa.array(hashes, pa.string()))


def bronze_schema(dataset: Dataset) -> pa.Schema:
    return pa.schema([*[(c, pa.string()) for c in dataset.kept], *PROVENANCE])


def build_scan(
    data_root: Path,
    *,
    scan_id: str,
    release: str,
    scope: Scope,
    inputs: Sequence[str],
    sample: bool = False,
    wall_clock: WallClock = utc_now,
    missing_cap: int = 50,
) -> ScanManifest:
    """Scan every Raw zip of ``release`` for ``scope``; record outputs and coverage."""
    validate_run_id(scan_id)
    started = time.monotonic()
    manifest = ScanManifest(
        scan_id=scan_id,
        release=release,
        mode="sample" if sample else "production",
        status=RunStatus.RUNNING,
        started_at=wall_clock(),
        inputs=sorted(inputs),
        scope_digest=scope.digest,
    )
    _save(data_root, manifest)
    target = scan_dir(data_root, scan_id)
    try:
        release_manifest = load_release(data_root, release)
        if release_manifest is None or release_manifest.status is not RunStatus.SUCCEEDED:
            raise ValueError(f"release {release} was not downloaded successfully")
        roots = _string_array(scope.roots)
        cnpjs = _string_array(scope.cnpjs)
        write_parquet(
            target / "scope.parquet",
            pa.table({"cnpj": cnpjs}, schema=pa.schema([("cnpj", pa.string())])),
        )
        quarantine: list[dict[str, Any]] = []
        found_roots: set[str] = set()
        found_cnpjs: set[str] = set()
        for dataset in DATASETS:
            output = ScanOutput(rows=0)
            for name in dataset.files():
                path = release_dir(data_root, release) / name
                raw = load_raw_zip(path)
                if raw is None or sha256_file(path) != raw.sha256:
                    raise ValueError(f"{name}: Raw file missing or its SHA-256 does not match")
                reader = _Reader(path, raw.member, dataset)
                read = 0
                parts: list[pa.Table] = []
                for batch in reader.batches():
                    read += batch.num_rows
                    selected = _select(batch, dataset, roots, cnpjs)
                    if selected.num_rows:
                        parts.append(selected)
                kept = (
                    pa.concat_tables(parts)
                    if parts
                    else pa.table(
                        {c: pa.array([], pa.string()) for c in dataset.kept},
                    )
                )
                raw_artifact = path.relative_to(data_root).as_posix()
                table = _with_provenance(kept, dataset, scan_id, raw, raw_artifact).cast(
                    bronze_schema(dataset)
                )
                relative = (
                    Path("bronze")
                    / f"source={SOURCE}"
                    / f"scan_id={scan_id}"
                    / f"entity={dataset.entity}"
                    / f"part-{name.removesuffix('.zip')}.parquet"
                )
                output.files[relative.as_posix()] = write_parquet(data_root / relative, table)
                output.rows += table.num_rows
                manifest.files[name] = FileScan(
                    raw_sha256=raw.sha256,
                    rows_read=read,
                    rows_kept=table.num_rows,
                    rows_invalid=len(reader.invalid),
                )
                quarantine.extend(reader.invalid)
                if dataset.entity == "companies":
                    found_roots.update(table["cnpj_basico"].to_pylist())
                elif dataset.entity == "establishments":
                    found_cnpjs.update(
                        pc.binary_join_element_wise(
                            table["cnpj_basico"], table["cnpj_ordem"], table["cnpj_dv"], ""
                        ).to_pylist()
                    )
                logger.info(
                    "cnpj.scan_file",
                    extra={"scan_id": scan_id, "file": name, "read": read, "kept": table.num_rows},
                )
                _save(data_root, manifest)
            manifest.outputs[dataset.entity] = output
        write_parquet(
            data_root
            / "quarantine"
            / f"source={SOURCE}"
            / f"scan_id={scan_id}"
            / "quarantine.parquet",
            pa.Table.from_pylist(quarantine, schema=QUARANTINE),
        )
        manifest.quarantine_rows = len(quarantine)
        missing = sorted(scope.cnpjs - found_cnpjs)
        manifest.coverage = Coverage(
            cnpjs_requested=len(scope.cnpjs),
            roots_requested=len(scope.roots),
            roots_with_company=len(found_roots & scope.roots),
            cnpjs_with_establishment=len(found_cnpjs & scope.cnpjs),
            missing_cnpjs=missing[:missing_cap],
        )
    except (OSError, ValueError, zipfile.BadZipFile, pa.ArrowException) as exc:
        manifest.status = RunStatus.FAILED
        manifest.error_summary = ErrorSummary(
            stage="bronze", category=type(exc).__name__, message=str(exc)
        )
        logger.exception("cnpj.scan_failed", extra={"scan_id": scan_id})
    else:
        manifest.status = RunStatus.SUCCEEDED
    manifest.finished_at = wall_clock()
    manifest.seconds = round(time.monotonic() - started, 3)
    _save(data_root, manifest)
    return manifest
