"""Which Bronze runs a Silver build may read (input eligibility).

A production build reads only runs that
- succeeded (ingest and Bronze),
- pass their source's quality check (``procintel quality check``),
- are not sample/fixture runs, and
- are complete for their declared scope: procurement streams must be full-scope (no
  ``--limit`` / modalidade filter). A catalogue snapshot of an explicit code list is complete
  for that list and may feed production (missing codes then stay warnings); a page-capped
  snapshot (``--max-pages``, as in the live smoke) is a truncation and may not.

A sample build (``pipeline sample``) reads only runs recorded with mode ``sample`` inside a
data root created by the sample pipeline (marker file). The two can never be mixed.
"""

from collections.abc import Callable, Sequence
from dataclasses import dataclass, field
from pathlib import Path

from procurement_intel.ingestion.comprasgov import SOURCE as COMPRASGOV
from procurement_intel.ingestion.comprasgov.quality import check_run as check_comprasgov
from procurement_intel.ingestion.pncp import SOURCE as PNCP
from procurement_intel.ingestion.pncp.quality import check_run as check_pncp
from procurement_intel.ingestion.quality import Check
from procurement_intel.ingestion.run import ManifestStore, RunManifest, RunMode, RunStatus

SAMPLE_MARKER = ".procintel-sample"
CHECKERS: dict[str, Callable[[Path, str], list[Check]]] = {
    PNCP: check_pncp,
    COMPRASGOV: check_comprasgov,
}
CATALOG_STREAMS = ("catalog_material", "catalog_service")


class IneligibleInputError(ValueError):
    """At least one requested input run cannot feed this Silver build."""


@dataclass(frozen=True)
class InputRun:
    source: str
    run_id: str
    stream: str | None
    mode: str
    scope: str
    raw_digest: str | None
    # Bronze entity -> [(path relative to DATA_ROOT, sha256)]
    bronze: dict[str, list[tuple[str, str]]] = field(default_factory=dict)
    quarantine_rows: int = 0

    @property
    def label(self) -> str:
        return f"{self.source}:{self.run_id}"


def parse_input(spec: str) -> tuple[str, str]:
    source, sep, run_id = spec.partition(":")
    if not sep or source not in CHECKERS or not run_id:
        raise IneligibleInputError(
            f"input {spec!r} must be <source>:<run_id> with source in {sorted(CHECKERS)}"
        )
    return source, run_id


def _problems(data_root: Path, manifest: RunManifest, *, sample: bool) -> list[str]:
    problems = []
    if manifest.status is not RunStatus.SUCCEEDED:
        problems.append(f"ingestion is {manifest.status.value}")
    if manifest.bronze is None or manifest.bronze.status is not RunStatus.SUCCEEDED:
        problems.append("Bronze was not built successfully")
    if sample:
        if manifest.mode is not RunMode.SAMPLE:
            problems.append(f"mode {manifest.mode.value} is not a sample run")
        if not (data_root / SAMPLE_MARKER).exists():
            problems.append("the data root is not a sample data root")
    else:
        if manifest.mode is RunMode.SAMPLE:
            problems.append("sample/fixture runs never feed a production build")
        truncated = manifest.parameters.max_pages is not None or manifest.parameters.limit
        explicit_codes = manifest.stream in CATALOG_STREAMS and manifest.parameters.catalog_codes
        if manifest.scope != "full" and (truncated or not explicit_codes):
            problems.append("partial run (--limit or filter) cannot feed a production build")
    if not problems:
        failed = [c.name for c in CHECKERS[manifest.source](data_root, manifest.run_id) if not c.ok]
        if failed:
            problems.append(f"quality check failed: {', '.join(failed)}")
    return problems


def _input_run(manifest: RunManifest) -> InputRun:
    bronze: dict[str, list[tuple[str, str]]] = {}
    for ref in manifest.bronze_artifacts:
        if ref.entity:
            bronze.setdefault(ref.entity, []).append((ref.path, ref.sha256))
    return InputRun(
        source=manifest.source,
        run_id=manifest.run_id,
        stream=manifest.stream,
        mode=manifest.mode.value,
        scope=manifest.scope,
        raw_digest=manifest.raw.digest if manifest.raw else None,
        bronze=bronze,
        quarantine_rows=manifest.quarantine.rows,
    )


def resolve_inputs(
    data_root: Path, specs: Sequence[tuple[str, str]], *, sample: bool
) -> list[InputRun]:
    """Load and vet the requested runs; raise with every problem found (no partial use)."""
    if not specs:
        raise IneligibleInputError("no input runs given")
    runs: list[InputRun] = []
    problems: list[str] = []
    for source, run_id in sorted(set(specs)):
        manifest = ManifestStore(data_root, source).load(run_id)
        if manifest is None:
            problems.append(f"{source}:{run_id}: no manifest")
            continue
        found = _problems(data_root, manifest, sample=sample)
        if found:
            problems.append(f"{source}:{run_id}: {'; '.join(found)}")
            continue
        runs.append(_input_run(manifest))
    if problems:
        raise IneligibleInputError("ineligible Silver inputs: " + " | ".join(problems))
    return runs


def discover_eligible(data_root: Path) -> tuple[list[tuple[str, str]], dict[str, str]]:
    """Every production-eligible run on disk, and why the others were skipped."""
    eligible: list[tuple[str, str]] = []
    skipped: dict[str, str] = {}
    for source in sorted(CHECKERS):
        runs_dir = ManifestStore(data_root, source).dir
        for path in sorted(runs_dir.glob("*.json")) if runs_dir.exists() else []:
            manifest = ManifestStore(data_root, source).load(path.stem)
            if manifest is None:
                continue
            found = _problems(data_root, manifest, sample=False)
            if found:
                skipped[f"{source}:{manifest.run_id}"] = "; ".join(found)
            else:
                eligible.append((source, manifest.run_id))
    return eligible, skipped
