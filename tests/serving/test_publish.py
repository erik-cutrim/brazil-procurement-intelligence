"""Publication of a Gold run into PostgreSQL: complete, checked, atomic."""

import json
import shutil
from pathlib import Path
from typing import Any

import psycopg
import pytest
from serving_testkit import PASSWORD, rebuild_gold

from procurement_intel.gold.build import load_gold
from procurement_intel.serving.config import ServingSettings
from procurement_intel.serving.publish import TABLES, PublicationError, publish

pytestmark = pytest.mark.skipif(PASSWORD is None, reason="no test PostgreSQL configured")


def query(settings: ServingSettings, statement: str, params: Any = None) -> list[tuple[Any, ...]]:
    with psycopg.connect(**settings.conninfo()) as conn:  # type: ignore[arg-type]
        return conn.execute(statement, params).fetchall()


def test_publication_loads_every_mart_with_its_declared_rows(
    gold_root: Path, serving_settings: ServingSettings
) -> None:
    result = publish(gold_root, "sample", serving_settings)
    gold = load_gold(gold_root, "sample")
    assert gold is not None
    for table, spec in TABLES.items():
        assert result.row_counts[table] == gold.outputs[spec.mart].rows
        (count,) = query(serving_settings, f"SELECT count(*) FROM serving.{table}")[0]  # noqa: S608
        assert count == gold.outputs[spec.mart].rows, table
    (status, counts) = query(
        serving_settings,
        "SELECT status, row_counts FROM ops.publication WHERE publication_id = %s",
        (result.publication_id,),
    )[0]
    assert status == "published"
    assert counts["procurement"] == result.row_counts["procurement"]


def test_full_text_search_ignores_accents_and_inflection(
    gold_root: Path, serving_settings: ServingSettings
) -> None:
    publish(gold_root, "sample", serving_settings)
    rows = query(
        serving_settings,
        "SELECT title FROM serving.search_document "
        "WHERE tsv @@ websearch_to_tsquery('public.pt_unaccent', %s)",
        ("aquisicao sinteticas",),
    )
    assert rows
    assert all("Aquisição sintética" in title for (title,) in rows)


def test_republication_swaps_atomically_and_drops_the_old_schema(
    gold_root: Path, serving_settings: ServingSettings
) -> None:
    first = publish(gold_root, "sample", serving_settings)
    rebuild_gold(gold_root, "sample-second")
    second = publish(gold_root, "sample-second", serving_settings)
    assert second.publication_id > first.publication_id
    schemas = {
        name
        for (name,) in query(
            serving_settings, "SELECT nspname FROM pg_namespace WHERE nspname LIKE 'serving%%'"
        )
    }
    assert schemas == {"serving"}
    (gold_run,) = query(
        serving_settings,
        "SELECT gold_run_id FROM ops.publication WHERE status = 'published' "
        "ORDER BY publication_id DESC LIMIT 1",
    )[0]
    assert gold_run == "sample-second"


def test_failed_publication_leaves_the_live_schema_untouched(
    gold_root: Path, serving_settings: ServingSettings
) -> None:
    publish(gold_root, "sample", serving_settings)
    (before,) = query(serving_settings, "SELECT count(*) FROM serving.procurement")[0]
    # A Gold manifest that declares more rows than its Parquet holds must not publish.
    broken_id = "sample-broken"
    rebuild_gold(gold_root, broken_id)
    path = gold_root / "manifests" / "gold" / "runs" / f"{broken_id}.json"
    manifest = json.loads(path.read_text())
    manifest["outputs"]["fct_procurement"]["rows"] += 1
    path.write_text(json.dumps(manifest))
    with pytest.raises(PublicationError, match="Gold declares"):
        publish(gold_root, broken_id, serving_settings)
    (after,) = query(serving_settings, "SELECT count(*) FROM serving.procurement")[0]
    assert after == before
    (status,) = query(
        serving_settings,
        "SELECT status FROM ops.publication WHERE gold_run_id = %s",
        (broken_id,),
    )[0]
    assert status == "failed"
    leftovers = query(
        serving_settings, "SELECT nspname FROM pg_namespace WHERE nspname LIKE 'serving_next%%'"
    )
    assert leftovers == []
    shutil.rmtree(gold_root / "gold" / f"run_id={broken_id}")


def test_unsucceeded_gold_run_is_refused(
    gold_root: Path, serving_settings: ServingSettings
) -> None:
    with pytest.raises(PublicationError, match="not a succeeded run"):
        publish(gold_root, "does-not-exist", serving_settings)
