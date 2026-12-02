"""Session fixtures shared by the Silver tests.

- ``spark``: one local Spark session (local[2], no UI, 127.0.0.1) for the whole test session,
  stopped at the end; its scratch space lives in pytest's temporary directory.
- ``sample_root``: the complete offline pipeline (``procintel pipeline sample``) run once.
"""

from collections.abc import Iterator
from pathlib import Path

import pytest
from comprasgov_testkit import CSV
from comprasgov_testkit import SAMPLE as COMPRAS_SAMPLE
from pncp_testkit import SAMPLE as PNCP_SAMPLE
from pyspark.sql import SparkSession

from procurement_intel.cli import main
from procurement_intel.silver.spark import spark_session


@pytest.fixture(scope="session")
def spark(tmp_path_factory: pytest.TempPathFactory) -> Iterator[SparkSession]:
    with spark_session(tmp_path_factory.mktemp("spark")) as session:
        yield session


@pytest.fixture(autouse=True)
def _release_spark_caches() -> Iterator[None]:
    """Drop cached frames after each test.

    ``build_silver`` caches its intermediate frames for the duration of one build. The suite
    runs dozens of builds in one shared session; without this, the cached plans pile up until
    they fill the 1 GB driver heap and the run stalls in garbage collection.
    """
    yield
    active = SparkSession.getActiveSession()
    if active is not None:
        active.catalog.clearCache()


def run_sample(data_root: Path) -> int:
    return main(
        [
            "pipeline",
            "sample",
            "--pncp-fixtures",
            str(PNCP_SAMPLE),
            "--compras-fixtures",
            str(COMPRAS_SAMPLE),
            "--compras-csv",
            str(CSV),
            "--cnpj-fixtures",
            str(Path(__file__).parent / "fixtures" / "cnpj" / "sample"),
            "--data-root",
            str(data_root),
        ]
    )


@pytest.fixture(scope="session")
def sample_root(spark: SparkSession, tmp_path_factory: pytest.TempPathFactory) -> Path:
    data_root = tmp_path_factory.mktemp("full-sample") / "data"
    assert run_sample(data_root) == 0
    return data_root
