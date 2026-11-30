"""Local, batch-only Spark session (ADR 0006).

``local[2]`` inside the calling Python process: no master, no workers, no daemon, no UI, and
the driver binds to 127.0.0.1 only. Workers use this interpreter (``sys.executable``), so the
uv environment is the only Python involved. The session is stopped when the block exits.
"""

import logging
import os
import sys
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path

from pyspark.sql import SparkSession

SPARK_CONF: dict[str, str] = {
    "spark.master": "local[2]",
    "spark.app.name": "procintel-silver",
    "spark.ui.enabled": "false",
    "spark.ui.showConsoleProgress": "false",
    "spark.driver.bindAddress": "127.0.0.1",
    "spark.driver.host": "127.0.0.1",
    "spark.driver.memory": "1g",
    "spark.eventLog.enabled": "false",
    "spark.sql.session.timeZone": "UTC",
    "spark.sql.parquet.compression.codec": "zstd",
    "spark.sql.shuffle.partitions": "4",
    "spark.sql.ansi.enabled": "true",
}


@contextmanager
def spark_session(work_dir: Path) -> Iterator[SparkSession]:
    """A local Spark session whose scratch space lives under `work_dir` (never the repo).

    An already active session (e.g. the test suite's shared one) is reused and left running;
    a session created here is stopped on exit. The JVM is a child of this Python process
    and ends with it.
    """
    # py4j logs every connection close at INFO, also from finalizers at interpreter exit.
    logging.getLogger("py4j").setLevel(logging.WARNING)
    active = SparkSession.getActiveSession()
    if active is not None:
        yield active
        return
    os.environ["SPARK_LOCAL_IP"] = "127.0.0.1"
    os.environ["PYSPARK_PYTHON"] = sys.executable
    os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable
    work_dir.mkdir(parents=True, exist_ok=True)
    builder = SparkSession.builder
    for key, value in SPARK_CONF.items():
        builder = builder.config(key, value)
    spark = (
        builder.config("spark.local.dir", str(work_dir / "local"))
        .config("spark.sql.warehouse.dir", str(work_dir / "warehouse"))
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")
    try:
        yield spark
    finally:
        spark.stop()
