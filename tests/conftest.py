import os
import sys

import pytest


@pytest.fixture(scope="session")
def spark():
    """Local Spark session for Silver tests (skipped if pyspark is not installed)."""
    pyspark = pytest.importorskip("pyspark")  # noqa: F841
    from pyspark.sql import SparkSession

    # Spark starts Python worker processes with the command `python`. On Windows that can resolve
    # to the Microsoft Store stub instead of this venv, so point workers at the current interpreter.
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)

    s = (
        SparkSession.builder.master("local[1]")
        .appName("silver-tests")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "1")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    yield s
    s.stop()
