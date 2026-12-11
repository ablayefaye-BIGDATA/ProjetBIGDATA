"""Configuration commune des tests : chemins d'import et session Spark locale."""

import os
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
for sub in ("spark/batch", "spark/streaming", "ingestion/olist", "serving"):
    sys.path.insert(0, str(ROOT / sub))

# Les workers PySpark doivent utiliser le même interpréteur que les tests.
os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)


@pytest.fixture(scope="session")
def spark():
    from pyspark.sql import SparkSession

    session = (
        SparkSession.builder.master("local[1]")
        .appName("datapulse-tests")
        .config("spark.sql.shuffle.partitions", "1")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.session.timeZone", "UTC")
        # Comme dans les jobs (et par défaut en Spark 3.5) : valeur illisible -> NULL.
        .config("spark.sql.ansi.enabled", "false")
        .getOrCreate()
    )
    yield session
    session.stop()
