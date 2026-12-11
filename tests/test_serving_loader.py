"""Tests du chargeur batch gold.serving_indicateurs_batch -> MongoDB."""

from datetime import datetime

import pytest

pytest.importorskip("pyspark")

from pyspark.sql import functions as F  # noqa: E402

import load_serving_batch as loader  # noqa: E402

SCHEMA = (
    "indicateur_id string, nom string, valeur double, unite string, type string, "
    "categorie string, category string, periode string, rang int, window_end string, "
    "updated_at string, source string, origine string, _processed_at timestamp"
)
ROWS = [
    ("ca_par_categorie", "CA", 100.0, "R$", "batch", "toys", "toys", "2017-01/2017-12",
     1, "2017-12-31T23:59:59Z", "2026-12-07T12:00:00Z", "lakehouse.gold.fait_ventes",
     "reel+synthetique", datetime(2026, 12, 7, 12, 0)),
    ("ca_par_categorie", "CA", 200.0, "R$", "batch", "health", "health", "2017-01/2017-12",
     2, "2017-12-31T23:59:59Z", "2026-12-07T12:00:00Z", "lakehouse.gold.fait_ventes",
     "reel+synthetique", datetime(2026, 12, 7, 12, 0)),
    ("commandes_par_heure", "Commandes", 5.0, "commandes", "batch", None, None, "00h",
     1, "2017-12-31T23:59:59Z", "2026-12-07T12:00:00Z", "lakehouse.gold.fait_ventes",
     "reel+synthetique", datetime(2026, 12, 7, 12, 0)),
    ("commandes_par_heure", "Commandes", 7.0, "commandes", "batch", None, None, "01h",
     2, "2017-12-31T23:59:59Z", "2026-12-07T12:00:00Z", "lakehouse.gold.fait_ventes",
     "reel+synthetique", datetime(2026, 12, 7, 12, 0)),
]


def frame(spark):
    return spark.createDataFrame(ROWS, SCHEMA)


def test_prepare_documents_adds_stable_unique_ids(spark):
    documents = loader.prepare_documents(frame(spark))
    ids = sorted(row["_id"] for row in documents.select("_id").collect())
    assert ids == [
        "ca_par_categorie|health",
        "ca_par_categorie|toys",
        "commandes_par_heure|00h",
        "commandes_par_heure|01h",
    ]
    assert "_processed_at" not in documents.columns


def test_validate_indicators_accepts_batch_cards(spark):
    loader.validate_indicators(loader.prepare_documents(frame(spark)))


def test_validate_indicators_rejects_unknown_card(spark):
    documents = loader.prepare_documents(frame(spark)).withColumn(
        "indicateur_id",
        F.when(F.col("indicateur_id") == "commandes_par_heure", "inconnu")
        .otherwise(F.col("indicateur_id")),
    )
    with pytest.raises(ValueError, match="inattendus"):
        loader.validate_indicators(documents)


def test_validate_indicators_rejects_missing_card(spark):
    documents = loader.prepare_documents(frame(spark)).where(
        F.col("indicateur_id") == "ca_par_categorie"
    )
    with pytest.raises(ValueError, match="absents"):
        loader.validate_indicators(documents)


def test_validate_indicators_rejects_empty_table(spark):
    with pytest.raises(ValueError, match="vide"):
        loader.validate_indicators(loader.prepare_documents(frame(spark)).limit(0))


def test_prepare_documents_rejects_missing_column(spark):
    with pytest.raises(ValueError, match="Colonnes manquantes"):
        loader.prepare_documents(frame(spark).drop("nom"))
