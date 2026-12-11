"""Tests du chargement des cartes batch dans MongoDB (identifiants stables, contrôle du volume)."""

import pytest

import load_serving_batch as load
import silver_to_gold as gold
from test_silver_to_gold import build_gold_inputs


def test_documents_get_stable_ids_and_no_technical_column(spark):
    inputs = build_gold_inputs(spark)
    docs = load.to_documents(gold.serving_indicateurs_batch(inputs["fact"], inputs["dim_produit"]))
    assert "_processed_at" not in docs.columns
    ids = sorted(r["_id"] for r in docs.collect())
    assert ids == ["ca_par_categorie|01", "ca_par_categorie|02",
                   "commandes_par_heure|11", "commandes_par_heure|16", "commandes_par_heure|21"]
    # même entrée -> mêmes _id : une relance remplace les documents au lieu d'en ajouter
    again = load.to_documents(gold.serving_indicateurs_batch(inputs["fact"], inputs["dim_produit"]))
    assert sorted(r["_id"] for r in again.collect()) == ids


def test_incomplete_serving_table_is_refused(spark):
    rows = [("ca_par_categorie", i) for i in range(1, 21)] + [("commandes_par_heure", i) for i in range(1, 25)]
    full = spark.createDataFrame(rows, "indicateur_id string, rang int")
    load.check_counts(full)  # 20 + 24 : accepté
    with pytest.raises(SystemExit):
        load.check_counts(full.where("rang <= 10"))
