"""Tests des requêtes analytiques gold : découpage du fichier et exécution de chaque requête
sur un petit schéma en étoile construit par les fonctions de silver_to_gold."""

from decimal import Decimal
from pathlib import Path

import pytest

import run_sql
import silver_to_gold as gold
from test_silver_to_gold import build_gold_inputs

QUERIES = Path(__file__).resolve().parents[1] / "sql/analyses/requetes_gold.sql"


def test_parse_statements_ignores_comments():
    text = ("-- en-tête ; avec un point-virgule dans un commentaire\n\n"
            "-- Requête A : première\n-- détail ;\nSELECT 1\n  AS a;\n\n"
            "-- Requête B : seconde\nSELECT 2 AS b;\n")
    assert run_sql.parse_statements(text) == [("Requête A : première", "SELECT 1\n  AS a"),
                                               ("Requête B : seconde", "SELECT 2 AS b")]
    with pytest.raises(ValueError):
        run_sql.parse_statements("SELECT 1")


@pytest.fixture(scope="module")
def results(spark):
    inputs = build_gold_inputs(spark)
    sellers = spark.createDataFrame([("s1", "SP")], "seller_id string, state string")
    views = {
        "fait_ventes": inputs["fact"],
        "dim_temps": gold.build_dim_temps(inputs["orders"]),
        "dim_produit": inputs["dim_produit"],
        "dim_geographie": inputs["dim_geographie"],
        "dim_vendeur": gold.build_dim_vendeur(sellers),
        "ref_part_categorie": gold.ref_part_categorie(inputs["fact"], inputs["dim_produit"]),
        "serving_indicateurs_batch": gold.serving_indicateurs_batch(inputs["fact"], inputs["dim_produit"]),
    }
    for name, df in views.items():
        df.createOrReplaceTempView(f"test_gold_{name}")
    return {title: df.collect() for title, df in run_sql.run_file(spark, str(QUERIES), table_prefix="test_gold_")}


def test_at_least_five_titled_queries_all_run(results):
    assert len(results) >= 5
    for title, rows in results.items():
        assert title.startswith("Requête"), title
        assert rows, f"aucun résultat pour : {title}"


def query(results, number):
    return next(rows for title, rows in results.items() if title.startswith(f"Requête {number} "))


def test_selected_results(results):
    yearly = {(r.annee, r.origine): r for r in query(results, 1)}
    assert yearly[(2017, "reel")].ca == Decimal("187.00") and yearly[(2017, "reel")].croissance_pct is None
    pareto = query(results, 2)
    assert [r.categorie for r in pareto] == ["health_beauty", "toys"]
    assert pareto[0].dans_les_80_pct is True and pareto[1].part_cumulee_pct == pytest.approx(100.0)
    logistics = {r.etat: r for r in query(results, 3)}
    assert logistics["SP"].taux_retard_pct == 100.0 and logistics["RJ"].delai_moyen_jours == 1.5
    sellers = query(results, 5)
    assert sellers[0].rang == 1 and sellers[0].part_region_pct == 100.0


def test_dashboard_cards_match_star_schema(results):
    """Requête 8 : les cartes batch publiées correspondent au recalcul depuis la table de faits."""
    check = {r.indicateur_id: r for r in query(results, 8)}
    assert (check["ca_par_categorie"].lignes_dashboard, check["ca_par_categorie"].ecarts) == (2, 0)
    assert (check["commandes_par_heure"].lignes_recalculees, check["commandes_par_heure"].ecarts) == (3, 0)
