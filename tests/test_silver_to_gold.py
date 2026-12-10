"""Tests des transformations silver -> gold (schéma en étoile, indicateurs 6 à 9,
références historiques des indicateurs croisés 4 et 5)."""

import re
from decimal import Decimal
from pathlib import Path

import pytest
from pyspark.sql import functions as F

import silver_to_gold as gold

ROOT = Path(__file__).resolve().parents[1]


def frame(spark, schema, rows, timestamps=(), dates=()):
    """DataFrame silver ; les horodatages sont donnés en texte et lus en UTC."""
    df = spark.createDataFrame(rows, schema)
    for c in timestamps:
        df = df.withColumn(c, F.to_timestamp(c))
    for c in dates:
        df = df.withColumn(c, F.to_date(c))
    return df


def build_gold_inputs(spark):
    """Petit jeu silver -> faits et dimensions gold (réutilisé par test_run_sql.py)."""
    orders = frame(spark, "order_id string, customer_id_hash string, order_status string, purchase_ts string, "
                          "delivered_customer_ts string, estimated_delivery_date string, origine string", [
        ("o1", "h1", "delivered", "2017-10-02 10:30:00", "2017-10-10 10:30:00", "2017-10-09", "reel"),  # lundi, en retard
        ("o2", "h2", "delivered", "2017-10-07 15:00:00", "2017-10-09 03:00:00", "2017-10-20", "reel"),  # samedi
        ("o3", "h1", "canceled", "2017-11-01 09:00:00", None, "2017-11-20", "reel"),                    # non vendue
        ("o4", "h2", "shipped", "2017-11-05 20:00:00", None, "2017-11-25", "synthetique"),
    ], timestamps=["purchase_ts", "delivered_customer_ts"], dates=["estimated_delivery_date"])
    items = frame(spark, "order_id string, order_item_id int, product_id string, seller_id string, "
                         "price decimal(12,2), freight_value decimal(12,2)", [
        ("o1", 1, "p1", "s1", Decimal("100.00"), Decimal("10.00")),
        ("o1", 2, "p2", "s1", Decimal("50.00"), Decimal("5.00")),
        ("o2", 1, "p1", "s1", Decimal("20.00"), Decimal("2.00")),
        ("o3", 1, "p2", "s1", Decimal("999.00"), Decimal("1.00")),
        ("o4", 1, "p2", "s1", Decimal("30.00"), Decimal("3.00")),
    ])
    payments = frame(spark, "order_id string, payment_sequential int, payment_type string, "
                            "payment_installments int, payment_value decimal(12,2)", [
        ("o1", 1, "voucher", 1, Decimal("15.00")),
        ("o1", 2, "credit_card", 3, Decimal("150.00")),
        ("o2", 1, "boleto", 1, Decimal("22.00")),
    ])
    reviews = frame(spark, "order_id string, review_score int", [("o1", 5), ("o1", 3), ("o2", 4)])
    customers = frame(spark, "customer_id_hash string, state string", [("h1", "SP"), ("h2", "RJ")])
    products = frame(spark, "product_id string, category string, category_pt string, weight_g int, "
                            "length_cm int, height_cm int, width_cm int, photos_qty int", [
        ("p1", "health_beauty", "beleza_saude", 200, 10, 10, 10, 1),
        ("p2", "toys", "brinquedos", 500, 20, 20, 20, 2),
    ])
    fact = gold.build_fait_ventes(orders, items, payments, reviews, customers).cache()
    dim_produit = gold.build_dim_produit(products).cache()
    return {"orders": orders, "fact": fact, "dim_produit": dim_produit,
            "dim_geographie": gold.build_dim_geographie(spark)}


@pytest.fixture(scope="module")
def silver(spark):
    return build_gold_inputs(spark)


def test_fact_measures_and_order_attributes(silver):
    rows = {(r.order_id, r.order_item_id): r for r in silver["fact"].collect()}
    assert len(rows) == 5
    o1 = rows[("o1", 1)]
    assert o1.montant == Decimal("110.00") and o1.nb_articles_commande == 2
    assert (o1.type_paiement, o1.nb_echeances) == ("credit_card", 3)  # paiement principal = le plus gros
    assert o1.note_avis == 4.0 and o1.delai_livraison_jours == 8.0 and o1.en_retard is True
    assert o1.etat_client == "SP" and o1.temps_key == 2017100210 and o1.origine == "reel"
    o2 = rows[("o2", 1)]
    assert o2.delai_livraison_jours == 1.5 and o2.en_retard is False
    assert rows[("o3", 1)].est_vendue is False and rows[("o3", 1)].en_retard is None
    assert rows[("o4", 1)].type_paiement is None and rows[("o4", 1)].origine == "synthetique"


def test_dim_temps_covers_every_sale(spark, silver):
    dim = gold.build_dim_temps(silver["orders"]).cache()
    assert dim.count() == 34 * 24 + 21  # du 2017-10-02 00h au 2017-11-05 20h inclus
    assert dim.select("temps_key").distinct().count() == dim.count()
    monday = dim.where("temps_key = 2017100210").first()
    assert (monday.jour_semaine, monday.nom_jour, monday.est_weekend, monday.heure) == (1, "lundi", False, 10)
    saturday = dim.where("temps_key = 2017100715").first()
    assert (saturday.nom_jour, saturday.est_weekend, saturday.nom_mois) == ("samedi", True, "octobre")
    assert silver["fact"].join(dim, "temps_key", "left_anti").count() == 0


def test_batch_indicators_exclude_unsold_orders(silver):
    ca = {(r.annee_mois, r.categorie): r for r in
          gold.ind_ca_mensuel_categorie(silver["fact"], silver["dim_produit"]).collect()}
    assert {k: (v.ca, v.nb_commandes, v.nb_articles) for k, v in ca.items()} == {
        ("2017-10", "health_beauty"): (Decimal("132.00"), 2, 2),
        ("2017-10", "toys"): (Decimal("55.00"), 1, 1),
        ("2017-11", "toys"): (Decimal("33.00"), 1, 1),  # o3 annulée exclue, o4 synthétique incluse
    }
    basket = {r.annee_mois: (r.nb_commandes, r.panier_moyen) for r in gold.ind_panier_moyen(silver["fact"]).collect()}
    assert basket == {"2017-10": (2, Decimal("93.50")), "2017-11": (1, Decimal("33.00"))}
    delay = {(r.annee_mois, r.etat): (r.nb_commandes_livrees, r.delai_moyen_jours, r.taux_retard)
             for r in gold.ind_delai_livraison(silver["fact"]).collect()}
    assert delay == {("2017-10", "SP"): (1, 8.0, 1.0), ("2017-10", "RJ"): (1, 1.5, 0.0)}


def test_top_categories_by_state(silver, monkeypatch):
    monkeypatch.setattr(gold, "TOP_N", 1)
    top = {r.etat: (r.rang, r.categorie, r.ca, r.nom_etat) for r in gold.ind_top_categories_etat(
        silver["fact"], silver["dim_produit"], silver["dim_geographie"]).collect()}
    assert top == {"SP": (1, "health_beauty", Decimal("165.00") - Decimal("55.00"), "São Paulo"),
                   "RJ": (1, "toys", Decimal("33.00"), "Rio de Janeiro")}


def test_reference_tables_use_real_history_only(silver):
    shares = {r.categorie: r for r in gold.ref_part_categorie(silver["fact"], silver["dim_produit"]).collect()}
    assert set(shares) == {"health_beauty", "toys"}
    assert shares["toys"].ca == Decimal("55.00")  # la vente synthétique o4 (33,00) n'est pas comptée
    assert shares["health_beauty"].part_commandes == pytest.approx(2 / 3, abs=1e-6)
    assert sum(s.part_ca for s in shares.values()) == pytest.approx(1.0, abs=1e-5)

    index = {(r.jour_semaine, r.heure): r for r in gold.ref_indice_horaire(silver["fact"]).collect()}
    assert set(index) == {(1, 10), (6, 15)}  # o4 (dimanche 20h, synthétique) exclue
    assert index[(1, 10)].indice_jour_heure == pytest.approx(165 / (187 / 168), abs=1e-3)
    assert index[(1, 10)].indice_heure == pytest.approx(165 / (187 / 24), abs=1e-3)
    assert index[(6, 15)].nom_jour == "samedi"


def test_gold_has_no_personal_data_and_matches_ddl():
    for table, (columns, _) in gold.GOLD_TABLES.items():
        for name, _ in columns:
            assert not any(word in name for word in ("customer", "client_id", "zip", "city", "ville", "code_postal")), \
                f"{table}.{name}"
    assert len(gold.BRAZIL_STATES) == 27
    ddl_file = (ROOT / "sql/ddl/03_gold.sql").read_text(encoding="utf-8")
    for table in gold.GOLD_TABLES:
        assert gold.gold_ddl(table) in ddl_file


def test_serving_documents_follow_dashboard_contract(silver):
    """Format attendu par les cartes Metabase ca_par_categorie et commandes_par_heure."""
    rows = gold.serving_indicateurs_batch(silver["fact"], silver["dim_produit"]).collect()
    by_category = sorted((r for r in rows if r.indicateur_id == "ca_par_categorie"), key=lambda r: r.rang)
    assert [(r.rang, r.categorie, r.category, r.valeur) for r in by_category] == [
        (1, "health_beauty", "health_beauty", 132.0), (2, "toys", "toys", 88.0)]  # o3 annulée exclue
    assert {r.periode for r in by_category} == {"2017-10/2017-11"}
    by_hour = sorted((r for r in rows if r.indicateur_id == "commandes_par_heure"), key=lambda r: r.periode)
    assert [(r.periode, r.valeur, r.categorie) for r in by_hour] == [("10h", 1.0, None), ("15h", 1.0, None),
                                                                     ("20h", 1.0, None)]
    for r in rows:
        assert (r.type, r.source, r.window_end) == ("batch", "lakehouse.gold.fait_ventes", "2017-11-05T20:00:00Z")
        # Chaîne ISO UTC, comme le streaming (une date BSON serait triée avant toute chaîne).
        assert re.fullmatch(r"\d{4}-\d\d-\d\dT\d\d:\d\d:\d\dZ", r.updated_at)
