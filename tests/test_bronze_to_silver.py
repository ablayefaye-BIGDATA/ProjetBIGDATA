"""Tests des transformations bronze -> silver (typage, normalisation, pseudonymisation,
quarantaine, dédoublonnage, intégrité référentielle)."""

import hashlib
from decimal import Decimal
from pathlib import Path

import pytest

import bronze_to_silver as silver
import olist_to_bronze as bronze

SALT = "sel-de-test-0123456789"
RUN_DATE = "2026-12-07"
ROOT = Path(__file__).resolve().parents[1]


def bronze_df(spark, spec, rows, origine="reel"):
    """DataFrame au format bronze : colonnes texte + origine + _ingest_date."""
    _, cols = bronze.OLIST_TABLES[spec]
    schema = ", ".join(f"{c} string" for c in cols) + ", origine string, _ingest_date string"
    df = spark.createDataFrame([tuple(r) + (origine, RUN_DATE) for r in rows], schema=schema)
    return df.withColumn("_ingest_date", df["_ingest_date"].cast("date"))


def expected_hash(value):
    return hashlib.sha256(f"{SALT}:{value}".encode()).hexdigest()


def motifs(rejected):
    return {r.cle: r.motif for r in rejected.collect()}


@pytest.fixture(scope="module")
def customers(spark):
    raw = bronze_df(spark, "olist_customers", [
        ("c1", "u1", "1151", " São Paulo ", "sp"),
        ("c2", "u1", "13056", "CAMPINAS", "SP"),
        ("c3", "u3", "20000", "rio", "XX"),          # état inconnu
        ("c1", "u1", "1151", " São Paulo ", "sp"),   # doublon exact : supprimé sans rejet
    ])
    valid, rejected = silver.transform_customers(raw, SALT, RUN_DATE)
    return valid.cache(), rejected.cache()


def test_customers_are_pseudonymized_and_normalized(customers):
    valid, rejected = customers
    rows = {r.customer_id_hash: r for r in valid.collect()}
    assert set(rows) == {expected_hash("c1"), expected_hash("c2")}
    c1 = rows[expected_hash("c1")]
    assert c1.customer_unique_id_hash == expected_hash("u1")
    assert (c1.zip_code_prefix, c1.city, c1.state) == ("01151", "sao paulo", "SP")
    assert c1.origine == "reel" and c1._processed_at is not None
    # Aucun identifiant en clair, ni en silver ni dans la copie conservée en quarantaine.
    everything = str(valid.collect()) + str(rejected.collect())
    for clear in ("'c1'", "'c3'", "'u1'", '"c3"', '"u3"'):
        assert clear not in everything
    assert motifs(rejected) == {expected_hash("c3"): "état inconnu"}


def test_conflicting_duplicates_go_to_quarantine(spark):
    raw = bronze_df(spark, "olist_sellers", [
        ("s1", "1001", "sao paulo", "SP"),
        ("s1", "1001", "santos", "SP"),     # même clé, contenu différent
        ("s2", "2002", "Belo Horizonte", "MG"),
        ("s2", "2002", "Belo Horizonte", "MG"),
    ])
    valid, rejected = silver.transform_sellers(raw, RUN_DATE)
    assert sorted(r.seller_id for r in valid.collect()) == ["s1", "s2"]
    assert [(r.cle, r.motif) for r in rejected.collect()] == [("s1", "doublon de clé")]


def test_orders_typing_rules_and_unknown_customer(spark, customers):
    valid_customers, _ = customers
    raw = bronze_df(spark, "olist_orders", [
        ("o1", "c1", "Delivered", "2017-10-02 10:56:33", "2017-10-02 11:07:15", "2017-10-04 19:55:00",
         "2017-10-10 21:25:13", "2017-10-18 00:00:00"),
        ("o2", "c2", "lost", "2017-10-02 10:00:00", None, None, None, "2017-10-18 00:00:00"),
        ("o3", "c2", "shipped", "pas une date", None, None, None, "2017-10-18 00:00:00"),
        ("o4", "c9", "shipped", "2017-10-02 10:00:00", None, None, None, "2017-10-18 00:00:00"),
        ("o5", "c2", "delivered", "2017-10-02 10:00:00", None, None, "2017-09-30 10:00:00", "2017-10-18 00:00:00"),
        ("o6", "c2", "approved", "2017-10-02 10:00:00", "02/10/2017", None, None, "2017-10-18 00:00:00"),
        ("o7", "c2", "created", "2017-10-02 10:00:00", "", None, None, "2017-10-18 00:00:00"),
    ], origine="synthetique")
    valid, rejected = silver.transform_orders(raw, valid_customers, SALT, RUN_DATE)
    rows = {r.order_id: r for r in valid.collect()}
    assert set(rows) == {"o1", "o7"}
    o1 = rows["o1"]
    assert o1.order_status == "delivered" and o1.customer_id_hash == expected_hash("c1")
    assert str(o1.purchase_ts) == "2017-10-02 10:56:33" and str(o1.estimated_delivery_date) == "2017-10-18"
    assert rows["o7"].approved_ts is None  # chaîne vide = valeur manquante, pas une erreur
    assert motifs(rejected) == {
        "o2": "statut inconnu",
        "o3": "date d'achat invalide",
        "o4": "client inconnu",
        "o5": "livraison avant l'achat",
        "o6": "date invalide",
    }
    assert {r.origine for r in rejected.collect()} == {"synthetique"}


def test_products_categories_and_measures(spark):
    raw = bronze_df(spark, "olist_products", [
        ("p1", "beleza_saude", "40", "287", "1", "225", "16", "10", "14"),
        ("p2", None, "10", "100", "1", "500", "10", "10", "10"),     # catégorie manquante
        ("p3", "pc_gamer", "10", "100", "1", "500", "10", "10", "10"),  # sans traduction
        ("p4", "beleza_saude", "10", "100", "1", "-5", "10", "10", "10"),
        ("p5", "beleza_saude", None, None, None, None, None, None, None),
    ])
    translation = bronze_df(spark, "product_category_translation", [("beleza_saude", "health_beauty")])
    valid, rejected = silver.transform_products(raw, translation, RUN_DATE)
    rows = {r.product_id: r for r in valid.collect()}
    assert rows["p1"].category == "health_beauty" and rows["p1"].name_length == 40
    assert rows["p2"].category == "unknown"
    assert rows["p3"].category == "pc_gamer"
    assert rows["p5"].weight_g is None
    assert motifs(rejected) == {"p4": "mesure produit invalide"}


def test_items_payments_reviews_reference_checks(spark):
    orders = spark.createDataFrame([("o1",)], "order_id string")
    products = spark.createDataFrame([("p1",)], "product_id string")
    sellers = spark.createDataFrame([("s1",)], "seller_id string")
    items = bronze_df(spark, "olist_order_items", [
        ("o1", "1", "p1", "s1", "2017-10-06 11:07:15", "29.99", "8.72"),
        ("o1", "2", "p1", "s1", "2017-10-06 11:07:15", "0", "8.72"),
        ("o9", "1", "p1", "s1", "2017-10-06 11:07:15", "10.00", "1.00"),
        ("o1", "3", "p7", "s1", "2017-10-06 11:07:15", "10.00", "1.00"),
    ])
    valid, rejected = silver.transform_order_items(items, orders, products, sellers, RUN_DATE)
    row = valid.first()
    assert valid.count() == 1 and row.price == Decimal("29.99") and row.order_item_id == 1
    assert motifs(rejected) == {"o1|2": "prix invalide", "o9|1": "commande inconnue", "o1|3": "produit inconnu"}

    payments = bronze_df(spark, "olist_order_payments", [
        ("o1", "1", "credit_card", "3", "38.71"),
        ("o1", "2", "not_defined", "1", "0.00"),
        ("o1", "3", "voucher", "0", "5.00"),
    ])
    valid, rejected = silver.transform_order_payments(payments, orders, RUN_DATE)
    assert [(r.payment_type, r.payment_installments) for r in valid.collect()] == [("credit_card", 3)]
    assert motifs(rejected) == {"o1|2": "type de paiement inconnu", "o1|3": "nombre d'échéances invalide"}

    reviews = bronze_df(spark, "olist_order_reviews", [
        ("r1", "o1", "5", None, "Ótimo\r\nproduto", "2018-01-18 00:00:00", "2018-01-18 21:46:59"),
        ("r2", "o1", "7", None, None, "2018-01-18 00:00:00", None),
        ("r3", "o9", "4", None, None, "2018-01-18 00:00:00", None),
    ])
    valid, rejected = silver.transform_order_reviews(reviews, orders, RUN_DATE)
    assert valid.first().review_comment_message == "Ótimo produto"
    assert motifs(rejected) == {"r2|o1": "note invalide", "r3|o9": "commande inconnue"}


def test_geolocation_exact_duplicates_and_outside_brazil(spark):
    raw = bronze_df(spark, "olist_geolocation", [
        ("1037", "-23.545", "-46.639", "sao paulo", "SP"),
        ("1037", "-23.545", "-46.639", "são paulo", "SP"),  # même ligne une fois normalisée
        ("28595", "42.18", "-8.72", "portugal", "RJ"),        # coordonnées hors du Brésil
    ])
    valid, rejected = silver.transform_geolocation(raw, RUN_DATE)
    assert [(r.zip_code_prefix, r.city) for r in valid.collect()] == [("01037", "sao paulo")]
    assert [r.motif for r in rejected.collect()] == ["coordonnées hors du Brésil"]


def test_quarantine_and_silver_schemas_match_ddl(spark, customers):
    valid, rejected = customers
    business, _ = silver.SILVER_TABLES["customers"]
    assert valid.columns == [n for n, _ in business] + [n for n, _ in silver.META_COLUMNS]
    assert rejected.columns == [n for n, _ in silver.QUARANTINE_COLUMNS]
    ddl_file = (ROOT / "sql/ddl/02_silver.sql").read_text(encoding="utf-8")
    for table in list(silver.SILVER_TABLES) + ["quarantaine"]:
        assert silver.silver_ddl(table) in ddl_file


def test_salt_is_required(monkeypatch):
    monkeypatch.setenv("PSEUDONYMIZATION_SALT", "change_me_long_random_string")
    with pytest.raises(SystemExit):
        silver.load_salt()
    monkeypatch.setenv("PSEUDONYMIZATION_SALT", SALT)
    assert silver.load_salt() == SALT
