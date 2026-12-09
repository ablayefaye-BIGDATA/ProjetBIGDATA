"""Tests du générateur d'historique synthétique (règles de la fiche de cadrage)."""

import datetime as dt
from decimal import Decimal

import pytest

import generate_synth_history as gen
import olist_to_bronze as bronze

REPLICAS, SEED = 3, 42
VALID_ORDERS = ("o1", "o2")  # o3 n'a pas d'article, o4 a des dates dans le désordre


def as_rows(spark, spec, rows):
    _, cols = bronze.OLIST_TABLES[spec]
    return spark.createDataFrame([tuple(r) for r in rows], schema=", ".join(f"{c} string" for c in cols))


@pytest.fixture(scope="module")
def sources(spark):
    return {
        "olist_orders": as_rows(spark, "olist_orders", [
            ("o1", "c1", "delivered", "2017-10-02 10:56:33", "2017-10-02 11:07:15", "2017-10-04 19:55:00",
             "2017-10-10 21:25:13", "2017-10-18 00:00:00"),
            ("o2", "c2", "canceled", "2018-08-08 08:38:49", None, None, None, "2018-08-23 00:00:00"),
            ("o3", "c3", "unavailable", "2017-11-16 15:09:28", "2017-11-16 15:26:57", None, None,
             "2017-12-05 00:00:00"),
            ("o4", "c4", "delivered", "2018-02-13 21:18:39", "2018-02-14 03:30:00", "2018-02-13 10:00:00",
             "2018-02-20 18:00:00", "2018-03-05 00:00:00"),  # expédiée avant d'être validée
        ]),
        "olist_order_items": as_rows(spark, "olist_order_items", [
            ("o1", "1", "p1", "s1", "2017-10-06 11:07:15", "29.99", "8.72"),
            ("o1", "2", "p2", "s1", "2017-10-06 11:07:15", "10.00", "8.72"),
            ("o2", "1", "p3", "s2", "2018-08-12 08:38:49", "118.70", "22.76"),
            ("o4", "1", "p1", "s1", "2018-02-19 03:30:00", "29.99", "7.39"),
        ]),
        "olist_order_payments": as_rows(spark, "olist_order_payments", [
            ("o1", "1", "credit_card", "3", "40.00"),
            ("o1", "2", "voucher", "1", "18.00"),  # total d'origine 58,00 : écart de 0,57 avec les articles
            ("o2", "1", "boleto", "1", "141.46"),
            ("o3", "1", "credit_card", "1", "50.00"),
            ("o4", "1", "credit_card", "1", "37.38"),
        ]),
        "olist_order_reviews": as_rows(spark, "olist_order_reviews", [
            ("r1", "o1", "4", "titre", "commentaire", "2017-10-11 00:00:00", "2017-10-12 03:43:48"),
        ]),
        "olist_customers": as_rows(spark, "olist_customers", [
            ("c1", "u1", "03149", "sao paulo", "SP"),
            ("c2", "u1", "13056", "campinas", "SP"),  # même client unique : client récurrent
            ("c3", "u3", "20000", "rio de janeiro", "RJ"),
            ("c4", "u4", "30000", "belo horizonte", "MG"),
        ]),
    }


@pytest.fixture(scope="module")
def synth(sources):
    return {t: df.cache() for t, df in gen.generate(sources, REPLICAS, SEED).items()}


def test_only_valid_templates_are_copied(sources):
    templates = gen.valid_template_orders(
        sources["olist_orders"], sources["olist_order_items"], sources["olist_order_payments"])
    assert sorted(r.order_id for r in templates.collect()) == list(VALID_ORDERS)


def test_volume_schema_and_references(synth):
    orders = synth["olist_orders"]
    assert orders.count() == REPLICAS * len(VALID_ORDERS)
    for table, df in synth.items():
        assert df.columns == list(bronze.OLIST_TABLES[table][1])  # même format que le fichier Olist
    for table in ("olist_order_items", "olist_order_payments", "olist_order_reviews"):
        assert synth[table].join(orders, "order_id", "left_anti").count() == 0, table
    # Chaque commande a au moins un article et un client existant.
    assert orders.join(synth["olist_order_items"], "order_id", "left_anti").count() == 0
    assert orders.join(synth["olist_customers"], "customer_id", "left_anti").count() == 0
    assert orders.where("order_id in ('o1', 'o2', 'o3', 'o4')").count() == 0


def test_dates_in_order_and_seasonality_kept(synth):
    original = dt.datetime(2017, 10, 2, 10, 56, 33)
    rows = synth["olist_orders"].where("order_status = 'delivered'").collect()
    years = []
    for row in rows:
        dates = [dt.datetime.strptime(getattr(row, c), "%Y-%m-%d %H:%M:%S") for c in gen.ORDER_DATES]
        assert dates == sorted(dates)  # achat <= validation <= expédition <= livraison
        delta = dates[0] - original
        assert delta.seconds == 0 and delta.days % 7 == 0  # même heure, même jour de semaine
        k = round(delta.days / gen.DAYS_PER_YEAR)
        assert abs(delta.days - k * gen.DAYS_PER_YEAR) <= 3.5  # même période de l'année
        years.append(k)
    assert sorted(years) == list(range(1, REPLICAS + 1))  # copie n°k décalée de k années
    canceled = synth["olist_orders"].where("order_status = 'canceled'").first()
    assert canceled.order_approved_at is None  # les valeurs manquantes restent manquantes


def test_payments_equal_items_plus_freight(synth):
    items = synth["olist_order_items"].groupBy("order_id").agg(
        {"price": "collect_list", "freight_value": "collect_list"}).collect()
    totals = {r.order_id: sum(Decimal(x) for x in r["collect_list(price)"] + r["collect_list(freight_value)"])
              for r in items}
    paid = {}
    for r in synth["olist_order_payments"].collect():
        paid[r.order_id] = paid.get(r.order_id, Decimal(0)) + Decimal(r.payment_value)
    assert paid == totals  # égalité exacte au centime
    assert all(Decimal(r.payment_value) >= 0 for r in synth["olist_order_payments"].collect())
    # Types et échéances du modèle conservés.
    o1_payments = synth["olist_order_payments"].where("payment_type = 'voucher'").collect()
    assert len(o1_payments) == REPLICAS and all(r.payment_installments == "1" for r in o1_payments)


def test_price_factor_bounds(synth):
    factors = [float(r.price) / 29.99 for r in synth["olist_order_items"].where("product_id = 'p1'").collect()]
    assert len(factors) == REPLICAS and all(0.9 <= f <= 1.1 for f in factors)


def test_reviews_without_text_and_repeat_customers_kept(synth):
    reviews = synth["olist_order_reviews"].collect()
    assert len(reviews) == REPLICAS
    assert all(r.review_comment_message is None and r.review_score == "4" for r in reviews)
    per_unique = synth["olist_customers"].groupBy("customer_unique_id").count().collect()
    # u1 avait 2 commandes chez Olist : chaque copie garde un client récurrent à 2 commandes.
    assert len(per_unique) == REPLICAS and all(r["count"] == 2 for r in per_unique)


def test_generation_is_deterministic(sources, synth):
    again = gen.generate(sources, REPLICAS, SEED)["olist_order_payments"]
    assert sorted(again.collect()) == sorted(synth["olist_order_payments"].collect())
    other_seed = gen.generate(sources, REPLICAS, SEED + 1)["olist_orders"]
    assert other_seed.join(synth["olist_orders"], "order_id").count() == 0


def test_max_years_keeps_history_before_ingest_date():
    years = gen.max_years_for("2026-12-07")
    assert years == 8
    assert gen.OLIST_LAST_DAY + dt.timedelta(weeks=gen.weeks_for_years(years)) <= dt.date(2026, 12, 7)


def test_synth_source_tables_and_origine():
    assert bronze.SOURCES["synth"]["olist_orders"] == "synth_orders"
    assert set(bronze.SOURCES["synth"]) == set(gen.SYNTH_TABLES)
    assert bronze.ORIGINES == {"olist": "reel", "synth": "synthetique"}
    ddl = bronze.bronze_ddl("olist_customers", table="synth_customers")
    assert "lakehouse.bronze.synth_customers" in ddl and "origine STRING" in ddl
