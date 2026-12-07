"""Tests du générateur d'historique synthétique (volume, cohérence, réalisme, déterminisme)."""

import datetime as dt

import pytest

import generate_synth_history as gen
import olist_to_bronze as bronze

REPLICAS, SEED, MAX_WEEKS = 3, 42, 400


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
        ]),
        "olist_order_items": as_rows(spark, "olist_order_items", [
            ("o1", "1", "p1", "s1", "2017-10-06 11:07:15", "29.99", "8.72"),
            ("o1", "2", "p2", "s1", "2017-10-06 11:07:15", "10.00", "8.72"),
            ("o2", "1", "p3", "s2", "2018-08-12 08:38:49", "118.70", "22.76"),
        ]),
        "olist_order_payments": as_rows(spark, "olist_order_payments", [
            ("o1", "1", "credit_card", "1", "57.43"),
            ("o2", "1", "boleto", "1", "141.46"),
        ]),
        "olist_order_reviews": as_rows(spark, "olist_order_reviews", [
            ("r1", "o1", "4", "titre", "commentaire", "2017-10-11 00:00:00", "2017-10-12 03:43:48"),
        ]),
        "olist_customers": as_rows(spark, "olist_customers", [
            ("c1", "u1", "03149", "sao paulo", "SP"),
            ("c2", "u1", "13056", "campinas", "SP"),  # même client unique : client récurrent
        ]),
    }


@pytest.fixture(scope="module")
def synth(sources):
    return {t: df.cache() for t, df in gen.generate(sources, REPLICAS, SEED, MAX_WEEKS).items()}


def test_volume_and_schema(sources, synth):
    for table, df in synth.items():
        assert df.columns == list(bronze.OLIST_TABLES[table][1])  # même format que le fichier Olist
        assert df.count() == REPLICAS * sources[table].count()
    assert synth["olist_orders"].select("order_id").distinct().count() == REPLICAS * 2


def test_children_point_to_synthetic_orders(synth):
    orders = synth["olist_orders"]
    for table in ("olist_order_items", "olist_order_payments", "olist_order_reviews"):
        orphans = synth[table].join(orders, "order_id", "left_anti").count()
        assert orphans == 0, table
    assert synth["olist_customers"].join(orders, "customer_id", "left_anti").count() == 0
    # Les identifiants Olist d'origine ne réapparaissent pas.
    assert orders.where("order_id in ('o1', 'o2')").count() == 0


def test_shift_keeps_weekday_and_hour(synth):
    original = dt.datetime(2017, 10, 2, 10, 56, 33)
    rows = synth["olist_orders"].where("order_status = 'delivered'").collect()
    for row in rows:
        ts = dt.datetime.strptime(row.order_purchase_timestamp, "%Y-%m-%d %H:%M:%S")
        delta = ts - original
        assert delta.days % 7 == 0 and delta.seconds == 0 and ts > original
        # Toutes les dates de la commande sont décalées du même nombre de semaines.
        delivered = dt.datetime.strptime(row.order_delivered_customer_date, "%Y-%m-%d %H:%M:%S")
        assert delivered - ts == dt.datetime(2017, 10, 10, 21, 25, 13) - original
    canceled = synth["olist_orders"].where("order_status = 'canceled'").first()
    assert canceled.order_approved_at is None  # les valeurs manquantes restent manquantes


def test_prices_scaled_consistently(synth):
    items = synth["olist_order_items"].groupBy("order_id").agg({"price": "sum", "freight_value": "sum"})
    pays = synth["olist_order_payments"].groupBy("order_id").agg({"payment_value": "sum"})
    for row in items.join(pays, "order_id").collect():
        total_items = row["sum(price)"] + row["sum(freight_value)"]
        assert row["sum(payment_value)"] == pytest.approx(total_items, abs=0.05)
    factors = [float(r.price) / 29.99 for r in synth["olist_order_items"].where("product_id = 'p1'").collect()]
    assert all(0.9 <= f <= 1.1 for f in factors)


def test_reviews_without_text_and_repeat_customers_kept(synth):
    reviews = synth["olist_order_reviews"].collect()
    assert all(r.review_comment_message is None and r.review_score == "4" for r in reviews)
    customers = synth["olist_customers"]
    # u1 avait 2 commandes chez Olist : chaque copie garde un client récurrent à 2 commandes.
    per_unique = customers.groupBy("customer_unique_id").count().collect()
    assert len(per_unique) == REPLICAS and all(r["count"] == 2 for r in per_unique)


def test_generation_is_deterministic(sources, synth):
    again = gen.generate(sources, REPLICAS, SEED, MAX_WEEKS)["olist_order_items"]
    assert sorted(again.collect()) == sorted(synth["olist_order_items"].collect())
    other_seed = gen.generate(sources, REPLICAS, SEED + 1, MAX_WEEKS)["olist_orders"]
    assert other_seed.join(synth["olist_orders"], "order_id").count() == 0


def test_max_weeks_keeps_history_before_ingest_date():
    weeks = gen.max_weeks_for("2026-12-07")
    assert gen.OLIST_LAST_DAY + dt.timedelta(weeks=weeks) <= dt.date(2026, 12, 7)


def test_synth_source_maps_to_synth_tables():
    assert bronze.SOURCES["synth"]["olist_orders"] == "synth_orders"
    assert set(bronze.SOURCES["synth"]) == set(gen.SYNTH_TABLES)
    assert "lakehouse.bronze.synth_customers" in bronze.bronze_ddl("olist_customers", table="synth_customers")
