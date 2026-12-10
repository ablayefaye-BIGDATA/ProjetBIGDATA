"""Tests des contrôles qualité exécutés par le DAG (unicité, non-nul, fraîcheur, intégrité,
quarantaine, volume) : chaque contrôle doit passer sur des données saines et échouer sinon."""

import datetime as dt

import quality_checks as qc

RUN_DATE = dt.date(2026, 12, 7)


def test_unique_keys(spark):
    df = spark.createDataFrame([("o1", 1), ("o1", 2), ("o2", 1), ("o2", 1)], "order_id string, item int")
    assert qc.check_unique(df, "t", ["order_id", "item"]).ok is False
    result = qc.check_unique(df, "t", ["order_id", "item"])
    assert result.valeur == 1.0 and result.controle == "unicite"
    assert qc.check_unique(df.dropDuplicates(), "t", ["order_id", "item"]).ok


def test_required_columns_not_null(spark):
    df = spark.createDataFrame([("o1", None), ("o2", "x"), (None, None)], "a string, b string")
    results = {r.detail: r for r in qc.check_not_null(df, "t", ["a", "b"])}
    assert (results["a"].valeur, results["a"].ok) == (1.0, False)
    assert (results["b"].valeur, results["b"].ok) == (2.0, False)
    assert all(r.ok for r in qc.check_not_null(df.where("a = 'o2'"), "t", ["a", "b"]))


def test_not_empty(spark):
    df = spark.createDataFrame([("o1",)], "a string")
    assert qc.check_not_empty(df, "t").ok
    assert qc.check_not_empty(df.where("a = 'zz'"), "t").ok is False


def test_referential_integrity_ignores_null_keys(spark):
    fact = spark.createDataFrame([("p1",), ("p2",), (None,)], "produit_key string")
    dim = spark.createDataFrame([("p1",)], "produit_key string")
    result = qc.check_references(fact, "produit_key", dim, "produit_key", "gold.fait", "gold.dim")
    assert (result.valeur, result.ok) == (1.0, False)
    assert "produit_key -> gold.dim.produit_key" == result.detail
    assert qc.check_references(fact.where("produit_key = 'p1'"), "produit_key", dim, "produit_key", "f", "d").ok


def test_freshness():
    assert qc.check_ingest_date(RUN_DATE, RUN_DATE, "silver.orders").ok
    late = qc.check_ingest_date(dt.date(2026, 12, 5), RUN_DATE, "silver.orders")
    assert (late.valeur, late.ok) == (2.0, False)
    assert qc.check_ingest_date(None, RUN_DATE, "silver.orders").ok is False
    now = dt.datetime(2026, 12, 7, 12, 0)
    assert qc.check_rewritten(now - dt.timedelta(hours=2), now, 24, "gold.t").ok
    old = qc.check_rewritten(now - dt.timedelta(hours=30), now, 24, "gold.t")
    assert (old.valeur, old.ok) == (30.0, False)
    assert qc.check_rewritten(None, now, 24, "gold.t").ok is False


def test_quarantine_rate_and_report():
    good = qc.check_quarantine_rate(55, 5_303_722, 0.01)
    bad = qc.check_quarantine_rate(200, 800, 0.01)
    assert good.ok and bad.ok is False and bad.valeur == 0.2
    text = qc.report([good, bad])
    assert "ECHEC" in text and text.endswith("2 contrôle(s), 1 échec(s)")
