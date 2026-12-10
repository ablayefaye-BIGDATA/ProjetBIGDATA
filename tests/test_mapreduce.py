"""Tests de la comparaison MapReduce / Spark (indicateur 6, CA mensuel par catégorie) :
la chaîne Hadoop Streaming est simulée (map -> tri -> reduce, combiner compris) et doit donner
exactement le même résultat que la version Spark sur les mêmes fichiers."""

import re
import sys
from decimal import Decimal
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(ROOT / "mapreduce"), str(ROOT / "mapreduce/ca_mensuel_categorie")]

import count_loc  # noqa: E402
import mapper_jointure  # noqa: E402
import reducer_jointure  # noqa: E402
import reducer_somme  # noqa: E402
import spark_ca_mensuel_categorie as spark_job  # noqa: E402

BOM = "﻿"
ORDERS = [
    BOM + '"order_id","customer_id","order_status","order_purchase_timestamp","order_approved_at",'
          '"order_delivered_carrier_date","order_delivered_customer_date","order_estimated_delivery_date"',
    "o1,c1,Delivered,2017-10-02 10:30:00,,,,2017-10-20 00:00:00",
    "o2,c2,canceled,2017-10-05 09:00:00,,,,2017-10-20 00:00:00",
    "O3,c3,shipped,2017-11-01 08:00:00,,,,2017-11-20 00:00:00",   # identifiant en majuscules
]
ITEMS = [
    "order_id,order_item_id,product_id,seller_id,shipping_limit_date,price,freight_value",
    "o1,1,p1,s1,2017-10-06 11:07:15,100.00,10.00",
    "o1,2,p2,s1,2017-10-06 11:07:15,50.00,5.00",
    "o1,3,p1,s1,2017-10-06 11:07:15,1.10,0.20",     # même catégorie deux fois dans la commande
    "o2,1,p1,s1,2017-10-06 11:07:15,999.00,1.00",   # commande annulée
    "o3,1,p3,s1,2017-11-03 11:07:15,30.00,3.00",    # catégorie sans traduction
    "o3,2,p9,s1,2017-11-03 11:07:15,10.00,1.00",    # produit inconnu
    "o3,3,p1,s1,2017-11-03 11:07:15,abc,1.00",      # montant illisible
    "o4,1,p1,s1,2017-11-03 11:07:15,5.00,1.00",     # commande inconnue
]
PRODUCTS = [
    "product_id,product_category_name,a,b,c,d,e,f,g",
    "p1,beleza_saude,1,1,1,1,1,1,1", "p2,Brinquedos,1,1,1,1,1,1,1", "p3,pc_gamer,1,1,1,1,1,1,1",
]
TRANSLATION = ["product_category_name,product_category_name_english",
               "beleza_saude,health_beauty", "brinquedos,toys"]
EXPECTED = {
    ("2017-10", "health_beauty"): (Decimal("111.30"), 1, 2),
    ("2017-10", "toys"): (Decimal("55.00"), 1, 1),
    ("2017-11", "pc_gamer"): (Decimal("33.00"), 1, 1),
    ("2017-11", "unknown"): (Decimal("11.00"), 1, 1),
}


def crlf(lines):
    return [line + "\r\n" for line in lines]


def run_mapreduce():
    """Simule Hadoop : chaque étape lit la sortie triée de la précédente."""
    categories = mapper_jointure.load_categories(crlf(PRODUCTS), crlf(TRANSLATION))
    mapped = sorted(mapper_jointure.map_lines(crlf(ORDERS) + crlf(ITEMS), categories))
    joined = sorted(reducer_jointure.reduce_lines(mapped))
    # Combiner appliqué séparément sur deux « maps », comme Hadoop peut le faire.
    half = len(joined) // 2
    combined = sorted(list(reducer_somme.reduce_lines(joined[:half])) + list(reducer_somme.reduce_lines(joined[half:])))
    final = reducer_somme.reduce_lines(combined, final=True)
    return {tuple(f[:2]): (Decimal(f[2]), int(f[3]), int(f[4])) for f in (line.split("\t") for line in final)}


def test_mapreduce_pipeline(capsys):
    assert run_mapreduce() == EXPECTED
    counters = capsys.readouterr().err
    assert "articles_montant_invalide,1" in counters and "articles_sans_commande,1" in counters


def test_spark_gives_the_same_result(spark, tmp_path):
    frames = {}
    for name, lines, columns in (("orders", ORDERS, spark_job.ORDERS), ("items", ITEMS, spark_job.ITEMS),
                                 ("products", PRODUCTS, spark_job.PRODUCTS),
                                 ("translation", TRANSLATION, spark_job.TRANSLATION)):
        path = tmp_path / (name + ".csv")
        path.write_bytes("".join(crlf(lines)).encode("utf-8"))
        frames[name] = spark_job.read_csv(spark, str(path), columns)
    rows = spark_job.ca_mensuel_categorie(frames["orders"], frames["items"], frames["products"],
                                          frames["translation"]).collect()
    result = {(r.annee_mois, r.categorie): (r.ca, r.nb_commandes, r.nb_articles) for r in rows}
    assert result == EXPECTED == run_mapreduce()


def test_scripts_stay_python2_compatible():
    for name in ("mapper_jointure.py", "reducer_jointure.py", "reducer_somme.py"):
        source = (ROOT / "mapreduce/ca_mensuel_categorie" / name).read_text(encoding="utf-8")
        assert "from __future__ import print_function" in source
        assert not re.search(r"(?<![\w\\])f[\"']", source), (name, "f-string")
        for python3_only in ("flush=", "nonlocal", "yield from", ":=", "encoding="):
            assert python3_only not in source, (name, python3_only)


@pytest.mark.parametrize("source, expected", [
    ('"""docstring\nsur deux lignes"""\n\n# commentaire\nx = 1\n', 1),
    ('def f():\n    """doc"""\n    return (\n        "texte"\n    )\n', 4),
])
def test_count_loc(source, expected):
    assert count_loc.code_lines(source) == expected
