"""Tests du job de streaming (spark/streaming/streaming_indicateurs.py).

- Les tests « documents » sont en Python pur (aucun Spark).
- Les tests de transformation utilisent un petit Spark local ; la lecture de Kafka est
  remplacée par des fichiers texte (même colonne « value » que Kafka).
"""
import hashlib
import json
import os
import sys
from datetime import datetime

import pytest

pytest.importorskip("pyspark")

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "spark", "streaming"))

import streaming_indicateurs as st  # noqa: E402


@pytest.fixture(scope="module")
def spark():
    from pyspark.sql import SparkSession

    session = (
        SparkSession.builder.master("local[1]")
        .appName("tests-streaming")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    yield session
    session.stop()


def evenement(**champs):
    base = {
        "event_id": "e1", "event_time": "2026-12-10T10:00:05.000+00:00", "event_type": "click",
        "session_id": "s1", "customer_id": "cust_000001", "product_id": "prod_1",
        "category": "baby", "price": 10.0, "quantity": None, "order_id": None,
        "order_value": None, "payment_type": None, "items": None, "currency": "BRL",
        "origine": "synthetique",
    }
    base.update(champs)
    return json.dumps(base)


def commande(event_id="c1", heure="2026-12-10T10:00:30.000+00:00"):
    return evenement(
        event_id=event_id, event_time=heure, event_type="purchase", product_id=None,
        category=None, price=None, quantity=3, order_id="order_1", order_value=20.0,
        payment_type="credit_card",
        items=[{"product_id": "p1", "category": "baby", "price": 10.0, "quantity": 1},
               {"product_id": "p2", "category": "toys", "price": 5.0, "quantity": 2}],
    )


def df_texte(spark, lignes):
    return spark.createDataFrame([(l,) for l in lignes], ["value"])


# ---------------------------------------------------------------------------
# Transformations Spark
# ---------------------------------------------------------------------------
def test_nettoyer_filtre_les_invalides_et_pseudonymise(spark):
    flux = df_texte(spark, [
        evenement(event_id="ok"),
        "ceci n'est pas du json",
        evenement(event_id="mauvais_type", event_type="inconnu"),
        evenement(event_id="sans_date", event_time=None),
    ])
    propres = st.nettoyer(st.parser_evenements(flux), "mon_sel")
    lignes = propres.collect()
    assert [r["event_id"] for r in lignes] == ["ok"]
    attendu = hashlib.sha256(b"mon_sel|cust_000001").hexdigest()
    assert lignes[0]["customer_hash"] == attendu
    assert "customer_id" not in propres.columns


def test_pseudonymisation_depend_du_sel(spark):
    flux = df_texte(spark, [evenement()])
    h1 = st.nettoyer(st.parser_evenements(flux), "sel_a").first()["customer_hash"]
    h2 = st.nettoyer(st.parser_evenements(flux), "sel_b").first()["customer_hash"]
    assert h1 != h2


def test_lignes_metriques_pour_une_commande(spark):
    flux = df_texte(spark, [commande()])
    lignes = st.lignes_metriques(st.nettoyer(st.parser_evenements(flux), "s"))
    par_cat = {r["categorie"]: r for r in lignes.collect()}
    assert set(par_cat) == {st.TOUS, "baby", "toys"}
    assert par_cat[st.TOUS]["nb_commandes"] == 1 and par_cat[st.TOUS]["ca_commandes"] == 20.0
    assert par_cat["baby"]["nb_articles"] == 1 and par_cat["baby"]["ca_articles"] == 10.0
    assert par_cat["toys"]["nb_articles"] == 2 and par_cat["toys"]["ca_articles"] == 10.0


def _flux_fichiers(spark, tmp_path, lignes):
    dossier = tmp_path / "entree"
    dossier.mkdir()
    (dossier / "lot1.json").write_text("\n".join(lignes) + "\n", encoding="utf-8")
    return spark.readStream.format("text").load(str(dossier))


def test_agregation_en_fenetres_d_une_minute(spark, tmp_path):
    flux = _flux_fichiers(spark, tmp_path, [
        evenement(event_id="a1"),
        evenement(event_id="a2", event_time="2026-12-10T10:00:10.000+00:00"),
        evenement(event_id="a3", event_time="2026-12-10T10:00:20.000+00:00"),
        evenement(event_id="p1", event_type="add_to_cart", quantity=1,
                  event_time="2026-12-10T10:00:25.000+00:00"),
        commande(),
        evenement(event_id="b1", event_time="2026-12-10T10:01:05.000+00:00"),
    ])
    agreg = st.agreger_fenetres(st.lignes_metriques(st.nettoyer(st.parser_evenements(flux), "s")))
    resultats = {}

    def collecter(lot, _numero):
        for r in lot.collect():
            resultats[(r["window_start"].strftime("%H:%M"), r["categorie"])] = r

    requete = agreg.writeStream.outputMode("update").foreachBatch(collecter).start()
    requete.processAllAvailable()
    requete.stop()

    assert resultats[("10:00", "baby")]["nb_clics"] == 3
    assert resultats[("10:00", "baby")]["nb_paniers"] == 1
    assert resultats[("10:00", "baby")]["nb_articles"] == 1
    assert resultats[("10:00", st.TOUS)]["nb_commandes"] == 1
    assert resultats[("10:00", st.TOUS)]["ca_commandes"] == 20.0
    assert resultats[("10:00", "toys")]["ca_articles"] == 10.0
    assert resultats[("10:01", "baby")]["nb_clics"] == 1
    assert resultats[("10:00", "baby")]["window_end"] > resultats[("10:00", "baby")]["window_start"]


def test_dedoublonnage_du_flux(spark, tmp_path):
    flux = _flux_fichiers(spark, tmp_path, [
        evenement(event_id="dup"), evenement(event_id="dup"), evenement(event_id="autre"),
    ])
    propres = st.dedoublonner(st.nettoyer(st.parser_evenements(flux), "s"))
    recus = []
    requete = propres.writeStream.outputMode("append").foreachBatch(
        lambda lot, _n: recus.extend(r["event_id"] for r in lot.collect())).start()
    requete.processAllAvailable()
    requete.stop()
    assert sorted(recus) == ["autre", "dup"]


# ---------------------------------------------------------------------------
# Documents MongoDB (Python pur)
# ---------------------------------------------------------------------------
MAINTENANT = datetime(2026, 12, 10, 13, 30, 0)


def agregats(commandes=6):
    return {
        "heure": {
            "ca": 600.0, "nb_commandes": commandes,
            "categories": {
                "baby": {"clics": 50, "paniers": 5, "articles": 3, "ca_articles": 200.0},
                "toys": {"clics": 100, "paniers": 10, "articles": 7, "ca_articles": 400.0},
            },
        },
        "derniere_minute": {"nb_commandes": 2},
        "ca_horaire_moyen": 300.0,
    }


def par_id(docs, indicateur_id):
    return [d for d in docs if d["indicateur_id"] == indicateur_id]


def test_documents_temps_reel_simples():
    docs = st.construire_documents(agregats(), MAINTENANT)
    assert par_id(docs, "ca_derniere_heure")[0]["valeur"] == 600.0
    assert par_id(docs, "commandes_par_minute")[0]["valeur"] == 2.0
    assert par_id(docs, "panier_moyen_direct")[0]["valeur"] == 100.0
    assert par_id(docs, "ca_derniere_heure_vs_historique") == []   # pas de référence
    assert par_id(docs, "conversion_categorie_direct_vs_historique") == []


def test_top_categories_classees_par_activite():
    docs = par_id(st.construire_documents(agregats(), MAINTENANT), "top_categories_direct")
    classement = {d["categorie"]: (d["rang"], d["valeur"]) for d in docs}
    assert classement == {"toys": (1, 117.0), "baby": (2, 58.0)}


def test_conversion_par_categorie():
    docs = par_id(st.construire_documents(agregats(), MAINTENANT), "conversion_categorie_direct")
    valeurs = {d["categorie"]: d["valeur"] for d in docs}
    assert valeurs == {"baby": pytest.approx(6.0), "toys": pytest.approx(7.0)}


def test_indicateur_croise_indice_horaire():
    docs = st.construire_documents(agregats(), MAINTENANT, indice_ref=1.5)
    d = par_id(docs, "ca_derniere_heure_vs_historique")[0]
    assert d["valeur"] == pytest.approx(100.0 * 2.0 / 1.5)     # indice direct 2,0 contre 1,5
    assert d["type"] == "croise"


@pytest.mark.parametrize("parts", [{"baby": 0.30, "toys": 0.70}, {"baby": 30.0, "toys": 70.0}])
def test_indicateur_croise_part_des_categories(parts):
    docs = st.construire_documents(agregats(), MAINTENANT, parts_ref=parts)
    ecarts = {d["categorie"]: d["valeur"]
              for d in par_id(docs, "conversion_categorie_direct_vs_historique")}
    assert ecarts["baby"] == pytest.approx(100.0 * (200 / 600 - 0.30))
    assert ecarts["toys"] == pytest.approx(100.0 * (400 / 600 - 0.70))


def test_pas_de_panier_moyen_sans_commande():
    docs = st.construire_documents(agregats(commandes=0), MAINTENANT)
    assert par_id(docs, "panier_moyen_direct") == []


def test_format_des_documents_et_identifiants_uniques():
    docs = st.construire_documents(agregats(), MAINTENANT, indice_ref=1.0,
                                   parts_ref={"baby": 0.3, "toys": 0.7})
    champs = {f.name for f in st.DOC_SCHEMA.fields}
    assert all(set(d) == champs for d in docs)
    ids = [d["_id"] for d in docs]
    assert len(ids) == len(set(ids))
    assert all(d["updated_at"] == "2026-12-10T13:30:00Z" for d in docs)


def test_heure_de_reference_en_heure_du_bresil():
    assert st.heure_reference(datetime(2026, 12, 10, 13, 30)) == 10
    assert st.heure_reference(datetime(2026, 12, 10, 2, 0)) == 23
