#!/usr/bin/env python3
"""
Job Spark Structured Streaming - thème T4 (commerce en ligne).

Ce job lit le topic Kafka « datapulse_events » (créé par le producteur) et fait 3 choses :

  1. BRONZE : archive le flux brut, tel quel, dans lakehouse.bronze.flux_evenements.
  2. SILVER : nettoie les événements, supprime les doublons, pseudonymise l'identifiant
     client (sel + SHA-256) et les écrit dans lakehouse.silver.evenements_temps_reel.
  3. GOLD   : calcule des agrégats par fenêtre d'1 minute et par catégorie (avec un
     watermark pour les événements en retard), les range dans
     lakehouse.gold.indicateurs_temps_reel (MERGE : une ligne par fenêtre et catégorie),
     puis publie les indicateurs du tableau de bord dans MongoDB (datapulse.indicateurs).

Indicateurs publiés (une fois par lot, toutes les 30 secondes) :
  - ca_derniere_heure                          (temps réel)
  - commandes_par_minute                       (temps réel)
  - panier_moyen_direct                        (temps réel)
  - top_categories_direct                      (temps réel)
  - conversion_categorie_direct                (temps réel : articles vendus / clics)
  - ca_derniere_heure_vs_historique            (croisé flux + historique Olist)
  - conversion_categorie_direct_vs_historique  (croisé : part de chaque catégorie en direct
                                                comparée à sa part historique Olist)

Les deux indicateurs croisés lisent les tables de référence calculées par le batch
(lakehouse.gold.ref_indice_horaire et lakehouse.gold.ref_part_categorie). Si elles
n'existent pas encore, ils sont simplement ignorés (un avertissement est écrit).

Lancement : voir spark/streaming/README.md.
"""
from __future__ import annotations

import logging
import os
import sys
import time
from datetime import datetime, timedelta, timezone
from typing import Any, Dict, List, Optional

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T

log = logging.getLogger("streaming")

# ---------------------------------------------------------------------------
# Réglages (variables d'environnement)
# ---------------------------------------------------------------------------
KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "kafka:9092")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "datapulse_events")
STARTING_OFFSETS = os.getenv("STARTING_OFFSETS", "latest")
MAX_OFFSETS_PER_TRIGGER = os.getenv("MAX_OFFSETS_PER_TRIGGER", "5000")
CHECKPOINT_ROOT = os.getenv("CHECKPOINT_ROOT", "hdfs://namenode:8020/datalake/checkpoints/streaming")
DDL_PATH = os.getenv("DDL_PATH", "/opt/sql/ddl/04_streaming.sql")
MONGO_URI = os.getenv("MONGO_URI", "")
MONGO_DB = os.getenv("MONGO_DB", "datapulse")
MONGO_COLLECTION = os.getenv("MONGO_COLLECTION", "indicateurs")
SEL = os.getenv("PSEUDONYMIZATION_SALT", "")
# Les données Olist sont à l'heure du Brésil (UTC-3) : on compare le direct à la même heure locale.
REF_DECALAGE_HEURES = int(os.getenv("REF_UTC_OFFSET_HOURS", "-3"))

WATERMARK = "5 minutes"    # un événement en retard de plus de 5 minutes est ignoré
FENETRE = "1 minute"
TRIGGER = "30 seconds"

BRONZE_TABLE = "lakehouse.bronze.flux_evenements"
SILVER_TABLE = "lakehouse.silver.evenements_temps_reel"
GOLD_TABLE = "lakehouse.gold.indicateurs_temps_reel"
REF_INDICE_TABLE = "lakehouse.gold.ref_indice_horaire"
REF_PART_TABLE = "lakehouse.gold.ref_part_categorie"

TOUS = "__TOUS__"          # catégorie « fourre-tout » : totaux de la boutique
ORIGINE_FLUX = "synthetique"
TYPES_VALIDES = ("click", "add_to_cart", "purchase")

# ---------------------------------------------------------------------------
# Schéma des événements envoyés par le producteur
# ---------------------------------------------------------------------------
ITEM_SCHEMA = T.StructType([
    T.StructField("product_id", T.StringType()),
    T.StructField("category", T.StringType()),
    T.StructField("price", T.DoubleType()),
    T.StructField("quantity", T.IntegerType()),
])
EVENT_SCHEMA = T.StructType([
    T.StructField("event_id", T.StringType()),
    T.StructField("event_time", T.StringType()),
    T.StructField("event_type", T.StringType()),
    T.StructField("session_id", T.StringType()),
    T.StructField("customer_id", T.StringType()),
    T.StructField("product_id", T.StringType()),
    T.StructField("category", T.StringType()),
    T.StructField("price", T.DoubleType()),
    T.StructField("quantity", T.IntegerType()),
    T.StructField("order_id", T.StringType()),
    T.StructField("order_value", T.DoubleType()),
    T.StructField("payment_type", T.StringType()),
    T.StructField("items", T.ArrayType(ITEM_SCHEMA)),
    T.StructField("currency", T.StringType()),
    T.StructField("origine", T.StringType()),
])

# Format des documents MongoDB (identique à la table gold.serving_indicateurs_batch d'Omar).
DOC_SCHEMA = T.StructType([
    T.StructField("_id", T.StringType()),
    T.StructField("indicateur_id", T.StringType()),
    T.StructField("nom", T.StringType()),
    T.StructField("valeur", T.DoubleType()),
    T.StructField("unite", T.StringType()),
    T.StructField("type", T.StringType()),
    T.StructField("categorie", T.StringType()),
    T.StructField("category", T.StringType()),
    T.StructField("periode", T.StringType()),
    T.StructField("rang", T.IntegerType()),
    T.StructField("window_end", T.StringType()),
    T.StructField("updated_at", T.StringType()),
    T.StructField("source", T.StringType()),
    T.StructField("origine", T.StringType()),
])

# Nom, unité et type de chaque indicateur (les identifiants sont ceux du tableau de bord).
INDICATEURS = {
    "ca_derniere_heure": ("CA de la derniere heure", "R$", "temps_reel"),
    "commandes_par_minute": ("Commandes par minute", "commandes/min", "temps_reel"),
    "panier_moyen_direct": ("Panier moyen en direct", "R$", "temps_reel"),
    "top_categories_direct": ("Top categories en direct", "evenements", "temps_reel"),
    "conversion_categorie_direct": ("Conversion par categorie en direct", "%", "temps_reel"),
    "ca_derniere_heure_vs_historique": ("CA derniere heure vs historique", "%", "croise"),
    "conversion_categorie_direct_vs_historique": (
        "Part des categories en direct vs historique", "points", "croise"),
}


# ===========================================================================
# 1. Transformations Spark (testables sur de petits DataFrames)
# ===========================================================================
def parser_evenements(flux: DataFrame) -> DataFrame:
    """Transforme la colonne texte « value » (JSON) en colonnes, et ajoute event_ts."""
    return (
        flux.select(F.from_json(F.col("value").cast("string"), EVENT_SCHEMA).alias("e"))
        .select("e.*")
        .withColumn("event_ts", F.to_timestamp("event_time"))
    )


def nettoyer(evenements: DataFrame, sel: str) -> DataFrame:
    """
    Garde les événements valides et pseudonymise le client (sel + SHA-256).
    Colonnes de sortie = colonnes de la table silver.
    """
    valides = evenements.where(
        F.col("event_id").isNotNull()
        & F.col("event_ts").isNotNull()
        & F.col("session_id").isNotNull()
        & F.col("event_type").isin(*TYPES_VALIDES)
    )
    return valides.select(
        "event_id",
        "event_ts",
        "event_type",
        "session_id",
        F.when(
            F.col("customer_id").isNotNull(),
            F.sha2(F.concat_ws("|", F.lit(sel), F.col("customer_id")), 256),
        ).alias("customer_hash"),
        "product_id",
        "category",
        "price",
        "quantity",
        "order_id",
        "order_value",
        "payment_type",
        "items",
        "currency",
        F.coalesce(F.col("origine"), F.lit(ORIGINE_FLUX)).alias("origine"),
        F.current_timestamp().alias("_processed_at"),
    )


def dedoublonner(propres: DataFrame) -> DataFrame:
    """Supprime les doublons (le producteur peut renvoyer un message deux fois)."""
    return propres.withWatermark("event_ts", WATERMARK).dropDuplicates(["event_id", "event_ts"])


def _ligne(categorie: str, clics: str = "0", paniers: str = "0", commandes: str = "0",
           ca_cmd: str = "0", articles: str = "0", ca_art: str = "0") -> str:
    """Expression SQL qui fabrique une « ligne de métriques » pour une catégorie."""
    return (
        "named_struct('categorie', {c}, 'nb_clics', CAST({a} AS BIGINT), "
        "'nb_paniers', CAST({b} AS BIGINT), 'nb_commandes', CAST({d} AS BIGINT), "
        "'ca_commandes', CAST({e} AS DOUBLE), 'nb_articles', CAST({f} AS BIGINT), "
        "'ca_articles', CAST({g} AS DOUBLE))"
    ).format(c=categorie, a=clics, b=paniers, d=commandes, e=ca_cmd, f=articles, g=ca_art)


# Un clic compte 1 clic ; un ajout au panier compte 1 panier ; une commande donne une ligne
# « __TOUS__ » (1 commande, son montant) + une ligne par article acheté (sa catégorie).
_EXPR_LIGNES = (
    "CASE "
    "WHEN event_type = 'click' THEN array({click}) "
    "WHEN event_type = 'add_to_cart' THEN array({panier}) "
    "WHEN items IS NULL THEN array({cmd_tous}) "
    "ELSE concat(array({cmd_tous}), transform(items, i -> {cmd_article})) "
    "END"
).format(
    click=_ligne("coalesce(category, 'inconnue')", clics="1"),
    panier=_ligne("coalesce(category, 'inconnue')", paniers="1"),
    cmd_tous=_ligne("'{}'".format(TOUS), commandes="1", ca_cmd="coalesce(order_value, 0)"),
    cmd_article=_ligne(
        "coalesce(i.category, 'inconnue')",
        articles="coalesce(i.quantity, 0)",
        ca_art="coalesce(i.price, 0) * coalesce(i.quantity, 0)",
    ),
)


def lignes_metriques(propres: DataFrame) -> DataFrame:
    """Une ligne par (événement, catégorie) avec les compteurs à additionner."""
    return propres.select("event_ts", F.explode(F.expr(_EXPR_LIGNES)).alias("l")).select(
        "event_ts", "l.*"
    )


def agreger_fenetres(lignes: DataFrame) -> DataFrame:
    """Additionne les compteurs par fenêtre d'une minute et par catégorie (avec watermark)."""
    return (
        lignes.withWatermark("event_ts", WATERMARK)
        .groupBy(F.window("event_ts", FENETRE).alias("fenetre"), "categorie")
        .agg(
            F.sum("nb_clics").alias("nb_clics"),
            F.sum("nb_paniers").alias("nb_paniers"),
            F.sum("nb_commandes").alias("nb_commandes"),
            F.sum("ca_commandes").alias("ca_commandes"),
            F.sum("nb_articles").alias("nb_articles"),
            F.sum("ca_articles").alias("ca_articles"),
        )
        .select(
            F.col("fenetre.start").alias("window_start"),
            F.col("fenetre.end").alias("window_end"),
            "categorie",
            "nb_clics",
            "nb_paniers",
            "nb_commandes",
            "ca_commandes",
            "nb_articles",
            "ca_articles",
        )
    )


# ===========================================================================
# 2. Calcul des indicateurs (Python pur : testable sans Spark)
# ===========================================================================
def heure_reference(maintenant: datetime) -> int:
    """Heure locale (Brésil) correspondant à « maintenant » (UTC), pour lire la référence Olist."""
    return (maintenant + timedelta(hours=REF_DECALAGE_HEURES)).hour


def _iso(dt: Optional[datetime]) -> Optional[str]:
    return dt.strftime("%Y-%m-%dT%H:%M:%SZ") if dt else None


def _doc(indicateur_id: str, valeur: Optional[float], maintenant: datetime,
         categorie: Optional[str] = None, periode: Optional[str] = None,
         rang: Optional[int] = None) -> Dict[str, Any]:
    nom, unite, type_ = INDICATEURS[indicateur_id]
    return {
        "_id": "{}|{}".format(indicateur_id, categorie or ""),
        "indicateur_id": indicateur_id,
        "nom": nom,
        "valeur": None if valeur is None else float(valeur),
        "unite": unite,
        "type": type_,
        "categorie": categorie,
        "category": categorie,
        "periode": periode,
        "rang": rang,
        "window_end": _iso(maintenant),
        "updated_at": _iso(maintenant),
        "source": "spark_streaming",
        "origine": ORIGINE_FLUX,
    }


def _normaliser_parts(parts: Dict[str, float]) -> Dict[str, float]:
    """Accepte des parts en fraction (0-1) ou en pourcentage (0-100)."""
    total = sum(v for v in parts.values() if v is not None)
    if total > 1.5:
        return {k: (v or 0.0) / 100.0 for k, v in parts.items()}
    return {k: (v or 0.0) for k, v in parts.items()}


def construire_documents(agregats: Dict[str, Any], maintenant: datetime,
                         indice_ref: Optional[float] = None,
                         parts_ref: Optional[Dict[str, float]] = None) -> List[Dict[str, Any]]:
    """
    Transforme les agrégats de la dernière heure en documents MongoDB.

    agregats = {
      "heure": {"ca": float, "nb_commandes": int,
                "categories": {cat: {"clics", "paniers", "articles", "ca_articles"}}},
      "derniere_minute": {"nb_commandes": int},
      "ca_horaire_moyen": float ou None,
    }
    """
    docs: List[Dict[str, Any]] = []
    heure = agregats["heure"]
    categories = heure["categories"]

    docs.append(_doc("ca_derniere_heure", heure["ca"], maintenant))
    docs.append(_doc("commandes_par_minute", agregats["derniere_minute"]["nb_commandes"], maintenant))
    if heure["nb_commandes"] > 0:
        docs.append(_doc("panier_moyen_direct", heure["ca"] / heure["nb_commandes"], maintenant))

    # Catégories les plus actives (clics + paniers + articles vendus)
    activite = {c: v["clics"] + v["paniers"] + v["articles"] for c, v in categories.items()}
    for rang, (cat, valeur) in enumerate(
            sorted(activite.items(), key=lambda kv: (-kv[1], kv[0])), start=1):
        docs.append(_doc("top_categories_direct", valeur, maintenant, categorie=cat, rang=rang))

    # Conversion en direct par catégorie : articles vendus / clics
    for cat, v in sorted(categories.items()):
        if v["clics"] > 0:
            docs.append(_doc("conversion_categorie_direct", 100.0 * v["articles"] / v["clics"],
                             maintenant, categorie=cat))

    # Croisé n°4 : indice du CA de la dernière heure, comparé à l'indice historique de la même heure
    moyen = agregats.get("ca_horaire_moyen")
    if indice_ref and indice_ref > 0 and moyen and moyen > 0:
        indice_direct = heure["ca"] / moyen
        docs.append(_doc(
            "ca_derniere_heure_vs_historique", 100.0 * indice_direct / indice_ref, maintenant,
            periode="indice direct {:.2f} | historique {:.2f}".format(indice_direct, indice_ref)))

    # Croisé n°5 : part de chaque catégorie dans le CA en direct, comparée à la part historique
    if parts_ref:
        parts = _normaliser_parts(parts_ref)
        total = sum(v["ca_articles"] for v in categories.values())
        if total > 0:
            for cat, v in sorted(categories.items()):
                if cat in parts:
                    part_live = v["ca_articles"] / total
                    docs.append(_doc(
                        "conversion_categorie_direct_vs_historique",
                        100.0 * (part_live - parts[cat]), maintenant, categorie=cat,
                        periode="direct {:.1f}% | historique {:.1f}%".format(
                            100.0 * part_live, 100.0 * parts[cat])))
    return docs


# ===========================================================================
# 3. Lecture des agrégats gold et écriture dans MongoDB
# ===========================================================================
def _litteral(dt: datetime):
    return F.expr("TIMESTAMP '{}'".format(dt.strftime("%Y-%m-%d %H:%M:%S")))


def lire_agregats(spark: SparkSession, maintenant: datetime) -> Dict[str, Any]:
    """Relit la table gold pour obtenir les totaux de la dernière heure."""
    gold = spark.table(GOLD_TABLE)

    lignes = (
        gold.where(F.col("window_start") >= _litteral(maintenant - timedelta(minutes=60)))
        .groupBy("categorie")
        .agg(
            F.sum("nb_clics").alias("clics"),
            F.sum("nb_paniers").alias("paniers"),
            F.sum("nb_commandes").alias("commandes"),
            F.sum("ca_commandes").alias("ca_commandes"),
            F.sum("nb_articles").alias("articles"),
            F.sum("ca_articles").alias("ca_articles"),
        )
        .collect()
    )
    heure = {"ca": 0.0, "nb_commandes": 0, "categories": {}}  # type: Dict[str, Any]
    for r in lignes:
        if r["categorie"] == TOUS:
            heure["ca"] = float(r["ca_commandes"] or 0.0)
            heure["nb_commandes"] = int(r["commandes"] or 0)
        else:
            heure["categories"][r["categorie"]] = {
                "clics": int(r["clics"] or 0),
                "paniers": int(r["paniers"] or 0),
                "articles": int(r["articles"] or 0),
                "ca_articles": float(r["ca_articles"] or 0.0),
            }

    # Dernière minute complète (la fenêtre qui vient de se terminer)
    minute_courante = maintenant.replace(second=0, microsecond=0)
    derniere = (
        gold.where(
            (F.col("categorie") == TOUS)
            & (F.col("window_start") == _litteral(minute_courante - timedelta(minutes=1)))
        )
        .select("nb_commandes")
        .collect()
    )
    nb_minute = int(derniere[0]["nb_commandes"] or 0) if derniere else 0

    # CA horaire moyen du flux sur les dernières 24 h (pour l'indice du direct)
    r24 = (
        gold.where(
            (F.col("categorie") == TOUS)
            & (F.col("window_start") >= _litteral(maintenant - timedelta(hours=24)))
        )
        .agg(F.sum("ca_commandes").alias("ca"), F.min("window_start").alias("debut"),
             F.max("window_end").alias("fin"))
        .first()
    )
    moyen = None
    if r24 is not None and r24["ca"] is not None and r24["debut"] is not None:
        heures = max((r24["fin"] - r24["debut"]).total_seconds() / 3600.0, 1.0)
        moyen = float(r24["ca"]) / heures

    return {"heure": heure, "derniere_minute": {"nb_commandes": nb_minute},
            "ca_horaire_moyen": moyen}


def lire_indice_ref(spark: SparkSession, maintenant: datetime) -> Optional[float]:
    """Indice historique (Olist) de l'heure courante, ou None si la table n'existe pas encore."""
    try:
        r = (spark.table(REF_INDICE_TABLE)
             .where(F.col("heure") == heure_reference(maintenant))
             .agg(F.avg("indice_heure")).first())
        return float(r[0]) if r is not None and r[0] is not None else None
    except Exception as exc:  # noqa: BLE001 - table absente ou vide
        log.warning("Référence %s indisponible (%s) : indicateur croisé n°4 ignoré",
                    REF_INDICE_TABLE, type(exc).__name__)
        return None


def lire_parts_ref(spark: SparkSession) -> Optional[Dict[str, float]]:
    """Part historique (Olist) de chaque catégorie, ou None si la table n'existe pas encore."""
    try:
        lignes = spark.table(REF_PART_TABLE).select("categorie", "part_ca").collect()
        return {r["categorie"]: float(r["part_ca"]) for r in lignes if r["part_ca"] is not None} or None
    except Exception as exc:  # noqa: BLE001
        log.warning("Référence %s indisponible (%s) : indicateur croisé n°5 ignoré",
                    REF_PART_TABLE, type(exc).__name__)
        return None


def ecrire_mongo(spark: SparkSession, docs: List[Dict[str, Any]]) -> None:
    """Écrit (ou remplace) les documents dans MongoDB : un _id fixe par indicateur et catégorie."""
    if not MONGO_URI:
        log.warning("MONGO_URI absent : %d documents non écrits dans MongoDB", len(docs))
        return
    (spark.createDataFrame(docs, schema=DOC_SCHEMA)
     .write.format("mongodb").mode("append")
     .option("connection.uri", MONGO_URI)
     .option("database", MONGO_DB)
     .option("collection", MONGO_COLLECTION)
     .option("operationType", "replace")
     .option("upsertDocument", "true")
     .save())


def publier_indicateurs(spark: SparkSession) -> int:
    """Calcule les indicateurs de la dernière heure et les publie. Retourne le nombre de documents."""
    maintenant = datetime.now(timezone.utc).replace(tzinfo=None, microsecond=0)
    agregats = lire_agregats(spark, maintenant)
    docs = construire_documents(
        agregats, maintenant,
        indice_ref=lire_indice_ref(spark, maintenant),
        parts_ref=lire_parts_ref(spark),
    )
    ecrire_mongo(spark, docs)
    return len(docs)


# ===========================================================================
# 4. Les 3 requêtes de streaming
# ===========================================================================
def traiter_lot_gold(lot: DataFrame, numero: int) -> None:
    """Appelée à chaque micro-lot : met à jour la table gold, puis publie dans MongoDB."""
    if lot.isEmpty():
        return
    spark = lot.sparkSession
    (lot.withColumn("origine", F.lit(ORIGINE_FLUX))
        .withColumn("_processed_at", F.current_timestamp())
        .createOrReplaceTempView("maj_temps_reel"))
    spark.sql(
        "MERGE INTO {gold} t USING maj_temps_reel s "
        "ON t.window_start = s.window_start AND t.categorie = s.categorie "
        "WHEN MATCHED THEN UPDATE SET * "
        "WHEN NOT MATCHED THEN INSERT *".format(gold=GOLD_TABLE)
    )
    try:
        nb = publier_indicateurs(spark)
        log.info("Lot %s : gold mis à jour, %d documents publiés", numero, nb)
    except Exception:  # noqa: BLE001
        # La table gold est à jour ; la publication sera refaite au lot suivant (écriture idempotente).
        log.exception("Lot %s : publication MongoDB échouée (nouvel essai au prochain lot)", numero)


def lire_kafka(spark: SparkSession) -> DataFrame:
    return (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
        .option("subscribe", KAFKA_TOPIC)
        .option("startingOffsets", STARTING_OFFSETS)
        .option("maxOffsetsPerTrigger", MAX_OFFSETS_PER_TRIGGER)
        .option("failOnDataLoss", "false")
        .load()
    )


def demarrer_bronze(kafka: DataFrame):
    brut = kafka.select(
        F.col("key").cast("string").alias("kafka_key"),
        F.col("value").cast("string").alias("value"),
        F.col("topic").alias("topic"),
        F.col("partition").alias("kafka_partition"),
        F.col("offset").alias("kafka_offset"),
        F.col("timestamp").alias("kafka_timestamp"),
        F.current_timestamp().alias("_ingested_at"),
    )
    return (brut.writeStream.format("iceberg").outputMode("append")
            .trigger(processingTime=TRIGGER)
            .option("checkpointLocation", CHECKPOINT_ROOT + "/bronze")
            .toTable(BRONZE_TABLE))


def demarrer_silver(kafka: DataFrame):
    propres = dedoublonner(nettoyer(parser_evenements(kafka), SEL))
    return (propres.writeStream.format("iceberg").outputMode("append")
            .trigger(processingTime=TRIGGER)
            .option("checkpointLocation", CHECKPOINT_ROOT + "/silver")
            .toTable(SILVER_TABLE))


def demarrer_gold(kafka: DataFrame):
    agregats = agreger_fenetres(lignes_metriques(nettoyer(parser_evenements(kafka), SEL)))
    return (agregats.writeStream.outputMode("update")
            .trigger(processingTime=TRIGGER)
            .option("checkpointLocation", CHECKPOINT_ROOT + "/gold")
            .foreachBatch(traiter_lot_gold).start())


def executer_ddl(spark: SparkSession, chemin: str) -> None:
    """Exécute les CREATE ... IF NOT EXISTS du fichier SQL."""
    with open(chemin, encoding="utf-8") as f:
        texte = "\n".join(l for l in f.read().splitlines() if not l.strip().startswith("--"))
    for requete in [r.strip() for r in texte.split(";") if r.strip()]:
        spark.sql(requete)


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    os.environ["TZ"] = "UTC"      # horloge Python et Spark alignées sur UTC
    time.tzset()
    if not SEL:
        sys.exit("PSEUDONYMIZATION_SALT est vide : impossible de pseudonymiser les clients.")
    if not MONGO_URI:
        log.warning("MONGO_URI absent : les indicateurs ne seront pas publiés dans MongoDB.")

    spark = (SparkSession.builder.appName("datapulse-streaming")
             .config("spark.sql.session.timeZone", "UTC")
             .config("spark.sql.shuffle.partitions", "3")
             .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")

    executer_ddl(spark, DDL_PATH)
    kafka = lire_kafka(spark)
    requetes = [demarrer_bronze(kafka), demarrer_silver(kafka), demarrer_gold(kafka)]
    log.info("Streaming démarré : %s", ", ".join(q.name or q.id for q in requetes))
    spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    main()
