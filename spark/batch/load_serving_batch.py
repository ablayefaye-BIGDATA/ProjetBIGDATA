"""Restitution batch : copie gold.serving_indicateurs_batch dans MongoDB (datapulse.indicateurs).

La table gold est déjà au format des documents lus par Metabase (contrat serving de GRADING.md) :
ce job n'ajoute que l'identifiant MongoDB _id = « <indicateur_id>|<rang sur 2 chiffres> »
(ca_par_categorie|01 ... |20, commandes_par_heure|01 ... |24).

Idempotence : l'_id d'un emplacement ne change pas d'un jour à l'autre, et chaque document est
remplacé (operationType=replace, upsert). Une relance réécrit les 44 mêmes documents, sans doublon,
et les documents du streaming (autres indicateur_id) ne sont pas touchés.

MONGO_URI est lu dans l'environnement du conteneur spark-master (jamais dans le dépôt). Sans
MONGO_URI, le job échoue (code 1) ; --dry-run affiche les documents sans rien écrire.

Lancement (--packages remplace celui de spark-defaults.conf : Iceberg doit y figurer aussi ;
le connecteur MongoDB est téléchargé au premier lancement, puis mis en cache) :
    docker exec spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 \\
      --driver-memory 512m --executor-memory 1g --total-executor-cores 1 \\
      --packages org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.6.1,org.mongodb.spark:mongo-spark-connector_2.12:10.4.0 \\
      /opt/spark-apps/batch/load_serving_batch.py --date 2026-12-07
"""

from __future__ import annotations

import argparse
import datetime as dt
import os

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from olist_to_bronze import CATALOG

SOURCE_TABLE = "gold.serving_indicateurs_batch"
MONGO_DB = os.environ.get("MONGO_DB", "datapulse")
MONGO_COLLECTION = os.environ.get("MONGO_COLLECTION", "indicateurs")
EXPECTED_ROWS = {"ca_par_categorie": 20, "commandes_par_heure": 24}


def to_documents(gold: DataFrame) -> DataFrame:
    """Lignes gold -> documents MongoDB : _id stable par emplacement, sans colonne technique."""
    doc_id = F.concat_ws("|", F.col("indicateur_id"), F.lpad(F.col("rang").cast("string"), 2, "0"))
    return gold.drop("_processed_at").withColumn("_id", doc_id)


def check_counts(docs: DataFrame) -> None:
    """Refuse de publier une restitution incomplète (le tableau de bord afficherait des trous)."""
    counts = {r["indicateur_id"]: r["count"] for r in docs.groupBy("indicateur_id").count().collect()}
    if counts != EXPECTED_ROWS:
        raise SystemExit("[serving] restitution incomplète : %s, attendu %s" % (counts, EXPECTED_ROWS))


def write_mongo(docs: DataFrame, uri: str) -> None:
    (docs.write.format("mongodb").mode("append")
     .option("connection.uri", uri)
     .option("database", MONGO_DB)
     .option("collection", MONGO_COLLECTION)
     .option("operationType", "replace")
     .option("upsertDocument", "true")
     .save())


def main() -> None:
    parser = argparse.ArgumentParser(description="Copie des cartes batch gold vers MongoDB")
    parser.add_argument("--date", default=dt.date.today().isoformat(), help="date d'exécution AAAA-MM-JJ")
    parser.add_argument("--dry-run", action="store_true", help="affiche les documents sans les écrire")
    args = parser.parse_args()
    dt.date.fromisoformat(args.date)

    spark = SparkSession.builder.appName("load-serving-batch-%s" % args.date).getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    try:
        docs = to_documents(spark.table("%s.%s" % (CATALOG, SOURCE_TABLE))).cache()
        check_counts(docs)
        if args.dry_run:
            docs.orderBy("_id").show(50, truncate=False)
            return
        uri = os.environ.get("MONGO_URI", "")
        if not uri:
            raise SystemExit("[serving] MONGO_URI absent de l'environnement : rien n'est écrit")
        write_mongo(docs, uri)
        print("[serving] %d documents écrits dans %s.%s" % (docs.count(), MONGO_DB, MONGO_COLLECTION),
              flush=True)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
