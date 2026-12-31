#!/usr/bin/env python3
"""Charge les cartes batch de gold.serving_indicateurs_batch dans MongoDB.

La table Iceberg (produite par spark/batch/silver_to_gold.py) contient les deux
cartes historiques du tableau de bord :
  - ca_par_categorie    (20 lignes) ;
  - commandes_par_heure (24 lignes).

Le streaming écrit les indicateurs temps réel dans la même collection
MongoDB (datapulse.indicateurs). Pour ne pas écraser ces documents, le
chargeur ajoute une clé _id stable propre aux cartes batch :
    indicateur_id|<rang formaté %02d>   (rang 1..20 pour ca_par_categorie, 1..24 pour commandes_par_heure)

Il utilise le connecteur MongoDB Spark en mode replace + upsert : un second
chargement met à jour les mêmes documents au lieu de les dupliquer.

Lancement (le dossier serving/ est monté sur /opt/spark-serving) :
    docker exec spark-master /opt/spark/bin/spark-submit \\
      --master spark://spark-master:7077 \\
      --packages org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.6.1,org.mongodb.spark:mongo-spark-connector_2.12:10.4.0 \\
      --driver-memory 512m --executor-memory 768m --total-executor-cores 1 \\
      /opt/spark-serving/load_serving_batch.py --date 2026-12-07
"""
from __future__ import annotations

import argparse
import os
import sys

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

CATALOG = "lakehouse"
DEFAULT_TABLE = "gold.serving_indicateurs_batch"
DEFAULT_MONGO_DB = "datapulse"
DEFAULT_MONGO_COLLECTION = "indicateurs"
BATCH_INDICATORS = ("ca_par_categorie", "commandes_par_heure")
EXPECTED_COUNTS = {"ca_par_categorie": 20, "commandes_par_heure": 24}
REQUIRED_COLUMNS = (
    "indicateur_id",
    "nom",
    "valeur",
    "unite",
    "type",
    "categorie",
    "category",
    "periode",
    "rang",
    "window_end",
    "updated_at",
    "source",
    "origine",
)


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Charge les cartes batch dans MongoDB.")
    parser.add_argument("--date", help="Date d'exécution (informative, ne filtre pas la table).")
    parser.add_argument("--catalog", default=CATALOG)
    parser.add_argument("--table", default=DEFAULT_TABLE)
    parser.add_argument("--mongo-uri", default=os.getenv("MONGO_URI", ""))
    parser.add_argument("--mongo-db", default=os.getenv("MONGO_DB", DEFAULT_MONGO_DB))
    parser.add_argument(
        "--mongo-collection",
        default=os.getenv("MONGO_COLLECTION", DEFAULT_MONGO_COLLECTION),
    )
    return parser.parse_args(argv)


def build_spark() -> SparkSession:
    return (
        SparkSession.builder.appName("datapulse-serving-load-batch")
        .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
        .config(f"spark.sql.catalog.{CATALOG}", "org.apache.iceberg.spark.SparkCatalog")
        .config(f"spark.sql.catalog.{CATALOG}.type", "hadoop")
        .config(f"spark.sql.catalog.{CATALOG}.warehouse", "hdfs://namenode:8020/datalake/warehouse")
        .getOrCreate()
    )


def prepare_documents(df: DataFrame) -> DataFrame:
    """Ajoute la clé _id des cartes batch et retire l'horodatage technique."""
    missing = [name for name in REQUIRED_COLUMNS if name not in df.columns]
    if missing:
        raise ValueError("Colonnes manquantes dans la table batch : " + ", ".join(missing))
    return (
        df.drop("_processed_at")
        .withColumn(
            "_id",
            F.concat_ws(
                "|",
                F.col("indicateur_id"),
                F.lpad(F.col("rang").cast("string"), 2, "0"),
            ),
        )
    )


def to_documents(df: DataFrame) -> DataFrame:
    """Alias historique : prépare les documents batch (même transformation que prepare_documents)."""
    return prepare_documents(df)


def validate_indicators(df: DataFrame) -> None:
    """Vérifie que la table contient les deux cartes batch attendues."""
    observed = {row["indicateur_id"] for row in df.select("indicateur_id").distinct().collect()}
    if not observed:
        raise ValueError("La table batch est vide.")
    unknown = observed - set(BATCH_INDICATORS)
    if unknown:
        raise ValueError("Indicateurs batch inattendus : " + ", ".join(sorted(unknown)))
    missing = set(BATCH_INDICATORS) - observed
    if missing:
        raise ValueError("Indicateurs batch absents : " + ", ".join(sorted(missing)))


def check_counts(df: DataFrame) -> None:
    """Exige exactement 20 lignes ca_par_categorie et 24 lignes commandes_par_heure.

    Sortie en SystemExit (code non nul) si le volume est incomplet ou inattendu,
    pour faire échouer la tâche Airflow avant tout chargement MongoDB.
    """
    observed = {
        row["indicateur_id"]: row["n"]
        for row in df.groupBy("indicateur_id").agg(F.count(F.lit(1)).alias("n")).collect()
    }
    if observed != EXPECTED_COUNTS:
        sys.exit(
            "Volumes batch inattendus : "
            + ", ".join(f"{name}={observed.get(name, 0)}" for name in BATCH_INDICATORS)
            + f" (attendu ca_par_categorie={EXPECTED_COUNTS['ca_par_categorie']}, "
            f"commandes_par_heure={EXPECTED_COUNTS['commandes_par_heure']})"
        )


def write_mongo(df: DataFrame, uri: str, database: str, collection: str) -> None:
    """Écrit les documents dans MongoDB avec un _id stable (replace + upsert)."""
    (
        df.write.format("mongodb")
        .mode("append")
        .option("connection.uri", uri)
        .option("database", database)
        .option("collection", collection)
        .option("operationType", "replace")
        .option("upsertDocument", "true")
        .save()
    )


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)

    if not args.mongo_uri:
        print("ERREUR : MONGO_URI absent.", file=sys.stderr)
        return 1

    spark = build_spark()
    spark.sparkContext.setLogLevel("WARN")

    try:
        full_name = f"{args.catalog}.{args.table}"
        documents = prepare_documents(spark.table(full_name))
        validate_indicators(documents)
        check_counts(documents)
        count = documents.count()
        write_mongo(documents, args.mongo_uri, args.mongo_db, args.mongo_collection)
        print(
            f"[serving] {count} documents batch chargés dans "
            f"{args.mongo_db}.{args.mongo_collection}",
            flush=True,
        )
    finally:
        spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())