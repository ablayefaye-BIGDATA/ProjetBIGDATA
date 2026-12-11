"""Charge les 2 cartes batch (gold.serving_indicateurs_batch) dans MongoDB.

Lit la table Iceberg produite par spark/batch/silver_to_gold.py (périmètre Omar)
et publie les documents dans datapulse.indicateurs, au même format que le streaming.

Idempotent : utilise un _id stable (indicateur_id|categorie|periode).
Usage :
    docker exec spark-master /opt/spark/bin/spark-submit \\
        --master spark://spark-master:7077 \\
        --packages org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.6.1,org.mongodb.spark:mongo-spark-connector_2.12:10.4.0 \\
        /opt/spark-apps/serving/load_batch.py
"""
from __future__ import annotations

import os
import sys
from datetime import datetime, timezone

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F


def build_spark() -> SparkSession:
    return (
        SparkSession.builder.appName("datapulse-serving-load-batch")
        .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
        .config("spark.sql.catalog.lakehouse", "org.apache.iceberg.spark.SparkCatalog")
        .config("spark.sql.catalog.lakehouse.type", "hadoop")
        .config("spark.sql.catalog.lakehouse.warehouse", "hdfs://namenode:8020/datalake/warehouse")
        .getOrCreate()
    )


def to_documents(df: DataFrame) -> DataFrame:
    """Transforme les lignes gold en documents MongoDB (_id stable, sans colonne technique)."""
    now = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    
    # Construit un _id stable : indicateur_id|categorie|periode
    df_out = df.select(
        F.concat_ws(
            "|",
            F.coalesce(F.col("indicateur_id"), F.lit("")),
            F.coalesce(F.col("categorie"), F.lit("")),
            F.coalesce(F.col("periode"), F.lit("")),
        ).alias("_id"),
        F.col("indicateur_id"),
        F.col("nom"),
        F.col("valeur").cast("double").alias("valeur"),
        F.col("unite"),
        F.col("type"),
        F.col("categorie"),
        F.col("categorie").alias("category"),
        F.col("periode"),
        F.col("rang").cast("int").alias("rang"),
        F.col("window_end"),
        F.lit(now).alias("updated_at"),
        F.lit("batch").alias("source"),
        F.coalesce(F.col("origine"), F.lit("reel")).alias("origine"),
    )
    return df_out


def check_counts(df: DataFrame) -> None:
    """Vérifie que la table contient bien 20 + 24 lignes, sinon arrête le job."""
    ca_count = df.filter(F.col("indicateur_id") == "ca_par_categorie").count()
    cmd_count = df.filter(F.col("indicateur_id") == "commandes_par_heure").count()
    
    if ca_count != 20 or cmd_count != 24:
        print(f"ERREUR : volume inattendu (ca={ca_count}/20, cmd={cmd_count}/24).", file=sys.stderr)
        sys.exit(1)
    
    print(f"OK : volume validé (ca={ca_count}, cmd={cmd_count}).")


def main() -> int:
    mongo_uri = os.getenv("MONGO_URI", "")
    mongo_db = os.getenv("MONGO_DB", "datapulse")
    mongo_coll = os.getenv("MONGO_COLLECTION", "indicateurs")

    if not mongo_uri:
        print("ERREUR : MONGO_URI absent.", file=sys.stderr)
        return 1

    spark = build_spark()
    spark.sparkContext.setLogLevel("WARN")

    table = "lakehouse.gold.serving_indicateurs_batch"
    try:
        df = spark.read.format("iceberg").load(table)
    except Exception as exc:  # noqa: BLE001
        print(f"ERREUR : table {table} indisponible ({exc}).", file=sys.stderr)
        return 2

    total = df.count()
    print(f"Lu {total} lignes depuis {table}.")
    if total == 0:
        print("Rien à charger.")
        return 0

    # 1. Vérification du volume (pour que la CI passe)
    check_counts(df)
    
    # 2. Transformation en documents
    df_out = to_documents(df)

    # 3. Écriture dans MongoDB
    (
        df_out.write.format("mongodb")
        .mode("append")
        .option("connection.uri", mongo_uri)
        .option("database", mongo_db)
        .option("collection", mongo_coll)
        .option("replaceDocument", "true")
        .save()
    )

    print(f"OK : {total} documents batch publiés dans {mongo_db}.{mongo_coll}.")
    return 0


if __name__ == "__main__":
    sys.exit(main())