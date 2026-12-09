"""Ingestion batch, étape 1 (suite) : chargement des CSV bruts d'Olist dans les tables Iceberg bronze.

Lit les fichiers déposés par ingestion/olist/download_olist.py dans
hdfs://namenode:8020/datalake/bronze/olist/date=AAAA-MM-JJ/ et les charge **tels quels** :
toutes les colonnes restent en STRING (le typage se fait en silver), avec quatre colonnes
techniques ajoutées : _ingest_date, _source_file, _ingested_at et origine (« reel » pour Olist,
« synthetique » pour l'historique généré), conservée ensuite en silver et en gold.

Idempotence : chaque table est partitionnée par _ingest_date et l'écriture remplace
uniquement la partition de la date traitée (overwritePartitions). Relancer le job pour la
même date donne exactement le même nombre de lignes.

Deux sources partagent ce chargeur :
  - olist : les 9 CSV téléchargés -> lakehouse.bronze.olist_* ;
  - synth : l'historique généré par generate_synth_history.py -> lakehouse.bronze.synth_*
    (5 tables, même format que les fichiers Olist correspondants).

Lancement :
    docker exec spark-master /opt/spark/bin/spark-submit \
      --master spark://spark-master:7077 --executor-memory 1g --total-executor-cores 1 \
      /opt/spark-apps/batch/olist_to_bronze.py --date 2026-12-07 [--source synth]
"""

from __future__ import annotations

import argparse
import datetime as dt

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

CATALOG = "lakehouse"
RAW_ROOT = "hdfs://namenode:8020/datalake/bronze"
MANIFEST_NAME = "_MANIFEST.json"

# Table bronze -> (fichier source, colonnes attendues dans l'ordre du fichier).
# Les fautes « lenght » sont celles du jeu de données d'origine : on les garde en bronze.
OLIST_TABLES: dict[str, tuple[str, tuple[str, ...]]] = {
    "olist_customers": ("olist_customers_dataset.csv", (
        "customer_id", "customer_unique_id", "customer_zip_code_prefix", "customer_city", "customer_state")),
    "olist_geolocation": ("olist_geolocation_dataset.csv", (
        "geolocation_zip_code_prefix", "geolocation_lat", "geolocation_lng", "geolocation_city",
        "geolocation_state")),
    "olist_order_items": ("olist_order_items_dataset.csv", (
        "order_id", "order_item_id", "product_id", "seller_id", "shipping_limit_date", "price",
        "freight_value")),
    "olist_order_payments": ("olist_order_payments_dataset.csv", (
        "order_id", "payment_sequential", "payment_type", "payment_installments", "payment_value")),
    "olist_order_reviews": ("olist_order_reviews_dataset.csv", (
        "review_id", "order_id", "review_score", "review_comment_title", "review_comment_message",
        "review_creation_date", "review_answer_timestamp")),
    "olist_orders": ("olist_orders_dataset.csv", (
        "order_id", "customer_id", "order_status", "order_purchase_timestamp", "order_approved_at",
        "order_delivered_carrier_date", "order_delivered_customer_date", "order_estimated_delivery_date")),
    "olist_products": ("olist_products_dataset.csv", (
        "product_id", "product_category_name", "product_name_lenght", "product_description_lenght",
        "product_photos_qty", "product_weight_g", "product_length_cm", "product_height_cm",
        "product_width_cm")),
    "olist_sellers": ("olist_sellers_dataset.csv", (
        "seller_id", "seller_zip_code_prefix", "seller_city", "seller_state")),
    "product_category_translation": ("product_category_name_translation.csv", (
        "product_category_name", "product_category_name_english")),
}

# Colonnes techniques ajoutées en bronze, dans l'ordre de la table.
METADATA_COLUMNS = {"_ingest_date": "DATE", "_source_file": "STRING", "_ingested_at": "TIMESTAMP",
                    "origine": "STRING"}

# Tables produites par le générateur d'historique synthétique (même format que chez Olist).
SYNTH_TABLES = ("olist_orders", "olist_order_items", "olist_order_payments",
                "olist_order_reviews", "olist_customers")

# Source -> {spécification de fichier (clé de OLIST_TABLES) : nom de la table bronze}.
SOURCES: dict[str, dict[str, str]] = {
    "olist": {spec: spec for spec in OLIST_TABLES},
    # Python 3.8 dans l'image Spark : pas de str.removeprefix.
    "synth": {spec: "synth_" + spec[len("olist_"):] for spec in SYNTH_TABLES},
}

# Valeur de la colonne origine selon la source (fiche de cadrage : traçabilité réel / synthétique).
ORIGINES = {"olist": "reel", "synth": "synthetique"}


def bronze_ddl(spec: str, catalog: str = CATALOG, table: str | None = None) -> str:
    """DDL Iceberg d'une table bronze (même contenu que sql/ddl/01_bronze_olist.sql).
    `spec` désigne le format de fichier ; `table` le nom de la table (par défaut le même)."""
    _, columns = OLIST_TABLES[spec]
    table = table or spec
    cols = ",\n  ".join([f"{name} STRING" for name in columns]
                         + [f"{name} {kind}" for name, kind in METADATA_COLUMNS.items()])
    return (
        f"CREATE TABLE IF NOT EXISTS {catalog}.bronze.{table} (\n  {cols}\n)\n"
        "USING iceberg\nPARTITIONED BY (_ingest_date)\n"
        "TBLPROPERTIES ('format-version'='2', 'write.format.default'='parquet')"
    )


def clean_header(name: str) -> str:
    """Supprime le BOM UTF-8, les espaces et les retours chariot d'un nom de colonne."""
    return name.replace("\ufeff", "").strip().lower()


def normalize_columns(df: DataFrame) -> DataFrame:
    return df.toDF(*[clean_header(c) for c in df.columns])


def check_columns(actual: list[str], expected: tuple[str, ...], table: str) -> None:
    """Arrête le chargement si le fichier source ne correspond plus au schéma attendu."""
    missing = [c for c in expected if c not in actual]
    extra = [c for c in actual if c not in expected]
    if missing or extra:
        raise ValueError(f"{table} : schéma source inattendu (manquantes={missing}, en trop={extra})")


def read_raw_csv(spark: SparkSession, path: str) -> DataFrame:
    """Lecture brute : tout en texte, champs multi-lignes autorisés (commentaires d'avis)."""
    return (
        spark.read
        .option("header", True)
        .option("inferSchema", False)
        .option("multiLine", True)
        .option("quote", '"')
        .option("escape", '"')
        .option("encoding", "UTF-8")
        .option("mode", "PERMISSIVE")
        .csv(path)
    )


def strip_carriage_returns(df: DataFrame) -> DataFrame:
    """Les fichiers aux fins de ligne Windows laissent un \\r sur la dernière colonne."""
    last = df.columns[-1]
    return df.withColumn(last, F.regexp_replace(F.col(last), "\r$", ""))


def add_ingest_metadata(df: DataFrame, ingest_date: str, source_file: str, origine: str) -> DataFrame:
    return (
        df.withColumn("_ingest_date", F.lit(ingest_date).cast("date"))
        .withColumn("_source_file", F.lit(source_file))
        .withColumn("_ingested_at", F.current_timestamp())
        .withColumn("origine", F.lit(origine))
    )


def prepare_bronze(spark: SparkSession, table: str, raw_dir: str, ingest_date: str,
                   origine: str = "reel") -> DataFrame:
    file_name, expected = OLIST_TABLES[table]
    path = f"{raw_dir}/{file_name}"
    df = normalize_columns(read_raw_csv(spark, path))
    check_columns(df.columns, expected, table)
    df = strip_carriage_returns(df.select(*expected))
    return add_ingest_metadata(df, ingest_date, path, origine)


def hdfs_exists(spark: SparkSession, path: str) -> bool:
    jvm = spark.sparkContext._jvm
    hadoop_path = jvm.org.apache.hadoop.fs.Path(path)
    fs = hadoop_path.getFileSystem(spark.sparkContext._jsc.hadoopConfiguration())
    return fs.exists(hadoop_path)


def missing_metadata_columns(existing: list[str]) -> list[str]:
    """Colonnes techniques absentes d'une table bronze créée par une version antérieure."""
    return [name for name in METADATA_COLUMNS if name not in existing]


def evolve_schema(spark: SparkSession, full_name: str) -> None:
    """Évolution de schéma Iceberg : ajoute les colonnes manquantes sans réécrire les données
    (les lignes déjà chargées lisent NULL pour la nouvelle colonne)."""
    for name in missing_metadata_columns(spark.table(full_name).columns):
        spark.sql(f"ALTER TABLE {full_name} ADD COLUMN {name} {METADATA_COLUMNS[name]}")
        print(f"[bronze] {full_name} : colonne {name} ajoutée (évolution de schéma)", flush=True)


def load_date(spark: SparkSession, ingest_date: str, raw_base: str | None = None,
              source: str = "olist", catalog: str = CATALOG) -> dict[str, int]:
    raw_dir = f"{(raw_base or f'{RAW_ROOT}/{source}').rstrip('/')}/date={ingest_date}"
    if not hdfs_exists(spark, f"{raw_dir}/{MANIFEST_NAME}"):
        producer = ("ingestion/olist/download_olist.py" if source == "olist"
                    else "spark/batch/generate_synth_history.py")
        raise FileNotFoundError(f"{raw_dir}/{MANIFEST_NAME} absent : lancer d'abord {producer} --date {ingest_date}")

    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {catalog}.bronze")
    counts = {}
    for spec, table in SOURCES[source].items():
        full_name = f"{catalog}.bronze.{table}"
        spark.sql(bronze_ddl(spec, catalog, table))
        evolve_schema(spark, full_name)
        df = prepare_bronze(spark, spec, raw_dir, ingest_date, ORIGINES[source])
        df.writeTo(full_name).overwritePartitions()
        counts[table] = spark.table(full_name).where(F.col("_ingest_date") == ingest_date).count()
        print(f"[bronze] {full_name} date={ingest_date} : {counts[table]:,} lignes", flush=True)
    return counts


def main() -> None:
    parser = argparse.ArgumentParser(description="CSV bruts (HDFS) -> tables Iceberg bronze")
    parser.add_argument("--date", default=dt.date.today().isoformat(), help="date d'ingestion AAAA-MM-JJ")
    parser.add_argument("--source", choices=sorted(SOURCES), default="olist")
    parser.add_argument("--raw-base", default=None, help=f"défaut : {RAW_ROOT}/<source>")
    args = parser.parse_args()
    dt.date.fromisoformat(args.date)  # validation du format

    spark = SparkSession.builder.appName(f"{args.source}-to-bronze-{args.date}").getOrCreate()
    try:
        counts = load_date(spark, args.date, args.raw_base, args.source)
        print(f"[bronze] total : {sum(counts.values()):,} lignes pour {len(counts)} tables", flush=True)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
