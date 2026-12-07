"""Générateur d'historique synthétique calé sur Olist (complément de volume, thème T4).

Olist ne contient qu'environ 1,55 million de lignes ; le sujet exige au moins 5 millions
d'enregistrements. Ce job produit un historique synthétique **réaliste** par rééchantillonnage :

  - chaque commande Olist réelle sert de modèle à `--replicas` copies ;
  - chaque copie reçoit de nouveaux identifiants (MD5 déterministe), un décalage d'un nombre
    entier de **semaines** (l'heure et le jour de la semaine sont conservés, donc les profils
    « même heure / même jour » utilisés par les indicateurs croisés restent ceux d'Olist) et un
    facteur de prix entre 0,90 et 1,10 appliqué à toute la commande (articles, frais de port et
    paiements restent cohérents entre eux) ;
  - produits, vendeurs, statut, nombre d'articles, moyens de paiement, note d'avis et délais
    de livraison sont ceux de la commande modèle, ce qui conserve les distributions d'Olist ;
  - les avis synthétiques n'ont pas de texte (titre et commentaire vides).

Le résultat est écrit comme une **source brute** : des CSV au format Olist dans
hdfs://namenode:8020/datalake/bronze/synth/date=AAAA-MM-JJ/, puis chargé dans les tables
lakehouse.bronze.synth_* par olist_to_bronze.py --source synth.

Déterministe et idempotent : avec la même graine et les mêmes paramètres, une relance produit
exactement les mêmes fichiers (mode overwrite).

Lancement (après le chargement d'Olist en bronze) :
    docker exec spark-master /opt/spark/bin/spark-submit \
      --master spark://spark-master:7077 --executor-memory 1g --total-executor-cores 1 \
      /opt/spark-apps/batch/generate_synth_history.py --date 2026-12-07 --replicas 8
"""

from __future__ import annotations

import argparse
import datetime as dt
import json

from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F

from olist_to_bronze import CATALOG, MANIFEST_NAME, OLIST_TABLES, SYNTH_TABLES

DEFAULT_OUT_BASE = "hdfs://namenode:8020/datalake/bronze/synth"
TS_FORMAT = "yyyy-MM-dd HH:mm:ss"
SECONDS_PER_WEEK = 7 * 24 * 3600
OLIST_LAST_DAY = dt.date(2018, 10, 17)  # dernière commande du jeu Olist


def max_weeks_for(ingest_date: str) -> int:
    """Décalage maximal pour que les commandes synthétiques restent antérieures à la date."""
    return max(1, (dt.date.fromisoformat(ingest_date) - OLIST_LAST_DAY).days // 7)


def _hash_id(*parts) -> Column:
    """Identifiant déterministe (32 caractères hexadécimaux, comme les identifiants Olist)."""
    return F.md5(F.concat_ws("#", *[p if isinstance(p, Column) else F.lit(str(p)) for p in parts]))


def build_order_map(orders: DataFrame, replicas: int, seed: int, max_weeks: int) -> DataFrame:
    """Une ligne par (commande modèle, copie) : nouveaux identifiants, décalage, facteur de prix."""
    copies = orders.select("order_id", "customer_id").crossJoin(
        orders.sparkSession.range(1, replicas + 1).withColumnRenamed("id", "replica"))
    weeks_hash = F.xxhash64("order_id", "replica", F.lit(seed), F.lit("weeks"))
    price_hash = F.xxhash64("order_id", "replica", F.lit(seed), F.lit("price"))
    return copies.select(
        "order_id",
        "customer_id",
        "replica",
        _hash_id("o", F.col("order_id"), F.col("replica"), seed).alias("new_order_id"),
        _hash_id("c", F.col("customer_id"), F.col("replica"), seed).alias("new_customer_id"),
        (F.pmod(weeks_hash, F.lit(max_weeks)) + 1).alias("weeks"),
        (F.lit(0.9) + F.pmod(price_hash, F.lit(2001)) / F.lit(10000.0)).alias("price_factor"),
    )


def shift_ts(column: str) -> Column:
    """Décale un horodatage texte Olist d'un nombre entier de semaines (null reste null)."""
    seconds = F.unix_timestamp(F.col(column), TS_FORMAT) + F.col("weeks") * SECONDS_PER_WEEK
    return F.date_format(F.timestamp_seconds(seconds), TS_FORMAT).alias(column)


def money(column: str) -> Column:
    return F.format_string("%.2f", F.col(column).cast("double") * F.col("price_factor")).alias(column)


def synth_orders(orders: DataFrame, order_map: DataFrame) -> DataFrame:
    _, cols = OLIST_TABLES["olist_orders"]
    joined = orders.drop("customer_id").join(order_map, "order_id")
    exprs = {
        "order_id": F.col("new_order_id").alias("order_id"),
        "customer_id": F.col("new_customer_id").alias("customer_id"),
        "order_status": F.col("order_status"),
    }
    return joined.select(*[exprs.get(c, shift_ts(c)) for c in cols])


def synth_order_items(items: DataFrame, order_map: DataFrame) -> DataFrame:
    _, cols = OLIST_TABLES["olist_order_items"]
    joined = items.join(order_map.drop("customer_id"), "order_id")
    exprs = {
        "order_id": F.col("new_order_id").alias("order_id"),
        "shipping_limit_date": shift_ts("shipping_limit_date"),
        "price": money("price"),
        "freight_value": money("freight_value"),
    }
    return joined.select(*[exprs.get(c, F.col(c)) for c in cols])


def synth_order_payments(payments: DataFrame, order_map: DataFrame) -> DataFrame:
    _, cols = OLIST_TABLES["olist_order_payments"]
    joined = payments.join(order_map.drop("customer_id"), "order_id")
    exprs = {"order_id": F.col("new_order_id").alias("order_id"), "payment_value": money("payment_value")}
    return joined.select(*[exprs.get(c, F.col(c)) for c in cols])


def synth_order_reviews(reviews: DataFrame, order_map: DataFrame, seed: int) -> DataFrame:
    _, cols = OLIST_TABLES["olist_order_reviews"]
    joined = reviews.join(order_map.drop("customer_id"), "order_id")
    exprs = {
        "review_id": _hash_id("r", F.col("review_id"), F.col("order_id"), F.col("replica"), seed).alias("review_id"),
        "order_id": F.col("new_order_id").alias("order_id"),
        "review_score": F.col("review_score"),
        "review_comment_title": F.lit(None).cast("string").alias("review_comment_title"),
        "review_comment_message": F.lit(None).cast("string").alias("review_comment_message"),
    }
    return joined.select(*[exprs.get(c, shift_ts(c)) for c in cols])


def synth_customers(customers: DataFrame, order_map: DataFrame, seed: int) -> DataFrame:
    """Un client synthétique par commande synthétique, localisé comme le client modèle.
    customer_unique_id est dérivé par copie : les clients récurrents d'Olist le restent."""
    _, cols = OLIST_TABLES["olist_customers"]
    joined = customers.join(order_map.select("customer_id", "replica", "new_customer_id"), "customer_id")
    exprs = {
        "customer_id": F.col("new_customer_id").alias("customer_id"),
        "customer_unique_id": _hash_id("u", F.col("customer_unique_id"), F.col("replica"), seed)
        .alias("customer_unique_id"),
    }
    return joined.select(*[exprs.get(c, F.col(c)) for c in cols])


def generate(sources: dict[str, DataFrame], replicas: int, seed: int, max_weeks: int) -> dict[str, DataFrame]:
    """sources : DataFrames bronze Olist (colonnes texte). Retourne les tables synthétiques."""
    order_map = build_order_map(sources["olist_orders"], replicas, seed, max_weeks).cache()
    return {
        "olist_orders": synth_orders(sources["olist_orders"], order_map),
        "olist_order_items": synth_order_items(sources["olist_order_items"], order_map),
        "olist_order_payments": synth_order_payments(sources["olist_order_payments"], order_map),
        "olist_order_reviews": synth_order_reviews(sources["olist_order_reviews"], order_map, seed),
        "olist_customers": synth_customers(sources["olist_customers"], order_map, seed),
    }


def read_latest_bronze(spark: SparkSession, table: str, catalog: str = CATALOG) -> DataFrame:
    full_name = f"{catalog}.bronze.{table}"
    latest = spark.table(full_name).agg(F.max("_ingest_date")).first()[0]
    if latest is None:
        raise RuntimeError(f"{full_name} est vide : charger Olist en bronze d'abord")
    _, cols = OLIST_TABLES[table]
    return spark.table(full_name).where(F.col("_ingest_date") == latest).select(*cols)


def write_text_file(spark: SparkSession, path: str, content: str) -> None:
    jvm = spark.sparkContext._jvm
    hadoop_path = jvm.org.apache.hadoop.fs.Path(path)
    fs = hadoop_path.getFileSystem(spark.sparkContext._jsc.hadoopConfiguration())
    stream = fs.create(hadoop_path, True)
    try:
        stream.write(bytearray(content.encode("utf-8")))
    finally:
        stream.close()


def main() -> None:
    parser = argparse.ArgumentParser(description="Historique synthétique calé sur Olist -> HDFS bronze/synth")
    parser.add_argument("--date", default=dt.date.today().isoformat(), help="date d'ingestion AAAA-MM-JJ")
    parser.add_argument("--replicas", type=int, default=8, help="copies par commande Olist (8 -> ~4,1 M lignes)")
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--out-base", default=DEFAULT_OUT_BASE)
    args = parser.parse_args()
    max_weeks = max_weeks_for(args.date)

    spark = SparkSession.builder.appName(f"synth-history-{args.date}").getOrCreate()
    spark.conf.set("spark.sql.session.timeZone", "UTC")  # décalages exacts, sans heure d'été
    try:
        sources = {t: read_latest_bronze(spark, t) for t in SYNTH_TABLES}
        out_dir = f"{args.out_base.rstrip('/')}/date={args.date}"
        counts = {}
        for table, df in generate(sources, args.replicas, args.seed, max_weeks).items():
            file_name, _ = OLIST_TABLES[table]
            # Même nom que le fichier Olist : un dossier de fichiers part-*.csv lisible tel quel.
            df.write.mode("overwrite").option("header", True).option("escape", '"').csv(f"{out_dir}/{file_name}")
            counts[file_name] = spark.read.option("header", True).csv(f"{out_dir}/{file_name}").count()
            print(f"[synth] {file_name} : {counts[file_name]:,} lignes", flush=True)
        manifest = {"source": "synth", "generator": "generate_synth_history.py", "seed": args.seed,
                    "replicas": args.replicas, "max_weeks": max_weeks, "ingest_date": args.date,
                    "license": "données générées par le groupe, calées sur Olist (CC BY-NC-SA 4.0)",
                    "rows": counts}
        write_text_file(spark, f"{out_dir}/{MANIFEST_NAME}", json.dumps(manifest, indent=2))
        print(f"[synth] total : {sum(counts.values()):,} lignes dans {out_dir}", flush=True)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
