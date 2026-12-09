"""Générateur d'historique synthétique calé sur Olist (complément de volume, thème T4).

Olist ne contient qu'environ 1,55 million de lignes ; le sujet exige au moins 5 millions
d'enregistrements. Ce job produit un historique synthétique par rééchantillonnage, conformément
à la fiche de cadrage :

  - Distributions reprises : chaque commande Olist valide sert de modèle à `--replicas` copies,
    avec ses catégories, États, prix et frais de port, nombre d'articles, types de paiement et
    échéances, note d'avis et délais de livraison.
  - Saisonnalité : la copie n°k est décalée de k années, arrondies à un nombre entier de semaines
    (round(k × 365,2425 / 7)). L'heure et le jour de la semaine sont exacts, le mois est conservé
    à 3 jours près : les profils par mois, jour de semaine et heure sont ceux d'Olist.
  - Cohérence : seules les commandes modèles ayant au moins un article, au moins un paiement et
    des dates dans l'ordre achat <= validation <= expédition <= livraison sont copiées ; chaque
    commande synthétique a son client ; un facteur de prix de 0,90 à 1,10 est appliqué à toute la
    commande et le total des paiements est égal, au centime près, à la somme des prix et des frais
    de port.
  - Traçabilité : identifiants MD5 déterministes (graine fixe) ; la colonne origine vaut
    « synthetique » dès le chargement en bronze (olist_to_bronze.py --source synth).
  - Avis synthétiques sans texte (titre et commentaire vides).

Le résultat est écrit comme une **source brute** : des CSV au format Olist dans
hdfs://namenode:8020/datalake/bronze/synth/date=AAAA-MM-JJ/ (relance idempotente : mode overwrite,
même graine -> mêmes fichiers).

Lancement (après le chargement d'Olist en bronze) :
    docker exec spark-master /opt/spark/bin/spark-submit \
      --master spark://spark-master:7077 --executor-memory 1g --total-executor-cores 1 \
      /opt/spark-apps/batch/generate_synth_history.py --date 2026-12-07 --replicas 8
"""

from __future__ import annotations

import argparse
import datetime as dt
import json

from pyspark.sql import Column, DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from olist_to_bronze import CATALOG, MANIFEST_NAME, OLIST_TABLES, SYNTH_TABLES

DEFAULT_OUT_BASE = "hdfs://namenode:8020/datalake/bronze/synth"
TS_FORMAT = "yyyy-MM-dd HH:mm:ss"
SECONDS_PER_WEEK = 7 * 24 * 3600
DAYS_PER_YEAR = 365.2425
OLIST_LAST_DAY = dt.date(2018, 10, 17)  # dernière commande du jeu Olist
MONEY = "decimal(12,2)"

# Dates d'une commande, dans l'ordre chronologique attendu.
ORDER_DATES = ("order_purchase_timestamp", "order_approved_at",
               "order_delivered_carrier_date", "order_delivered_customer_date")


def max_years_for(ingest_date: str) -> int:
    """Nombre maximal de copies (une par année de décalage) restant antérieures à la date."""
    return max(1, int((dt.date.fromisoformat(ingest_date) - OLIST_LAST_DAY).days // DAYS_PER_YEAR))


def weeks_for_years(years: int) -> int:
    """Décalage en semaines entières le plus proche de `years` années."""
    return round(years * DAYS_PER_YEAR / 7)


def _hash_id(*parts) -> Column:
    """Identifiant déterministe (32 caractères hexadécimaux, comme les identifiants Olist)."""
    return F.md5(F.concat_ws("#", *[p if isinstance(p, Column) else F.lit(str(p)) for p in parts]))


def _ts(column: str) -> Column:
    return F.to_timestamp(F.col(column), TS_FORMAT)


def valid_template_orders(orders: DataFrame, items: DataFrame, payments: DataFrame) -> DataFrame:
    """Commandes Olist utilisables comme modèles : au moins un article, au moins un paiement,
    date d'achat renseignée et dates (renseignées) dans l'ordre chronologique."""
    in_order = _ts(ORDER_DATES[0]).isNotNull()
    for i, earlier in enumerate(ORDER_DATES):
        for later in ORDER_DATES[i + 1:]:
            in_order &= _ts(earlier).isNull() | _ts(later).isNull() | (_ts(earlier) <= _ts(later))
    return (
        orders.where(in_order)
        .join(items.select("order_id").distinct(), "order_id", "left_semi")
        .join(payments.select("order_id").distinct(), "order_id", "left_semi")
    )


def build_order_map(templates: DataFrame, replicas: int, seed: int) -> DataFrame:
    """Une ligne par (commande modèle, copie) : nouveaux identifiants, décalage, facteur de prix."""
    copies = templates.select("order_id", "customer_id").crossJoin(
        templates.sparkSession.range(1, replicas + 1).withColumnRenamed("id", "replica"))
    price_hash = F.xxhash64("order_id", "replica", F.lit(seed), F.lit("price"))
    return copies.select(
        "order_id",
        "customer_id",
        "replica",
        _hash_id("o", F.col("order_id"), F.col("replica"), seed).alias("new_order_id"),
        _hash_id("c", F.col("customer_id"), F.col("replica"), seed).alias("new_customer_id"),
        F.round(F.col("replica") * F.lit(DAYS_PER_YEAR / 7)).cast("long").alias("weeks"),
        (F.lit(0.9) + F.pmod(price_hash, F.lit(2001)) / F.lit(10000.0)).alias("price_factor"),
    )


def shift_ts(column: str) -> Column:
    """Décale un horodatage texte Olist d'un nombre entier de semaines (null reste null)."""
    seconds = F.unix_timestamp(F.col(column), TS_FORMAT) + F.col("weeks") * SECONDS_PER_WEEK
    return F.date_format(F.timestamp_seconds(seconds), TS_FORMAT).alias(column)


def scaled_money(column: str) -> Column:
    """Montant multiplié par le facteur de prix et arrondi au centime."""
    return (F.col(column).cast("double") * F.col("price_factor")).cast(MONEY)


def synth_orders(templates: DataFrame, order_map: DataFrame) -> DataFrame:
    _, cols = OLIST_TABLES["olist_orders"]
    joined = templates.drop("customer_id").join(order_map, "order_id")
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
        "price": scaled_money("price").cast("string").alias("price"),
        "freight_value": scaled_money("freight_value").cast("string").alias("freight_value"),
    }
    return joined.select(*[exprs.get(c, F.col(c)) for c in cols])


def synth_order_payments(payments: DataFrame, synth_items: DataFrame, order_map: DataFrame) -> DataFrame:
    """Paiements du modèle (types, échéances) dont la somme vaut exactement le total de la commande
    synthétique : le total est réparti au prorata des montants d'origine, le plus gros paiement
    absorbant l'écart d'arrondi (il ne peut donc pas devenir négatif)."""
    _, cols = OLIST_TABLES["olist_order_payments"]
    totals = synth_items.groupBy(F.col("order_id").alias("new_order_id")).agg(
        F.sum(F.col("price").cast(MONEY) + F.col("freight_value").cast(MONEY)).alias("order_total"))
    per_order = Window.partitionBy("new_order_id")
    largest_first = Window.partitionBy("new_order_id").orderBy(
        F.col("weight").desc(), F.col("payment_sequential").cast("int"), F.col("payment_type"))
    value = F.col("payment_value").cast("double")
    paid = F.sum(value).over(per_order)
    weighted = (
        payments.join(order_map.select("order_id", "new_order_id"), "order_id")
        .join(totals, "new_order_id")
        .withColumn("weight", F.when(paid > 0, value / paid).otherwise(1.0 / F.count(F.lit(1)).over(per_order)))
        .withColumn("share", (F.col("order_total") * F.col("weight")).cast(MONEY))
        .withColumn("absorbs", F.row_number().over(largest_first) == 1)
        .withColumn("others", F.sum(F.when(~F.col("absorbs"), F.col("share")).otherwise(F.lit(0))).over(per_order))
    )
    exprs = {
        "order_id": F.col("new_order_id").alias("order_id"),
        "payment_value": F.when(F.col("absorbs"), F.col("order_total") - F.col("others"))
        .otherwise(F.col("share")).cast(MONEY).cast("string").alias("payment_value"),
    }
    return weighted.select(*[exprs.get(c, F.col(c)) for c in cols])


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


def generate(sources: dict[str, DataFrame], replicas: int, seed: int) -> dict[str, DataFrame]:
    """sources : DataFrames bronze Olist (colonnes texte). Retourne les tables synthétiques."""
    templates = valid_template_orders(
        sources["olist_orders"], sources["olist_order_items"], sources["olist_order_payments"])
    order_map = build_order_map(templates, replicas, seed).cache()
    items = synth_order_items(sources["olist_order_items"], order_map).cache()
    return {
        "olist_orders": synth_orders(templates, order_map),
        "olist_order_items": items,
        "olist_order_payments": synth_order_payments(sources["olist_order_payments"], items, order_map),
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
    parser.add_argument("--replicas", type=int, default=8,
                        help="copies par commande Olist, une par année de décalage (8 -> ~4 M lignes)")
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--out-base", default=DEFAULT_OUT_BASE)
    args = parser.parse_args()
    max_years = max_years_for(args.date)
    if not 1 <= args.replicas <= max_years:
        parser.error(f"--replicas doit être entre 1 et {max_years} pour la date {args.date} "
                     "(la copie n°k est décalée de k années après Olist)")

    spark = SparkSession.builder.appName(f"synth-history-{args.date}").getOrCreate()
    spark.conf.set("spark.sql.session.timeZone", "UTC")  # décalages exacts, sans heure d'été
    try:
        sources = {t: read_latest_bronze(spark, t) for t in SYNTH_TABLES}
        out_dir = f"{args.out_base.rstrip('/')}/date={args.date}"
        counts = {}
        for table, df in generate(sources, args.replicas, args.seed).items():
            file_name, _ = OLIST_TABLES[table]
            # Même nom que le fichier Olist : un dossier de fichiers part-*.csv lisible tel quel.
            df.write.mode("overwrite").option("header", True).option("escape", '"').csv(f"{out_dir}/{file_name}")
            counts[file_name] = spark.read.option("header", True).csv(f"{out_dir}/{file_name}").count()
            print(f"[synth] {file_name} : {counts[file_name]:,} lignes", flush=True)
        manifest = {"source": "synth", "origine": "synthetique", "generator": "generate_synth_history.py",
                    "seed": args.seed, "replicas": args.replicas, "ingest_date": args.date,
                    "license": "données dérivées d'Olist (CC BY-NC-SA 4.0), générées par le groupe",
                    "rows": counts}
        write_text_file(spark, f"{out_dir}/{MANIFEST_NAME}", json.dumps(manifest, indent=2))
        print(f"[synth] total : {sum(counts.values()):,} lignes dans {out_dir}", flush=True)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
