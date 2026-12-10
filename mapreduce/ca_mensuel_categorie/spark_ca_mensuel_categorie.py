"""Version Spark du même indicateur (CA mensuel par catégorie), sur les mêmes CSV bronze.

Mêmes règles que la version MapReduce : identifiants et catégories en minuscules, catégorie
anglaise sinon portugaise sinon « unknown », commandes annulées ou indisponibles exclues,
montant = prix + frais de port. Même format de sortie (TSV sans en-tête).
"""

import argparse
import time

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

ORDERS = ["order_id", "customer_id", "order_status", "order_purchase_timestamp", "order_approved_at",
          "order_delivered_carrier_date", "order_delivered_customer_date", "order_estimated_delivery_date"]
ITEMS = ["order_id", "order_item_id", "product_id", "seller_id", "shipping_limit_date", "price", "freight_value"]
PRODUCTS = ["product_id", "product_category_name", "name_length", "description_length", "photos_qty",
            "weight_g", "length_cm", "height_cm", "width_cm"]
TRANSLATION = ["product_category_name", "product_category_name_english"]


def read_csv(spark, paths, columns):
    return spark.read.option("header", True).csv(paths).toDF(*columns)


def strip(column):
    """Espaces et retours chariot (fins de ligne Windows d'Olist) retirés aux deux bouts."""
    return F.regexp_replace(F.col(column), r"^\s+|\s+$", "")


def norm(column):
    return F.lower(strip(column))


def ca_mensuel_categorie(orders, items, products, translation):
    english = translation.select(norm("product_category_name").alias("pt"),
                                 norm("product_category_name_english").alias("en"))
    categories = (products.select(norm("product_id").alias("product_id"), norm("product_category_name").alias("pt"))
                  .join(english, "pt", "left")
                  .select("product_id", F.coalesce("en", "pt", F.lit("unknown")).alias("categorie")))
    sold = (orders.select(norm("order_id").alias("order_id"),
                          F.substring(strip("order_purchase_timestamp"), 1, 7).alias("annee_mois"),
                          F.coalesce(norm("order_status"), F.lit("")).alias("statut"))
            .where(~F.col("statut").isin("canceled", "unavailable") & (F.col("annee_mois") != "")))
    lines = (items.select(norm("order_id").alias("order_id"), norm("product_id").alias("product_id"),
                          (strip("price").cast("decimal(12,2)") + strip("freight_value").cast("decimal(12,2)"))
                          .alias("montant"))
             .where(F.col("montant").isNotNull()))
    return (lines.join(sold, "order_id").join(categories, "product_id", "left")
            .withColumn("categorie", F.coalesce("categorie", F.lit("unknown")))
            .groupBy("annee_mois", "categorie")
            .agg(F.sum("montant").cast("decimal(18,2)").alias("ca"),
                 F.countDistinct("order_id").alias("nb_commandes"),
                 F.count(F.lit(1)).alias("nb_articles")))


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--bronze", default="hdfs://namenode:8020/datalake/bronze")
    parser.add_argument("--date", default="2026-12-07")
    parser.add_argument("--output", default="hdfs://namenode:8020/datalake/comparaison/spark")
    args = parser.parse_args()

    spark = SparkSession.builder.appName("comparaison-spark-ca-mensuel").getOrCreate()
    start = time.time()
    folders = ["%s/%s/date=%s" % (args.bronze, source, args.date) for source in ("olist", "synth")]
    orders = read_csv(spark, [f + "/olist_orders_dataset.csv" for f in folders], ORDERS)
    items = read_csv(spark, [f + "/olist_order_items_dataset.csv" for f in folders], ITEMS)
    products = read_csv(spark, folders[0] + "/olist_products_dataset.csv", PRODUCTS)
    translation = read_csv(spark, folders[0] + "/product_category_name_translation.csv", TRANSLATION)
    result = ca_mensuel_categorie(orders, items, products, translation)
    result.coalesce(1).write.mode("overwrite").option("sep", "\t").csv(args.output)
    print("[spark] calcul et écriture : %.1f s" % (time.time() - start), flush=True)
    spark.stop()


if __name__ == "__main__":
    main()
