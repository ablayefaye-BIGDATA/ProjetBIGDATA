"""Traitement batch, étape 4 : zone bronze -> zone silver (données nettoyées et typées).

Pour chaque entité Olist, le job lit la dernière partition bronze (sources « olist » et « synth »
réunies, la colonne origine distinguant « reel » et « synthetique ») et applique :

  - typage : dates en TIMESTAMP, montants en DECIMAL(12,2), entiers en INT ;
  - normalisation : identifiants et codes nettoyés, villes en minuscules sans accents, États en
    majuscules, préfixes de code postal sur 5 chiffres, faute « lenght » corrigée ;
  - valeurs manquantes : catégorie absente -> « unknown », catégorie sans traduction -> nom
    portugais ; les autres colonnes facultatives restent NULL ;
  - pseudonymisation : customer_id et customer_unique_id remplacés par un SHA-256 salé
    (sel PSEUDONYMIZATION_SALT lu dans l'environnement, jamais dans le dépôt), y compris dans la
    copie de ligne conservée en quarantaine ;
  - contrôles : chaque ligne qui viole une règle (clé manquante, date illisible, statut inconnu,
    montant invalide, référence vers une commande / un client / un produit inconnu...) part dans
    lakehouse.silver.quarantaine avec le motif du rejet ;
  - dédoublonnage : les doublons exacts sont supprimés, deux lignes différentes partageant la même
    clé sont gardées une fois et l'autre part en quarantaine (« doublon de clé »).

Idempotence : chaque table silver est entièrement remplacée (un nouvel instantané Iceberg, l'ancien
reste lisible par time travel) ; la quarantaine est remplacée pour la date d'exécution (_run_date).

Lancement :
    docker exec spark-master /opt/spark/bin/spark-submit \
      --master spark://spark-master:7077 --driver-memory 512m --executor-memory 1g \
      --total-executor-cores 1 /opt/spark-apps/batch/bronze_to_silver.py --date 2026-12-07
"""

from __future__ import annotations

import argparse
import datetime as dt
import os

from pyspark import StorageLevel
from pyspark.sql import Column, DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from olist_to_bronze import CATALOG, OLIST_TABLES, ORIGINES, SOURCES

TS_FORMAT = "yyyy-MM-dd HH:mm:ss"
MONEY = "decimal(12,2)"
BRAZIL_STATES = ("AC", "AL", "AM", "AP", "BA", "CE", "DF", "ES", "GO", "MA", "MG", "MS", "MT", "PA",
                 "PB", "PE", "PI", "PR", "RJ", "RN", "RO", "RR", "RS", "SC", "SE", "SP", "TO")
ORDER_STATUSES = ("approved", "canceled", "created", "delivered", "invoiced", "processing", "shipped",
                  "unavailable")
PAYMENT_TYPES = ("boleto", "credit_card", "debit_card", "voucher")
ACCENTS_FROM = "áàâãäéèêëíìîïóòôõöúùûüçñ"
ACCENTS_TO = "aaaaaeeeeiiiiooooouuuucn"
UNKNOWN_CATEGORY = "unknown"

# Schéma des tables silver : colonnes métier, partitionnement caché Iceberg (ou None).
SILVER_TABLES = {
    "customers": ([("customer_id_hash", "STRING"), ("customer_unique_id_hash", "STRING"),
                   ("zip_code_prefix", "STRING"), ("city", "STRING"), ("state", "STRING")], None),
    "sellers": ([("seller_id", "STRING"), ("zip_code_prefix", "STRING"), ("city", "STRING"),
                 ("state", "STRING")], None),
    "products": ([("product_id", "STRING"), ("category", "STRING"), ("category_pt", "STRING"),
                  ("name_length", "INT"), ("description_length", "INT"), ("photos_qty", "INT"),
                  ("weight_g", "INT"), ("length_cm", "INT"), ("height_cm", "INT"), ("width_cm", "INT")], None),
    "geolocation": ([("zip_code_prefix", "STRING"), ("lat", "DOUBLE"), ("lng", "DOUBLE"),
                     ("city", "STRING"), ("state", "STRING")], None),
    "orders": ([("order_id", "STRING"), ("customer_id_hash", "STRING"), ("order_status", "STRING"),
                ("purchase_ts", "TIMESTAMP"), ("approved_ts", "TIMESTAMP"), ("delivered_carrier_ts", "TIMESTAMP"),
                ("delivered_customer_ts", "TIMESTAMP"), ("estimated_delivery_date", "DATE")],
               "months(purchase_ts)"),
    "order_items": ([("order_id", "STRING"), ("order_item_id", "INT"), ("product_id", "STRING"),
                     ("seller_id", "STRING"), ("shipping_limit_ts", "TIMESTAMP"), ("price", "DECIMAL(12,2)"),
                     ("freight_value", "DECIMAL(12,2)")], None),
    "order_payments": ([("order_id", "STRING"), ("payment_sequential", "INT"), ("payment_type", "STRING"),
                        ("payment_installments", "INT"), ("payment_value", "DECIMAL(12,2)")], None),
    "order_reviews": ([("review_id", "STRING"), ("order_id", "STRING"), ("review_score", "INT"),
                       ("review_comment_title", "STRING"), ("review_comment_message", "STRING"),
                       ("review_creation_ts", "TIMESTAMP"), ("review_answer_ts", "TIMESTAMP")],
                      "months(review_creation_ts)"),
}
META_COLUMNS = [("origine", "STRING"), ("_ingest_date", "DATE"), ("_processed_at", "TIMESTAMP")]
QUARANTINE_COLUMNS = [("source_table", "STRING"), ("origine", "STRING"), ("motif", "STRING"),
                      ("cle", "STRING"), ("ligne", "STRING"), ("_ingest_date", "DATE"),
                      ("_run_date", "DATE"), ("_rejected_at", "TIMESTAMP")]


def silver_ddl(table: str, catalog: str = CATALOG) -> str:
    """DDL Iceberg d'une table silver (même contenu que sql/ddl/02_silver.sql)."""
    if table == "quarantaine":
        columns, partition = QUARANTINE_COLUMNS, "_run_date"
    else:
        business, partition = SILVER_TABLES[table]
        columns = business + META_COLUMNS
    cols = ",\n  ".join(f"{name} {kind}" for name, kind in columns)
    partition_clause = f"PARTITIONED BY ({partition})\n" if partition else ""
    return (f"CREATE TABLE IF NOT EXISTS {catalog}.silver.{table} (\n  {cols}\n)\n"
            f"USING iceberg\n{partition_clause}"
            "TBLPROPERTIES ('format-version'='2', 'write.format.default'='parquet')")


# --------------------------------------------------------------------------- fonctions de nettoyage

def nullify(column: str) -> Column:
    """Texte rogné ; chaîne vide -> NULL."""
    trimmed = F.trim(F.col(column))
    return F.when(trimmed == "", F.lit(None)).otherwise(trimmed)


def norm_text(column: str) -> Column:
    """Minuscules, sans accents (y compris les accents combinants), espaces simples."""
    text = F.translate(F.lower(nullify(column)), ACCENTS_FROM, ACCENTS_TO)
    text = F.regexp_replace(text, r"\p{M}", "")
    return F.regexp_replace(text, r"\s+", " ")


def norm_code(column: str) -> Column:
    return F.lower(nullify(column))


def zip_prefix(column: str) -> Column:
    return F.lpad(nullify(column), 5, "0")


def to_ts(column: str) -> Column:
    return F.to_timestamp(nullify(column), TS_FORMAT)


def to_int(column: str) -> Column:
    return nullify(column).cast("double").cast("int")


def to_money(column: str) -> Column:
    return nullify(column).cast(MONEY)


def unreadable(raw_column: str, typed_column: str) -> Column:
    """Valeur source renseignée mais illisible une fois typée."""
    return F.col("raw_" + raw_column).isNotNull() & F.col(typed_column).isNull()


def pseudonymize(column: str, salt: str) -> Column:
    """SHA-256 salé : irréversible sans le sel, stable (même client -> même valeur)."""
    value = nullify(column)
    return F.when(value.isNull(), F.lit(None)).otherwise(
        F.sha2(F.concat(F.lit(salt), F.lit(":"), value), 256))


# --------------------------------------------------------------------------- mécanique commune

def prepare(raw: DataFrame, spec: str, typed: dict, hidden: dict | None = None) -> DataFrame:
    """Garde les colonnes brutes (préfixe raw_), ajoute les colonnes typées et une copie JSON de la
    ligne source pour la quarantaine. `hidden` remplace des colonnes sensibles (identifiants clients)
    par leur pseudonyme, y compris dans la copie JSON."""
    hidden = hidden or {}
    _, raw_cols = OLIST_TABLES[spec]
    raw_json = F.to_json(F.struct(*[(hidden[c] if c in hidden else F.col(c)).alias(c) for c in raw_cols]))
    return raw.select(
        *[nullify(c).alias("raw_" + c) for c in raw_cols if c not in hidden],
        *[expr.alias(name) for name, expr in typed.items()],
        raw_json.alias("_raw"),
        "origine",
        "_ingest_date",
    )


def flag_unknown_reference(df: DataFrame, column: str, reference: DataFrame, ref_column: str,
                           flag: str) -> DataFrame:
    """Ajoute `flag` = True quand la valeur de `column` existe dans la table de référence."""
    keys = reference.select(F.col(ref_column).alias("_ref_key")).distinct().withColumn(flag, F.lit(True))
    return df.join(keys, df[column] == keys["_ref_key"], "left").drop("_ref_key")


def is_unknown(column: str, flag: str) -> Column:
    return F.col(column).isNotNull() & F.col(flag).isNull()


def to_quarantine(rejected: DataFrame, table: str, key: list, run_date: str) -> DataFrame:
    return rejected.select(
        F.lit(table).alias("source_table"),
        "origine",
        F.col("_motif").alias("motif"),
        F.concat_ws("|", *[F.col(k).cast("string") for k in key]).alias("cle"),
        F.col("_raw").alias("ligne"),
        "_ingest_date",
        F.lit(run_date).cast("date").alias("_run_date"),
        F.current_timestamp().alias("_rejected_at"),
    )


def split(df: DataFrame, rules: list, key: list | None, table: str, run_date: str):
    """Applique les règles (la première violée donne le motif), puis dédoublonne.
    Retourne (lignes valides au schéma silver, lignes rejetées au schéma quarantaine)."""
    motif = F.coalesce(*[F.when(condition, F.lit(reason)) for reason, condition in rules])
    flagged = df.withColumn("_motif", motif).persist(StorageLevel.MEMORY_AND_DISK)
    passed = flagged.where(F.col("_motif").isNull())
    business = [name for name, _ in SILVER_TABLES[table][0]]
    quarantine_key = key or business

    if key is None:
        # Pas de clé métier (géolocalisation) : seuls les doublons exacts sont retirés.
        valid = passed.dropDuplicates(business)
        conflicts = None
    else:
        window = Window.partitionBy(*key).orderBy(F.col("origine"), F.col("_raw"))
        ranked = (passed.withColumn("_rn", F.row_number().over(window))
                  .withColumn("_first", F.first("_raw").over(window)))
        valid = ranked.where(F.col("_rn") == 1)
        conflicts = (ranked.where((F.col("_rn") > 1) & (F.col("_raw") != F.col("_first")))
                     .withColumn("_motif", F.lit("doublon de clé")))

    rejected = to_quarantine(flagged.where(F.col("_motif").isNotNull()), table, quarantine_key, run_date)
    if conflicts is not None:
        rejected = rejected.unionByName(to_quarantine(conflicts, table, quarantine_key, run_date))
    silver = valid.select(*business, "origine", "_ingest_date", F.current_timestamp().alias("_processed_at"))
    return silver, rejected


# --------------------------------------------------------------------------- transformations par table

def transform_customers(raw: DataFrame, salt: str, run_date: str):
    customer_hash = pseudonymize("customer_id", salt)
    unique_hash = pseudonymize("customer_unique_id", salt)
    df = prepare(raw, "olist_customers", {
        "customer_id_hash": customer_hash,
        "customer_unique_id_hash": unique_hash,
        "zip_code_prefix": zip_prefix("customer_zip_code_prefix"),
        "city": norm_text("customer_city"),
        "state": F.upper(nullify("customer_state")),
    }, hidden={"customer_id": customer_hash, "customer_unique_id": unique_hash})
    rules = [
        ("identifiant client manquant", F.col("customer_id_hash").isNull()),
        ("état inconnu", F.col("state").isNull() | ~F.col("state").isin(*BRAZIL_STATES)),
    ]
    return split(df, rules, ["customer_id_hash"], "customers", run_date)


def transform_sellers(raw: DataFrame, run_date: str):
    df = prepare(raw, "olist_sellers", {
        "seller_id": norm_code("seller_id"),
        "zip_code_prefix": zip_prefix("seller_zip_code_prefix"),
        "city": norm_text("seller_city"),
        "state": F.upper(nullify("seller_state")),
    })
    rules = [
        ("identifiant vendeur manquant", F.col("seller_id").isNull()),
        ("état inconnu", F.col("state").isNull() | ~F.col("state").isin(*BRAZIL_STATES)),
    ]
    return split(df, rules, ["seller_id"], "sellers", run_date)


PRODUCT_NUMBERS = {
    "name_length": "product_name_lenght",
    "description_length": "product_description_lenght",
    "photos_qty": "product_photos_qty",
    "weight_g": "product_weight_g",
    "length_cm": "product_length_cm",
    "height_cm": "product_height_cm",
    "width_cm": "product_width_cm",
}


def transform_products(raw: DataFrame, translation: DataFrame, run_date: str):
    english = translation.select(
        norm_code("product_category_name").alias("_cat_pt"),
        norm_code("product_category_name_english").alias("_cat_en"),
    ).dropDuplicates(["_cat_pt"])
    with_translation = raw.join(english, norm_code("product_category_name") == F.col("_cat_pt"), "left")
    typed = {"product_id": norm_code("product_id"), "category_pt": norm_code("product_category_name"),
             "category": F.coalesce(F.col("_cat_en"), norm_code("product_category_name"), F.lit(UNKNOWN_CATEGORY))}
    typed.update({name: to_int(source) for name, source in PRODUCT_NUMBERS.items()})
    df = prepare(with_translation, "olist_products", typed)
    invalid_number = F.lit(False)
    for name, source in PRODUCT_NUMBERS.items():
        invalid_number = invalid_number | unreadable(source, name) | (F.col(name) < 0)
    rules = [
        ("identifiant produit manquant", F.col("product_id").isNull()),
        ("mesure produit invalide", invalid_number),
    ]
    return split(df, rules, ["product_id"], "products", run_date)


def transform_geolocation(raw: DataFrame, run_date: str):
    df = prepare(raw, "olist_geolocation", {
        "zip_code_prefix": zip_prefix("geolocation_zip_code_prefix"),
        "lat": nullify("geolocation_lat").cast("double"),
        "lng": nullify("geolocation_lng").cast("double"),
        "city": norm_text("geolocation_city"),
        "state": F.upper(nullify("geolocation_state")),
    })
    inside_brazil = F.col("lat").between(-34.0, 5.5) & F.col("lng").between(-74.0, -34.0)
    rules = [
        ("code postal manquant", F.col("zip_code_prefix").isNull()),
        ("coordonnées hors du Brésil", F.col("lat").isNull() | F.col("lng").isNull() | ~inside_brazil),
        ("état inconnu", F.col("state").isNull() | ~F.col("state").isin(*BRAZIL_STATES)),
    ]
    return split(df, rules, None, "geolocation", run_date)


ORDER_DATES = {
    "approved_ts": "order_approved_at",
    "delivered_carrier_ts": "order_delivered_carrier_date",
    "delivered_customer_ts": "order_delivered_customer_date",
}


def transform_orders(raw: DataFrame, customers: DataFrame, salt: str, run_date: str):
    customer_hash = pseudonymize("customer_id", salt)
    typed = {
        "order_id": norm_code("order_id"),
        "customer_id_hash": customer_hash,
        "order_status": norm_code("order_status"),
        "purchase_ts": to_ts("order_purchase_timestamp"),
        "estimated_delivery_date": F.to_date(to_ts("order_estimated_delivery_date")),
    }
    typed.update({name: to_ts(source) for name, source in ORDER_DATES.items()})
    df = prepare(raw, "olist_orders", typed, hidden={"customer_id": customer_hash})
    df = flag_unknown_reference(df, "customer_id_hash", customers, "customer_id_hash", "_customer_ok")
    unreadable_date = unreadable("order_estimated_delivery_date", "estimated_delivery_date")
    for name, source in ORDER_DATES.items():
        unreadable_date = unreadable_date | unreadable(source, name)
    rules = [
        ("identifiant de commande manquant", F.col("order_id").isNull()),
        ("identifiant client manquant", F.col("customer_id_hash").isNull()),
        ("date d'achat invalide", F.col("purchase_ts").isNull()),
        ("statut inconnu", F.col("order_status").isNull() | ~F.col("order_status").isin(*ORDER_STATUSES)),
        ("date invalide", unreadable_date),
        ("livraison avant l'achat", F.col("delivered_customer_ts") < F.col("purchase_ts")),
        ("client inconnu", is_unknown("customer_id_hash", "_customer_ok")),
    ]
    return split(df, rules, ["order_id"], "orders", run_date)


def transform_order_items(raw: DataFrame, orders: DataFrame, products: DataFrame, sellers: DataFrame,
                          run_date: str):
    df = prepare(raw, "olist_order_items", {
        "order_id": norm_code("order_id"),
        "order_item_id": to_int("order_item_id"),
        "product_id": norm_code("product_id"),
        "seller_id": norm_code("seller_id"),
        "shipping_limit_ts": to_ts("shipping_limit_date"),
        "price": to_money("price"),
        "freight_value": to_money("freight_value"),
    })
    df = flag_unknown_reference(df, "order_id", orders, "order_id", "_order_ok")
    df = flag_unknown_reference(df, "product_id", products, "product_id", "_product_ok")
    df = flag_unknown_reference(df, "seller_id", sellers, "seller_id", "_seller_ok")
    rules = [
        ("identifiant manquant", F.col("order_id").isNull() | F.col("product_id").isNull()
         | F.col("seller_id").isNull()),
        ("numéro d'article invalide", F.col("order_item_id").isNull() | (F.col("order_item_id") < 1)),
        ("prix invalide", F.col("price").isNull() | (F.col("price") <= 0)),
        ("frais de port invalides", F.col("freight_value").isNull() | (F.col("freight_value") < 0)),
        ("date invalide", unreadable("shipping_limit_date", "shipping_limit_ts")),
        ("commande inconnue", is_unknown("order_id", "_order_ok")),
        ("produit inconnu", is_unknown("product_id", "_product_ok")),
        ("vendeur inconnu", is_unknown("seller_id", "_seller_ok")),
    ]
    return split(df, rules, ["order_id", "order_item_id"], "order_items", run_date)


def transform_order_payments(raw: DataFrame, orders: DataFrame, run_date: str):
    df = prepare(raw, "olist_order_payments", {
        "order_id": norm_code("order_id"),
        "payment_sequential": to_int("payment_sequential"),
        "payment_type": norm_code("payment_type"),
        "payment_installments": to_int("payment_installments"),
        "payment_value": to_money("payment_value"),
    })
    df = flag_unknown_reference(df, "order_id", orders, "order_id", "_order_ok")
    rules = [
        ("identifiant de commande manquant", F.col("order_id").isNull()),
        ("numéro de paiement invalide", F.col("payment_sequential").isNull() | (F.col("payment_sequential") < 1)),
        ("type de paiement inconnu", F.col("payment_type").isNull() | ~F.col("payment_type").isin(*PAYMENT_TYPES)),
        ("nombre d'échéances invalide", F.col("payment_installments").isNull()
         | (F.col("payment_installments") < 1)),
        ("montant invalide", F.col("payment_value").isNull() | (F.col("payment_value") < 0)),
        ("commande inconnue", is_unknown("order_id", "_order_ok")),
    ]
    return split(df, rules, ["order_id", "payment_sequential"], "order_payments", run_date)


def transform_order_reviews(raw: DataFrame, orders: DataFrame, run_date: str):
    def comment(column: str) -> Column:
        return F.regexp_replace(nullify(column), r"[\r\n]+", " ")

    df = prepare(raw, "olist_order_reviews", {
        "review_id": norm_code("review_id"),
        "order_id": norm_code("order_id"),
        "review_score": to_int("review_score"),
        "review_comment_title": comment("review_comment_title"),
        "review_comment_message": comment("review_comment_message"),
        "review_creation_ts": to_ts("review_creation_date"),
        "review_answer_ts": to_ts("review_answer_timestamp"),
    })
    df = flag_unknown_reference(df, "order_id", orders, "order_id", "_order_ok")
    rules = [
        ("identifiant manquant", F.col("review_id").isNull() | F.col("order_id").isNull()),
        ("note invalide", F.col("review_score").isNull() | ~F.col("review_score").between(1, 5)),
        ("date d'avis invalide", F.col("review_creation_ts").isNull()
         | unreadable("review_answer_timestamp", "review_answer_ts")),
        ("commande inconnue", is_unknown("order_id", "_order_ok")),
    ]
    # Un même review_id peut concerner plusieurs commandes dans Olist : la clé est le couple.
    return split(df, rules, ["review_id", "order_id"], "order_reviews", run_date)


# --------------------------------------------------------------------------- lecture et écriture

def read_bronze(spark: SparkSession, spec: str, run_date: str, catalog: str = CATALOG) -> DataFrame:
    """Dernière partition bronze (<= date d'exécution) de chaque source disponible, réunies."""
    _, raw_cols = OLIST_TABLES[spec]
    frames = []
    for source, tables in SOURCES.items():
        if spec not in tables:
            continue
        full_name = f"{catalog}.bronze.{tables[spec]}"
        if not spark.catalog.tableExists(full_name):
            continue
        table = spark.table(full_name).where(F.col("_ingest_date") <= F.lit(run_date).cast("date"))
        latest = table.agg(F.max("_ingest_date")).first()[0]
        if latest is None:
            continue
        frames.append(table.where(F.col("_ingest_date") == latest).select(
            *raw_cols,
            F.coalesce(F.col("origine"), F.lit(ORIGINES[source])).alias("origine"),
            "_ingest_date"))
    if not frames:
        raise RuntimeError(f"aucune donnée bronze pour {spec} à la date {run_date}")
    result = frames[0]
    for frame in frames[1:]:
        result = result.unionByName(frame)
    return result


def write_silver(spark: SparkSession, table: str, df: DataFrame, catalog: str = CATALOG) -> DataFrame:
    full_name = f"{catalog}.silver.{table}"
    spark.sql(silver_ddl(table, catalog))
    df.writeTo(full_name).overwrite(F.lit(True))
    return spark.table(full_name)


def load_salt() -> str:
    salt = os.environ.get("PSEUDONYMIZATION_SALT", "")
    if len(salt) < 16 or salt.startswith("change_me"):
        raise SystemExit("PSEUDONYMIZATION_SALT absent ou trop faible (16 caractères minimum) : "
                         "le définir dans .env et le transmettre au conteneur Spark")
    return salt


def run(spark: SparkSession, run_date: str, salt: str, catalog: str = CATALOG) -> None:
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {catalog}.silver")
    quarantine = f"{catalog}.silver.quarantaine"
    spark.sql(silver_ddl("quarantaine", catalog))
    spark.sql(f"DELETE FROM {quarantine} WHERE _run_date = DATE '{run_date}'")

    def save(table: str, result) -> DataFrame:
        valid, rejected = result
        written = write_silver(spark, table, valid, catalog)
        rejected.writeTo(quarantine).append()
        spark.catalog.clearCache()
        kept = written.count()
        refused = spark.table(quarantine).where(
            (F.col("_run_date") == F.lit(run_date).cast("date")) & (F.col("source_table") == table)).count()
        print(f"[silver] {catalog}.silver.{table} : {kept:,} lignes, {refused:,} en quarantaine", flush=True)
        return written

    bronze = lambda spec: read_bronze(spark, spec, run_date, catalog)  # noqa: E731
    customers = save("customers", transform_customers(bronze("olist_customers"), salt, run_date))
    sellers = save("sellers", transform_sellers(bronze("olist_sellers"), run_date))
    products = save("products", transform_products(bronze("olist_products"),
                                                   bronze("product_category_translation"), run_date))
    save("geolocation", transform_geolocation(bronze("olist_geolocation"), run_date))
    orders = save("orders", transform_orders(bronze("olist_orders"), customers, salt, run_date))
    save("order_items", transform_order_items(bronze("olist_order_items"), orders, products, sellers, run_date))
    save("order_payments", transform_order_payments(bronze("olist_order_payments"), orders, run_date))
    save("order_reviews", transform_order_reviews(bronze("olist_order_reviews"), orders, run_date))

    print("[silver] motifs de quarantaine :", flush=True)
    (spark.table(quarantine).where(F.col("_run_date") == F.lit(run_date).cast("date"))
     .groupBy("source_table", "origine", "motif").count().orderBy("source_table", F.desc("count"))
     .show(50, truncate=False))


def main() -> None:
    parser = argparse.ArgumentParser(description="Zone bronze -> zone silver (nettoyage, typage, quarantaine)")
    parser.add_argument("--date", default=dt.date.today().isoformat(), help="date d'exécution AAAA-MM-JJ")
    args = parser.parse_args()
    dt.date.fromisoformat(args.date)
    salt = load_salt()

    spark = SparkSession.builder.appName(f"bronze-to-silver-{args.date}").getOrCreate()
    spark.conf.set("spark.sql.session.timeZone", "UTC")  # horodatages Olist conservés tels quels
    spark.conf.set("spark.sql.ansi.enabled", "false")  # valeur illisible -> NULL, puis quarantaine
    try:
        run(spark, args.date, salt)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
