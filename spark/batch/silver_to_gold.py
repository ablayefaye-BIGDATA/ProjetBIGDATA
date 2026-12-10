"""Traitement batch, étape 4 (suite) : zone silver -> zone gold (schéma en étoile et indicateurs).

Schéma en étoile (lakehouse.gold) :
  - fait_ventes          : une ligne par article commandé (grain le plus fin d'Olist), mesures
                           prix, frais de port, montant, délai de livraison, retard, note d'avis ;
  - dim_temps            : une ligne par heure (clé AAAAMMJJHH), du premier au dernier achat ;
  - dim_produit          : produit et catégorie (nom anglais, identique au flux Kafka) ;
  - dim_geographie       : État brésilien et grande région — la fiche de cadrage interdit de
                           propager en gold le code postal et la ville des clients ;
  - dim_vendeur          : vendeur et État du vendeur.
Aucun identifiant client, même pseudonymisé, n'est propagé en gold.

Indicateurs batch (fiche de cadrage, n° 6 à 9), sur l'historique complet (réel + synthétique) :
  - ind_ca_mensuel_categorie, ind_top_categories_etat, ind_panier_moyen, ind_delai_livraison.

Références historiques des indicateurs croisés (n° 4 et 5), sur les seules lignes origine = 'reel' :
  - ref_indice_horaire   : indice du CA par jour de semaine et heure (1 = heure moyenne) ;
  - ref_part_categorie   : part de chaque catégorie dans les commandes et dans le CA.

Restitution (cartes batch du tableau de bord, format MongoDB datapulse.indicateurs) :
  - serving_indicateurs_batch : ca_par_categorie (20 lignes) et commandes_par_heure (24 lignes).

Une vente compte dans les indicateurs si la commande n'est ni annulée ni indisponible.
Chaque exécution remplace toutes les tables gold (un nouvel instantané Iceberg par table,
les précédents restent lisibles par time travel).

Lancement :
    docker exec spark-master /opt/spark/bin/spark-submit \
      --master spark://spark-master:7077 --driver-memory 512m --executor-memory 1g \
      --total-executor-cores 1 /opt/spark-apps/batch/silver_to_gold.py
"""

from __future__ import annotations

import argparse

from pyspark import StorageLevel
from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from olist_to_bronze import CATALOG

MONEY = "decimal(12,2)"
TOTAL_MONEY = "decimal(18,2)"
NOT_SOLD_STATUSES = ("canceled", "unavailable")
TOP_N = 10

# État (UF) -> (nom, grande région IBGE).
BRAZIL_STATES = {
    "AC": ("Acre", "Norte"), "AL": ("Alagoas", "Nordeste"), "AM": ("Amazonas", "Norte"),
    "AP": ("Amapá", "Norte"), "BA": ("Bahia", "Nordeste"), "CE": ("Ceará", "Nordeste"),
    "DF": ("Distrito Federal", "Centro-Oeste"), "ES": ("Espírito Santo", "Sudeste"),
    "GO": ("Goiás", "Centro-Oeste"), "MA": ("Maranhão", "Nordeste"), "MG": ("Minas Gerais", "Sudeste"),
    "MS": ("Mato Grosso do Sul", "Centro-Oeste"), "MT": ("Mato Grosso", "Centro-Oeste"),
    "PA": ("Pará", "Norte"), "PB": ("Paraíba", "Nordeste"), "PE": ("Pernambuco", "Nordeste"),
    "PI": ("Piauí", "Nordeste"), "PR": ("Paraná", "Sul"), "RJ": ("Rio de Janeiro", "Sudeste"),
    "RN": ("Rio Grande do Norte", "Nordeste"), "RO": ("Rondônia", "Norte"), "RR": ("Roraima", "Norte"),
    "RS": ("Rio Grande do Sul", "Sul"), "SC": ("Santa Catarina", "Sul"), "SE": ("Sergipe", "Nordeste"),
    "SP": ("São Paulo", "Sudeste"), "TO": ("Tocantins", "Norte"),
}
MONTH_NAMES = ["janvier", "février", "mars", "avril", "mai", "juin", "juillet", "août", "septembre",
               "octobre", "novembre", "décembre"]
DAY_NAMES = ["lundi", "mardi", "mercredi", "jeudi", "vendredi", "samedi", "dimanche"]

# Schéma des tables gold : colonnes, partitionnement caché Iceberg (ou None).
GOLD_TABLES = {
    "dim_temps": ([("temps_key", "INT"), ("date", "DATE"), ("annee", "INT"), ("trimestre", "INT"),
                   ("mois", "INT"), ("nom_mois", "STRING"), ("annee_mois", "STRING"), ("jour", "INT"),
                   ("jour_semaine", "INT"), ("nom_jour", "STRING"), ("est_weekend", "BOOLEAN"),
                   ("heure", "INT")], None),
    "dim_geographie": ([("etat_key", "STRING"), ("nom_etat", "STRING"), ("region", "STRING")], None),
    "dim_produit": ([("produit_key", "STRING"), ("categorie", "STRING"), ("categorie_pt", "STRING"),
                     ("poids_g", "INT"), ("longueur_cm", "INT"), ("hauteur_cm", "INT"), ("largeur_cm", "INT"),
                     ("nb_photos", "INT")], None),
    "dim_vendeur": ([("vendeur_key", "STRING"), ("etat_vendeur", "STRING"), ("region_vendeur", "STRING")], None),
    "fait_ventes": ([("order_id", "STRING"), ("order_item_id", "INT"), ("temps_key", "INT"),
                     ("purchase_ts", "TIMESTAMP"), ("produit_key", "STRING"), ("vendeur_key", "STRING"),
                     ("etat_client", "STRING"), ("statut_commande", "STRING"), ("est_vendue", "BOOLEAN"),
                     ("prix", "DECIMAL(12,2)"), ("frais_port", "DECIMAL(12,2)"), ("montant", "DECIMAL(12,2)"),
                     ("nb_articles_commande", "INT"), ("delai_livraison_jours", "DOUBLE"),
                     ("en_retard", "BOOLEAN"), ("note_avis", "DOUBLE"), ("type_paiement", "STRING"),
                     ("nb_echeances", "INT"), ("origine", "STRING")], "months(purchase_ts)"),
    "ind_ca_mensuel_categorie": ([("annee_mois", "STRING"), ("categorie", "STRING"),
                                  ("ca", "DECIMAL(18,2)"), ("nb_commandes", "BIGINT"),
                                  ("nb_articles", "BIGINT")], None),
    "ind_top_categories_etat": ([("etat", "STRING"), ("nom_etat", "STRING"), ("rang", "INT"),
                                 ("categorie", "STRING"), ("ca", "DECIMAL(18,2)"), ("nb_commandes", "BIGINT")], None),
    "ind_panier_moyen": ([("annee_mois", "STRING"), ("nb_commandes", "BIGINT"), ("ca", "DECIMAL(18,2)"),
                          ("panier_moyen", "DECIMAL(12,2)")], None),
    "ind_delai_livraison": ([("annee_mois", "STRING"), ("etat", "STRING"), ("nb_commandes_livrees", "BIGINT"),
                             ("delai_moyen_jours", "DOUBLE"), ("delai_median_jours", "DOUBLE"),
                             ("taux_retard", "DOUBLE")], None),
    "ref_indice_horaire": ([("jour_semaine", "INT"), ("nom_jour", "STRING"), ("heure", "INT"),
                            ("ca", "DECIMAL(18,2)"), ("nb_commandes", "BIGINT"), ("indice_jour_heure", "DOUBLE"),
                            ("indice_heure", "DOUBLE")], None),
    "ref_part_categorie": ([("categorie", "STRING"), ("nb_commandes", "BIGINT"), ("nb_articles", "BIGINT"),
                            ("ca", "DECIMAL(18,2)"), ("part_commandes", "DOUBLE"), ("part_ca", "DOUBLE")], None),
    # Cartes batch du tableau de bord, déjà au format des documents MongoDB datapulse.indicateurs
    # (contrat serving de GRADING.md) : le chargeur copie les lignes telles quelles.
    "serving_indicateurs_batch": ([("indicateur_id", "STRING"), ("nom", "STRING"), ("valeur", "DOUBLE"),
                                   ("unite", "STRING"), ("type", "STRING"), ("categorie", "STRING"),
                                   ("category", "STRING"), ("periode", "STRING"), ("rang", "INT"),
                                   ("window_end", "STRING"), ("updated_at", "STRING"), ("source", "STRING"),
                                   ("origine", "STRING")], None),
}
META_COLUMNS = [("_processed_at", "TIMESTAMP")]
SERVING_TOP_CATEGORIES = 20
ISO_UTC = "yyyy-MM-dd'T'HH:mm:ss'Z'"  # même forme que les documents du streaming (chaîne ISO UTC)


def gold_ddl(table: str, catalog: str = CATALOG) -> str:
    """DDL Iceberg d'une table gold (même contenu que sql/ddl/03_gold.sql)."""
    columns, partition = GOLD_TABLES[table]
    cols = ",\n  ".join(f"{name} {kind}" for name, kind in columns + META_COLUMNS)
    partition_clause = f"PARTITIONED BY ({partition})\n" if partition else ""
    return (f"CREATE TABLE IF NOT EXISTS {catalog}.gold.{table} (\n  {cols}\n)\n"
            f"USING iceberg\n{partition_clause}"
            "TBLPROPERTIES ('format-version'='2', 'write.format.default'='parquet')")


def conform(df: DataFrame, table: str) -> DataFrame:
    """Colonnes dans l'ordre et au type de la table gold, + horodatage de traitement."""
    columns, _ = GOLD_TABLES[table]
    return df.select(*[F.col(name).cast(kind.lower()).alias(name) for name, kind in columns],
                     F.current_timestamp().alias("_processed_at"))


def monday_first(ts_column: str) -> F.Column:
    """Jour de semaine 1 = lundi ... 7 = dimanche (Spark : 1 = dimanche)."""
    return ((F.dayofweek(F.col(ts_column)) + 5) % 7) + 1


def name_of(index: F.Column, names: list) -> F.Column:
    return F.element_at(F.array(*[F.lit(n) for n in names]), index)


# --------------------------------------------------------------------------- dimensions

def build_dim_temps(orders: DataFrame) -> DataFrame:
    """Une ligne par heure entre le premier et le dernier jour d'achat."""
    bounds = orders.agg(F.min("purchase_ts").alias("lo"), F.max("purchase_ts").alias("hi"))
    hours = bounds.select(F.explode(F.sequence(
        F.date_trunc("day", "lo"), F.date_trunc("hour", "hi"), F.expr("INTERVAL 1 HOUR"))).alias("ts"))
    df = hours.select(
        F.date_format("ts", "yyyyMMddHH").cast("int").alias("temps_key"),
        F.to_date("ts").alias("date"),
        F.year("ts").alias("annee"),
        F.quarter("ts").alias("trimestre"),
        F.month("ts").alias("mois"),
        name_of(F.month("ts"), MONTH_NAMES).alias("nom_mois"),
        F.date_format("ts", "yyyy-MM").alias("annee_mois"),
        F.dayofmonth("ts").alias("jour"),
        monday_first("ts").alias("jour_semaine"),
        F.hour("ts").alias("heure"),
    )
    df = df.withColumn("nom_jour", name_of(F.col("jour_semaine"), DAY_NAMES))
    df = df.withColumn("est_weekend", F.col("jour_semaine") >= 6)
    return conform(df, "dim_temps")


def build_dim_geographie(spark: SparkSession) -> DataFrame:
    rows = [(uf, name, region) for uf, (name, region) in sorted(BRAZIL_STATES.items())]
    df = spark.createDataFrame(rows, "etat_key string, nom_etat string, region string")
    return conform(df, "dim_geographie")


def build_dim_produit(products: DataFrame) -> DataFrame:
    df = products.select(
        F.col("product_id").alias("produit_key"),
        F.col("category").alias("categorie"),
        F.col("category_pt").alias("categorie_pt"),
        F.col("weight_g").alias("poids_g"),
        F.col("length_cm").alias("longueur_cm"),
        F.col("height_cm").alias("hauteur_cm"),
        F.col("width_cm").alias("largeur_cm"),
        F.col("photos_qty").alias("nb_photos"),
    )
    return conform(df, "dim_produit")


def region_of(state_column: str) -> F.Column:
    mapping = F.create_map(*[F.lit(x) for uf, (_, region) in sorted(BRAZIL_STATES.items()) for x in (uf, region)])
    return mapping[F.col(state_column)]


def build_dim_vendeur(sellers: DataFrame) -> DataFrame:
    df = sellers.select(F.col("seller_id").alias("vendeur_key"), F.col("state").alias("etat_vendeur"))
    return conform(df.withColumn("region_vendeur", region_of("etat_vendeur")), "dim_vendeur")


# --------------------------------------------------------------------------- table de faits

def build_fait_ventes(orders: DataFrame, items: DataFrame, payments: DataFrame, reviews: DataFrame,
                      customers: DataFrame) -> DataFrame:
    # Paiement principal de la commande : le plus gros montant.
    main_payment = Window.partitionBy("order_id").orderBy(F.desc("payment_value"), "payment_sequential")
    payment = (payments.withColumn("_rn", F.row_number().over(main_payment)).where(F.col("_rn") == 1)
               .select("order_id", F.col("payment_type").alias("type_paiement"),
                       F.col("payment_installments").alias("nb_echeances")))
    review = reviews.groupBy("order_id").agg(F.avg("review_score").alias("note_avis"))
    item_count = items.groupBy("order_id").agg(F.count(F.lit(1)).alias("nb_articles_commande"))
    customer_state = customers.select("customer_id_hash", F.col("state").alias("etat_client"))

    order = (orders.join(customer_state, "customer_id_hash", "left")
             .join(payment, "order_id", "left")
             .join(review, "order_id", "left")
             .select(
                 "order_id", "purchase_ts", "etat_client", "type_paiement", "nb_echeances", "note_avis", "origine",
                 F.col("order_status").alias("statut_commande"),
                 (~F.col("order_status").isin(*NOT_SOLD_STATUSES)).alias("est_vendue"),
                 F.round((F.unix_timestamp("delivered_customer_ts") - F.unix_timestamp("purchase_ts")) / 86400.0, 2)
                 .alias("delai_livraison_jours"),
                 F.when(F.col("delivered_customer_ts").isNull(), F.lit(None))
                 .otherwise(F.to_date("delivered_customer_ts") > F.col("estimated_delivery_date")).alias("en_retard"),
             ))
    item_columns = items.select("order_id", "order_item_id", "product_id", "seller_id", "price", "freight_value")
    fact = (item_columns.join(order, "order_id").join(item_count, "order_id")
            .select(
                "order_id", "order_item_id", "purchase_ts", "etat_client", "statut_commande", "est_vendue",
                "nb_articles_commande", "delai_livraison_jours", "en_retard", "note_avis", "type_paiement",
                "nb_echeances", "origine",
                F.date_format("purchase_ts", "yyyyMMddHH").cast("int").alias("temps_key"),
                F.col("product_id").alias("produit_key"),
                F.col("seller_id").alias("vendeur_key"),
                F.col("price").alias("prix"),
                F.col("freight_value").alias("frais_port"),
                (F.col("price") + F.col("freight_value")).cast(MONEY).alias("montant"),
            ))
    return conform(fact, "fait_ventes")


# --------------------------------------------------------------------------- indicateurs batch (n° 6 à 9)

def _sold_with_category(fact: DataFrame, dim_produit: DataFrame) -> DataFrame:
    return (fact.where(F.col("est_vendue"))
            .join(dim_produit.select("produit_key", "categorie"), "produit_key", "left")
            .withColumn("categorie", F.coalesce(F.col("categorie"), F.lit("unknown")))
            .withColumn("annee_mois", F.date_format("purchase_ts", "yyyy-MM")))


def ind_ca_mensuel_categorie(fact: DataFrame, dim_produit: DataFrame) -> DataFrame:
    df = (_sold_with_category(fact, dim_produit).groupBy("annee_mois", "categorie")
          .agg(F.sum("montant").cast(TOTAL_MONEY).alias("ca"),
               F.countDistinct("order_id").alias("nb_commandes"),
               F.count(F.lit(1)).alias("nb_articles")))
    return conform(df, "ind_ca_mensuel_categorie")


def ind_top_categories_etat(fact: DataFrame, dim_produit: DataFrame, dim_geographie: DataFrame) -> DataFrame:
    by_state = (_sold_with_category(fact, dim_produit).where(F.col("etat_client").isNotNull())
                .groupBy(F.col("etat_client").alias("etat"), "categorie")
                .agg(F.sum("montant").cast(TOTAL_MONEY).alias("ca"),
                     F.countDistinct("order_id").alias("nb_commandes")))
    ranking = Window.partitionBy("etat").orderBy(F.desc("ca"), "categorie")
    df = (by_state.withColumn("rang", F.row_number().over(ranking)).where(F.col("rang") <= TOP_N)
          .join(dim_geographie.select(F.col("etat_key").alias("etat"), "nom_etat"), "etat", "left"))
    return conform(df, "ind_top_categories_etat")


def _orders_of(fact: DataFrame) -> DataFrame:
    """Une ligne par commande (les mesures de commande sont répétées sur chaque article)."""
    return fact.groupBy("order_id").agg(
        F.first("purchase_ts").alias("purchase_ts"),
        F.first("etat_client").alias("etat"),
        F.first("est_vendue").alias("est_vendue"),
        F.first("delai_livraison_jours").alias("delai_livraison_jours"),
        F.first("en_retard").alias("en_retard"),
        F.first("origine").alias("origine"),
        F.sum("montant").alias("montant_commande"),
    ).withColumn("annee_mois", F.date_format("purchase_ts", "yyyy-MM"))


def ind_panier_moyen(fact: DataFrame) -> DataFrame:
    df = (_orders_of(fact).where(F.col("est_vendue")).groupBy("annee_mois")
          .agg(F.count(F.lit(1)).alias("nb_commandes"), F.sum("montant_commande").cast(TOTAL_MONEY).alias("ca"))
          .withColumn("panier_moyen", (F.col("ca") / F.col("nb_commandes")).cast(MONEY)))
    return conform(df, "ind_panier_moyen")


def ind_delai_livraison(fact: DataFrame) -> DataFrame:
    delivered = _orders_of(fact).where(F.col("delai_livraison_jours").isNotNull() & F.col("etat").isNotNull())
    df = (delivered.groupBy("annee_mois", "etat")
          .agg(F.count(F.lit(1)).alias("nb_commandes_livrees"),
               F.round(F.avg("delai_livraison_jours"), 2).alias("delai_moyen_jours"),
               F.expr("percentile_approx(delai_livraison_jours, 0.5)").alias("delai_median_jours"),
               F.round(F.avg(F.col("en_retard").cast("double")), 4).alias("taux_retard")))
    return conform(df, "ind_delai_livraison")


# --------------------------------------------------------------------------- références des indicateurs croisés (n° 4 et 5)

def ref_indice_horaire(fact: DataFrame) -> DataFrame:
    """Indice = CA du créneau / CA moyen d'un créneau, sur l'historique réel uniquement.
    indice_jour_heure : 168 créneaux (jour x heure) ; indice_heure : 24 créneaux (toutes journées).
    Un indice de 1,30 signifie 30 % de CA de plus qu'une heure moyenne."""
    real = _orders_of(fact).where((F.col("origine") == "reel") & F.col("est_vendue"))
    slots = (real.groupBy(monday_first("purchase_ts").alias("jour_semaine"), F.hour("purchase_ts").alias("heure"))
             .agg(F.sum("montant_commande").alias("ca"), F.count(F.lit(1)).alias("nb_commandes")))
    total = F.sum("ca").over(Window.partitionBy())
    per_hour = F.sum("ca").over(Window.partitionBy("heure"))
    df = (slots
          .withColumn("indice_jour_heure", F.round(F.col("ca") / (total / 168.0), 4))
          .withColumn("indice_heure", F.round(per_hour / (total / 24.0), 4))
          .withColumn("nom_jour", name_of(F.col("jour_semaine"), DAY_NAMES)))
    return conform(df, "ref_indice_horaire")


def ref_part_categorie(fact: DataFrame, dim_produit: DataFrame) -> DataFrame:
    """Part historique (réelle) de chaque catégorie dans les commandes et dans le CA."""
    real = _sold_with_category(fact, dim_produit).where(F.col("origine") == "reel")
    by_category = real.groupBy("categorie").agg(
        F.countDistinct("order_id").alias("nb_commandes"),
        F.count(F.lit(1)).alias("nb_articles"),
        F.sum("montant").cast(TOTAL_MONEY).alias("ca"))
    everything = Window.partitionBy()
    df = (by_category
          .withColumn("part_commandes", F.round(F.col("nb_commandes") / F.sum("nb_commandes").over(everything), 6))
          .withColumn("part_ca", F.round(F.col("ca") / F.sum("ca").over(everything), 6)))
    return conform(df, "ref_part_categorie")


# --------------------------------------------------------------------------- restitution des cartes batch

def serving_indicateurs_batch(fact: DataFrame, dim_produit: DataFrame) -> DataFrame:
    """Documents des 2 cartes batch du tableau de bord (contrat serving de GRADING.md) :
      - ca_par_categorie    : 20 lignes, CA historique des 20 premières catégories (tri par valeur) ;
      - commandes_par_heure : 24 lignes, nombre de commandes passées à chaque heure de la journée,
                              periode = « 00h » ... « 23h » (la carte trie sur periode).
    Historique complet (réel + synthétique), ventes uniquement (commandes ni annulées ni
    indisponibles). updated_at et window_end sont des chaînes ISO UTC comme celles du streaming :
    dans MongoDB, une vraie date serait toujours triée avant une chaîne, et verify.sh prendrait
    alors ces documents quotidiens pour les plus récents."""
    sold = _sold_with_category(fact, dim_produit)
    bounds = sold.agg(F.min("annee_mois").alias("debut"), F.max("annee_mois").alias("fin"),
                      F.date_format(F.max("purchase_ts"), ISO_UTC).alias("window_end"))
    by_category = sold.groupBy("categorie").agg(F.sum("montant").alias("ca"))
    top = (by_category
           .withColumn("rang", F.row_number().over(Window.orderBy(F.desc("ca"), "categorie")))
           .where(F.col("rang") <= SERVING_TOP_CATEGORIES)
           .crossJoin(bounds)
           .select(F.lit("ca_par_categorie").alias("indicateur_id"), F.lit("CA par categorie").alias("nom"),
                   F.col("ca").cast("double").alias("valeur"), F.lit("R$").alias("unite"),
                   "categorie", F.col("categorie").alias("category"),
                   F.concat_ws("/", "debut", "fin").alias("periode"), "rang", "window_end"))
    by_hour = (_orders_of(fact).where(F.col("est_vendue"))
               .groupBy(F.hour("purchase_ts").alias("heure")).agg(F.count(F.lit(1)).alias("nb_commandes")))
    hours = (by_hour.crossJoin(bounds)
             .select(F.lit("commandes_par_heure").alias("indicateur_id"), F.lit("Commandes par heure").alias("nom"),
                     F.col("nb_commandes").cast("double").alias("valeur"), F.lit("commandes").alias("unite"),
                     F.lit(None).cast("string").alias("categorie"), F.lit(None).cast("string").alias("category"),
                     F.format_string("%02dh", "heure").alias("periode"), (F.col("heure") + 1).alias("rang"),
                     "window_end"))
    df = (top.unionByName(hours)
          .withColumn("type", F.lit("batch"))
          .withColumn("updated_at", F.date_format(F.current_timestamp(), ISO_UTC))
          .withColumn("source", F.lit("lakehouse.gold.fait_ventes"))
          .withColumn("origine", F.lit("reel+synthetique")))
    return conform(df, "serving_indicateurs_batch")


# --------------------------------------------------------------------------- exécution

def write_gold(spark: SparkSession, table: str, df: DataFrame, catalog: str = CATALOG) -> DataFrame:
    full_name = f"{catalog}.gold.{table}"
    spark.sql(gold_ddl(table, catalog))
    df.writeTo(full_name).overwrite(F.lit(True))
    written = spark.table(full_name)
    print(f"[gold] {full_name} : {written.count():,} lignes", flush=True)
    return written


def run(spark: SparkSession, catalog: str = CATALOG) -> None:
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {catalog}.gold")
    silver = lambda t: spark.table(f"{catalog}.silver.{t}")  # noqa: E731

    dim_temps = write_gold(spark, "dim_temps", build_dim_temps(silver("orders")), catalog)
    dim_geographie = write_gold(spark, "dim_geographie", build_dim_geographie(spark), catalog)
    dim_produit = write_gold(spark, "dim_produit", build_dim_produit(silver("products")), catalog)
    write_gold(spark, "dim_vendeur", build_dim_vendeur(silver("sellers")), catalog)
    fact = write_gold(spark, "fait_ventes", build_fait_ventes(
        silver("orders"), silver("order_items"), silver("order_payments"), silver("order_reviews"),
        silver("customers")), catalog)

    fact = fact.persist(StorageLevel.MEMORY_AND_DISK)
    write_gold(spark, "ind_ca_mensuel_categorie", ind_ca_mensuel_categorie(fact, dim_produit), catalog)
    write_gold(spark, "ind_top_categories_etat", ind_top_categories_etat(fact, dim_produit, dim_geographie), catalog)
    write_gold(spark, "ind_panier_moyen", ind_panier_moyen(fact), catalog)
    write_gold(spark, "ind_delai_livraison", ind_delai_livraison(fact), catalog)
    write_gold(spark, "ref_indice_horaire", ref_indice_horaire(fact), catalog)
    write_gold(spark, "ref_part_categorie", ref_part_categorie(fact, dim_produit), catalog)
    write_gold(spark, "serving_indicateurs_batch", serving_indicateurs_batch(fact, dim_produit), catalog)
    fact.unpersist()

    orphans = fact.join(dim_temps, "temps_key", "left_anti").count()
    print(f"[gold] contrôle : {orphans} vente(s) sans heure dans dim_temps", flush=True)


def main() -> None:
    parser = argparse.ArgumentParser(description="Zone silver -> zone gold (schéma en étoile, indicateurs)")
    # Le gold est reconstruit en entier depuis silver : la date ne filtre rien, elle sert à tracer
    # l'exécution (nom de l'application Spark) et à appeler tous les jobs de la même façon (DAG).
    parser.add_argument("--date", help="date d'exécution AAAA-MM-JJ (traçabilité)")
    args = parser.parse_args()
    suffix = "-" + args.date if args.date else ""
    spark = SparkSession.builder.appName("silver-to-gold" + suffix).getOrCreate()
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    spark.conf.set("spark.sql.ansi.enabled", "false")
    try:
        run(spark)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
