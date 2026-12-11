"""Contrôles qualité automatiques du lakehouse (seule implémentation, utilisée par le DAG Airflow).

Le DAG datapulse_daily lance ce script deux fois :
  - --layer silver, juste après bronze_to_silver.py : porte de qualité bloquante avant le gold ;
  - --layer gold, juste après silver_to_gold.py : contrôle du schéma en étoile et des indicateurs.
(--layer all, valeur par défaut, enchaîne les deux.)

Contrôles :
  0. volume         : chaque table contrôlée contient au moins une ligne ;
  1. unicite        : aucune clé métier en double ;
  2. non_nul        : aucune valeur nulle dans les colonnes obligatoires ;
  3. bornes         : prix et montants positifs, port et paiements non négatifs, notes entre 1 et 5,
                      numéros d'article et de paiement à partir de 1 ;
  4. integrite      : chaque clé étrangère existe dans sa table de référence (commande, client,
                      produit, vendeur en silver ; dimensions de la table de faits en gold) ;
  5. fraicheur      : silver contient les données réelles ingérées à la date d'exécution, et
                      chaque table gold a été réécrite récemment (dernier instantané Iceberg) ;
  6. quarantaine    : la part des lignes rejetées reste sous un seuil.

Chaque résultat (contrôle, table, valeur mesurée, seuil, statut) est enregistré dans
lakehouse.audit.controles_qualite, partition _run_date : une relance remplace les résultats de la
même date et de la même couche. Code de sortie 1 si un contrôle échoue (dernière ligne
QUALITY_STATUS=FAILED, sinon QUALITY_STATUS=OK) : la tâche Airflow échoue, ce qui déclenche les
reprises (retries) puis l'alerte.

Lancement :
    docker exec spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 \
      --driver-memory 512m --executor-memory 1g --total-executor-cores 1 \
      /opt/spark-apps/batch/quality_checks.py --date 2026-12-07 [--layer silver|gold|all]
"""

from __future__ import annotations

import argparse
import datetime as dt
from typing import List, NamedTuple, Optional

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from olist_to_bronze import CATALOG

UNIQUE_KEYS = {
    "silver.customers": ["customer_id_hash"],
    "silver.sellers": ["seller_id"],
    "silver.products": ["product_id"],
    "silver.orders": ["order_id"],
    "silver.order_items": ["order_id", "order_item_id"],
    "silver.order_payments": ["order_id", "payment_sequential"],
    "silver.order_reviews": ["review_id", "order_id"],
    "gold.fait_ventes": ["order_id", "order_item_id"],
    "gold.dim_temps": ["temps_key"],
    "gold.dim_produit": ["produit_key"],
    "gold.dim_geographie": ["etat_key"],
    "gold.dim_vendeur": ["vendeur_key"],
    "gold.ind_ca_mensuel_categorie": ["annee_mois", "categorie"],
    "gold.ref_indice_horaire": ["jour_semaine", "heure"],
    "gold.ref_part_categorie": ["categorie"],
    "gold.serving_indicateurs_batch": ["indicateur_id", "periode", "categorie"],
}
REQUIRED_COLUMNS = {
    "silver.customers": ["customer_id_hash", "state", "origine"],
    "silver.products": ["product_id", "category", "origine"],
    "silver.orders": ["order_id", "customer_id_hash", "order_status", "purchase_ts", "origine"],
    "silver.order_items": ["order_id", "order_item_id", "product_id", "seller_id", "price", "freight_value"],
    "silver.order_payments": ["order_id", "payment_sequential", "payment_type", "payment_value"],
    "silver.order_reviews": ["review_id", "order_id", "review_score"],
    "gold.fait_ventes": ["order_id", "temps_key", "produit_key", "vendeur_key", "montant", "est_vendue", "origine"],
    "gold.ind_ca_mensuel_categorie": ["annee_mois", "categorie", "ca"],
    "gold.ref_indice_horaire": ["jour_semaine", "heure", "indice_heure"],
    "gold.ref_part_categorie": ["categorie", "part_ca"],
    "gold.serving_indicateurs_batch": ["indicateur_id", "nom", "valeur", "periode", "updated_at", "type"],
}
# (table, colonne, minimum, maximum, minimum exclu, nuls acceptés) ; None = pas de borne.
BOUNDS = [
    ("silver.order_items", "order_item_id", 1, None, False, False),
    ("silver.order_items", "price", 0, None, True, False),
    ("silver.order_items", "freight_value", 0, None, False, False),
    ("silver.order_payments", "payment_sequential", 1, None, False, False),
    ("silver.order_payments", "payment_value", 0, None, False, False),
    ("silver.order_payments", "payment_installments", 0, None, False, False),
    ("silver.order_reviews", "review_score", 1, 5, False, False),
    ("gold.fait_ventes", "prix", 0, None, True, False),
    ("gold.fait_ventes", "frais_port", 0, None, False, False),
    ("gold.fait_ventes", "montant", 0, None, True, False),
    ("gold.fait_ventes", "note_avis", 1, 5, False, True),
    ("gold.ind_panier_moyen", "panier_moyen", 0, None, True, False),
    ("gold.ref_part_categorie", "part_ca", 0, 1, False, False),
]
# (table, colonne, table de référence, colonne de référence)
REFERENCES = [
    ("silver.orders", "customer_id_hash", "silver.customers", "customer_id_hash"),
    ("silver.order_items", "order_id", "silver.orders", "order_id"),
    ("silver.order_items", "product_id", "silver.products", "product_id"),
    ("silver.order_items", "seller_id", "silver.sellers", "seller_id"),
    ("silver.order_payments", "order_id", "silver.orders", "order_id"),
    ("silver.order_reviews", "order_id", "silver.orders", "order_id"),
    ("gold.fait_ventes", "temps_key", "gold.dim_temps", "temps_key"),
    ("gold.fait_ventes", "produit_key", "gold.dim_produit", "produit_key"),
    ("gold.fait_ventes", "vendeur_key", "gold.dim_vendeur", "vendeur_key"),
    ("gold.fait_ventes", "etat_client", "gold.dim_geographie", "etat_key"),
]
SILVER_TABLES = ["silver.customers", "silver.sellers", "silver.products", "silver.geolocation",
                 "silver.orders", "silver.order_items", "silver.order_payments", "silver.order_reviews"]
LAYERS = ("silver", "gold")
FRESH_GOLD_TABLES = ["gold.fait_ventes", "gold.ind_ca_mensuel_categorie", "gold.ref_indice_horaire",
                     "gold.ref_part_categorie", "gold.serving_indicateurs_batch"]
RESULT_COLUMNS = [("controle", "STRING"), ("table_controlee", "STRING"), ("detail", "STRING"),
                  ("valeur", "DOUBLE"), ("seuil", "DOUBLE"), ("statut", "STRING"),
                  ("_run_date", "DATE"), ("_checked_at", "TIMESTAMP")]
OK, FAILED = "OK", "ECHEC"


class Result(NamedTuple):
    controle: str
    table: str
    detail: str
    valeur: float
    seuil: float
    ok: bool


# --------------------------------------------------------------------------- contrôles (fonctions pures)

def check_unique(df: DataFrame, table: str, keys: List[str]) -> Result:
    """Nombre de valeurs de clé présentes plus d'une fois (attendu : 0)."""
    duplicated = df.groupBy(*keys).count().where(F.col("count") > 1).count()
    return Result("unicite", table, "clé (" + ", ".join(keys) + ")", float(duplicated), 0.0, duplicated == 0)


def check_not_empty(df: DataFrame, table: str) -> Result:
    """Une table vide passerait tous les autres contrôles : on exige au moins une ligne."""
    rows = df.count()
    return Result("volume", table, "nombre de lignes", float(rows), 1.0, rows >= 1)


def check_not_null(df: DataFrame, table: str, columns: List[str]) -> List[Result]:
    """Nombre de valeurs nulles par colonne obligatoire (attendu : 0), en un seul passage."""
    counts = df.agg(*[F.sum(F.col(c).isNull().cast("long")).alias(c) for c in columns]).first()
    return [Result("non_nul", table, c, float(counts[c] or 0), 0.0, not counts[c]) for c in columns]


def check_references(df: DataFrame, column: str, reference: DataFrame, ref_column: str, table: str,
                     ref_table: str) -> Result:
    """Lignes dont la clé (non nulle) est absente de la table de référence (attendu : 0)."""
    keys = reference.select(F.col(ref_column).alias("_ref")).distinct()
    orphans = (df.where(F.col(column).isNotNull())
               .join(keys, F.col(column) == F.col("_ref"), "left_anti").count())
    return Result("integrite", table, "%s -> %s.%s" % (column, ref_table, ref_column), float(orphans), 0.0,
                  orphans == 0)


def check_range(df: DataFrame, table: str, column: str, low: Optional[float], high: Optional[float],
                low_excluded: bool = False, nullable: bool = False) -> Result:
    """Nombre de valeurs hors bornes (attendu : 0). Une valeur nulle compte comme invalide,
    sauf pour une colonne facultative (nullable)."""
    value = F.col(column)
    invalid = F.lit(False) if nullable else value.isNull()
    if low is not None:
        invalid = invalid | (value <= low if low_excluded else value < low)
    if high is not None:
        invalid = invalid | (value > high)
    bad = df.where(invalid).count()
    interval = "%s%s, %s]" % ("]" if low_excluded else "[", "-inf" if low is None else low,
                              "+inf" if high is None else high)
    return Result("bornes", table, "%s dans %s" % (column, interval), float(bad), 0.0, bad == 0)


def check_ingest_date(observed: Optional[dt.date], run_date: dt.date, table: str) -> Result:
    """Les données réelles de la date d'exécution ont bien été intégrées (retard en jours : 0)."""
    late = float((run_date - observed).days) if observed else float("inf")
    return Result("fraicheur", table, "dernière ingestion réelle = %s" % observed, late, 0.0, late <= 0)


def check_rewritten(committed_at: Optional[dt.datetime], now: dt.datetime, max_age_hours: float,
                    table: str) -> Result:
    """Le dernier instantané Iceberg de la table a moins de max_age_hours heures."""
    age = (now - committed_at).total_seconds() / 3600.0 if committed_at else float("inf")
    return Result("fraicheur", table, "âge du dernier instantané (h)", round(age, 2), max_age_hours,
                  age <= max_age_hours)


def check_quarantine_rate(rejected: int, kept: int, max_rate: float) -> Result:
    total = rejected + kept
    rate = rejected / float(total) if total else 0.0
    return Result("quarantaine", "silver.quarantaine", "%d rejetées / %d lignes" % (rejected, total),
                  round(rate, 6), max_rate, rate <= max_rate)


# --------------------------------------------------------------------------- exécution sur le lakehouse

def in_layers(name: str, layers) -> bool:
    return name.split(".", 1)[0] in layers


def run_checks(spark: SparkSession, run_date: dt.date, max_age_hours: float, max_quarantine_rate: float,
               catalog: str = CATALOG, layers=LAYERS) -> List[Result]:
    table = lambda name: spark.table("%s.%s" % (catalog, name))  # noqa: E731
    keep = lambda name: in_layers(name, layers)  # noqa: E731
    results = [check_not_empty(table(t), t) for t in UNIQUE_KEYS if keep(t)]
    results += [check_unique(table(t), t, keys) for t, keys in UNIQUE_KEYS.items() if keep(t)]
    for t, columns in REQUIRED_COLUMNS.items():
        if keep(t):
            results.extend(check_not_null(table(t), t, columns))
    for t, column, low, high, low_excluded, nullable in BOUNDS:
        if keep(t):
            results.append(check_range(table(t), t, column, low, high, low_excluded, nullable))
    for t, column, ref_t, ref_column in REFERENCES:
        if keep(t):
            results.append(check_references(table(t), column, table(ref_t), ref_column, t, ref_t))

    if "silver" in layers:
        observed = (table("silver.orders").where(F.col("origine") == "reel")
                    .agg(F.max("_ingest_date")).first()[0])
        results.append(check_ingest_date(observed, run_date, "silver.orders"))
        rejected = table("silver.quarantaine").where(F.col("_run_date") == F.lit(run_date)).count()
        kept = sum(table(t).count() for t in SILVER_TABLES)
        results.append(check_quarantine_rate(rejected, kept, max_quarantine_rate))
    if "gold" in layers:
        now = spark.sql("SELECT current_timestamp()").first()[0]
        for t in FRESH_GOLD_TABLES:
            committed = spark.sql("SELECT max(committed_at) FROM %s.%s.snapshots" % (catalog, t)).first()[0]
            results.append(check_rewritten(committed, now, max_age_hours, t))
    return results


def save_results(spark: SparkSession, results: List[Result], run_date: dt.date, catalog: str = CATALOG,
                 layers=LAYERS) -> None:
    """Remplace les résultats de la même date et des mêmes couches (relance idempotente) ; les
    résultats de l'autre couche, enregistrés par l'autre tâche du DAG, sont conservés."""
    full_name = "%s.audit.controles_qualite" % catalog
    columns = ",\n  ".join("%s %s" % (name, kind) for name, kind in RESULT_COLUMNS)
    spark.sql("CREATE NAMESPACE IF NOT EXISTS %s.audit" % catalog)
    spark.sql("CREATE TABLE IF NOT EXISTS %s (\n  %s\n) USING iceberg PARTITIONED BY (_run_date) "
              "TBLPROPERTIES ('format-version'='2')" % (full_name, columns))
    layer_filter = " OR ".join("table_controlee LIKE '%s.%%'" % layer for layer in layers)
    spark.sql("DELETE FROM %s WHERE _run_date = DATE '%s' AND (%s)" % (full_name, run_date.isoformat(),
                                                                        layer_filter))
    rows = [(r.controle, r.table, r.detail, float(r.valeur), float(r.seuil), OK if r.ok else FAILED)
            for r in results]
    df = spark.createDataFrame(rows, "controle string, table_controlee string, detail string, valeur double, "
                                     "seuil double, statut string")
    (df.withColumn("_run_date", F.lit(run_date)).withColumn("_checked_at", F.current_timestamp())
     .writeTo(full_name).append())


def report(results: List[Result]) -> str:
    lines = ["%-6s %-12s %-32s %-45s %12s (seuil %s)" % (OK if r.ok else FAILED, r.controle, r.table, r.detail,
                                                           r.valeur, r.seuil) for r in results]
    failed = [r for r in results if not r.ok]
    lines.append("[qualite] %d contrôle(s), %d échec(s)" % (len(results), len(failed)))
    lines.append("QUALITY_STATUS=%s" % ("FAILED" if failed else "OK"))
    return "\n".join(lines)


def main() -> None:
    parser = argparse.ArgumentParser(description="Contrôles qualité du lakehouse (unicité, nulls, fraîcheur...)")
    parser.add_argument("--date", default=dt.date.today().isoformat(), help="date d'exécution AAAA-MM-JJ")
    parser.add_argument("--max-age-hours", type=float, default=24.0,
                        help="âge maximal du dernier instantané des tables gold")
    parser.add_argument("--layer", choices=("silver", "gold", "all"), default="all",
                        help="couche contrôlée (le DAG lance silver puis gold)")
    parser.add_argument("--max-quarantine-rate", "--max-quarantine-ratio", type=float, default=0.01,
                        help="part maximale de lignes en quarantaine (0,01 = 1 %%)")
    args = parser.parse_args()
    run_date = dt.date.fromisoformat(args.date)
    if not 0 <= args.max_quarantine_rate <= 1:
        parser.error("--max-quarantine-rate doit être entre 0 et 1")
    layers = LAYERS if args.layer == "all" else (args.layer,)

    spark = SparkSession.builder.appName("quality-checks-%s-%s" % (args.layer, args.date)).getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    try:
        results = run_checks(spark, run_date, args.max_age_hours, args.max_quarantine_rate, layers=layers)
        save_results(spark, results, run_date, layers=layers)
        print(report(results), flush=True)
    finally:
        spark.stop()
    if any(not r.ok for r in results):
        raise SystemExit(1)


if __name__ == "__main__":
    main()
