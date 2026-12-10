"""Contrôles qualité bloquants de la zone silver.

Ce job est lancé par le DAG `datapulse_daily` après `bronze_to_silver.py`. Il ne
corrige rien : il vérifie les invariants attendus et sort en erreur si un
contrôle échoue, ce qui marque la tâche Airflow en échec (le run ne peut donc
pas être considéré comme réussi).

Contrôles :
  - existence des tables silver et volume non nul pour la date demandée ;
  - clés métier non nulles et uniques ;
  - valeurs numériques et notes dans les bornes attendues ;
  - intégrité référentielle commande / client / produit / vendeur ;
  - taux de quarantaine borné (paramètre `--max-quarantine-ratio`).

Lancement :
    docker exec spark-master /opt/spark/bin/spark-submit \
      --master spark://spark-master:7077 --executor-memory 1g --total-executor-cores 1 \
      /opt/spark-apps/batch/quality_controls.py --date 2026-12-07
"""

from __future__ import annotations

import argparse
import datetime as dt
import sys
from dataclasses import dataclass

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F


@dataclass(frozen=True)
class TableSpec:
    table: str
    key: tuple[str, ...]
    required: tuple[str, ...] = ()
    positive: tuple[str, ...] = ()
    non_negative: tuple[str, ...] = ()
    range_checks: tuple[tuple[str, int, int], ...] = ()


SPECS = (
    TableSpec(
        "customers",
        ("customer_id_hash",),
        required=("customer_id_hash",),
    ),
    TableSpec(
        "sellers",
        ("seller_id",),
        required=("seller_id",),
    ),
    TableSpec(
        "products",
        ("product_id",),
        required=("product_id",),
    ),
    TableSpec(
        "orders",
        ("order_id",),
        required=("order_id", "customer_id_hash", "purchase_ts"),
    ),
    TableSpec(
        "order_items",
        ("order_id", "order_item_id"),
        required=("order_id", "product_id", "seller_id"),
        positive=("price", "order_item_id"),
        non_negative=("freight_value",),
    ),
    TableSpec(
        "order_payments",
        ("order_id", "payment_sequential"),
        required=("order_id",),
        positive=("payment_sequential",),
        non_negative=("payment_value", "payment_installments"),
    ),
    TableSpec(
        "order_reviews",
        ("review_id", "order_id"),
        required=("review_id", "order_id", "review_score"),
        range_checks=(("review_score", 1, 5),),
    ),
)


def full_name(catalog: str, table: str) -> str:
    return f"{catalog}.silver.{table}"


def filtered(df: DataFrame, run_date: str) -> DataFrame:
    if "_ingest_date" in df.columns:
        return df.where(F.col("_ingest_date") <= F.lit(run_date).cast("date"))
    return df


def fail(failures: list[str], message: str) -> None:
    failures.append(message)
    print(f"[qc] ECHEC: {message}", flush=True)


def check_table(spark: SparkSession, catalog: str, spec: TableSpec, run_date: str,
                failures: list[str]) -> int:
    name = full_name(catalog, spec.table)
    if not spark.catalog.tableExists(name):
        fail(failures, f"{name} absente")
        return 0

    df = filtered(spark.table(name), run_date)
    total = df.count()
    print(f"[qc] {name}: {total:,} lignes (date <= {run_date})", flush=True)
    if total == 0:
        fail(failures, f"{name} ne contient aucune ligne")
        return total

    key_columns = set(spec.key)
    required_columns = (
        key_columns
        | set(spec.required)
        | set(spec.positive)
        | set(spec.non_negative)
        | {column for column, _, _ in spec.range_checks}
    )
    missing_columns = sorted(required_columns - set(df.columns))
    for column in missing_columns:
        fail(failures, f"{name}: colonne obligatoire {column} absente")

    non_null_columns = sorted(key_columns | set(spec.required))
    for column in non_null_columns:
        if column not in df.columns:
            continue
        nulls = df.where(F.col(column).isNull()).count()
        if nulls:
            fail(failures, f"{name}: {nulls:,} valeurs nulles dans {column}")

    if all(key in df.columns for key in spec.key):
        duplicates = total - df.select(*spec.key).distinct().count()
        if duplicates:
            fail(failures, f"{name}: {duplicates:,} doublons de cle {spec.key}")

    for column in spec.positive:
        if column not in df.columns:
            continue
        invalid = df.where(F.col(column).isNull() | ~(F.col(column) > 0)).count()
        if invalid:
            fail(failures, f"{name}: {invalid:,} valeurs non positives dans {column}")

    for column in spec.non_negative:
        if column not in df.columns:
            continue
        invalid = df.where(F.col(column).isNull() | ~(F.col(column) >= 0)).count()
        if invalid:
            fail(failures, f"{name}: {invalid:,} valeurs negatives dans {column}")

    for column, low, high in spec.range_checks:
        if column not in df.columns:
            continue
        invalid = df.where(
            F.col(column).isNull()
            | ~(F.col(column) >= low)
            | ~(F.col(column) <= high)
        ).count()
        if invalid:
            fail(failures, f"{name}: {invalid:,} valeurs hors [{low}, {high}] dans {column}")

    return total


def check_orphans(spark: SparkSession, catalog: str, child: str, child_column: str,
                  parent: str, parent_column: str, failures: list[str]) -> None:
    child_name = full_name(catalog, child)
    parent_name = full_name(catalog, parent)
    if not spark.catalog.tableExists(child_name) or not spark.catalog.tableExists(parent_name):
        return
    if child_column not in spark.table(child_name).columns or parent_column not in spark.table(parent_name).columns:
        return
    orphans = (
        spark.table(child_name)
        .select(child_column)
        .join(spark.table(parent_name).select(parent_column).distinct(), child_column, "left_anti")
        .count()
    )
    if orphans:
        fail(failures, f"{child_name}: {orphans:,} references orphelines vers {parent_name}.{parent_column}")


def check_quarantine(spark: SparkSession, catalog: str, run_date: str,
                     max_ratio: float, silver_total: int, failures: list[str]) -> None:
    name = f"{catalog}.silver.quarantaine"
    if not spark.catalog.tableExists(name):
        print("[qc] quarantaine absente (aucun rejet enregistre)", flush=True)
        return
    quarantine_df = spark.table(name).where(
        F.col("_run_date") == F.lit(run_date).cast("date")
    )
    if "source_table" in quarantine_df.columns:
        checked_tables = [spec.table for spec in SPECS]
        quarantine_df = quarantine_df.where(F.col("source_table").isin(*checked_tables))
    quarantined = quarantine_df.count()
    denominator = silver_total + quarantined
    ratio = (quarantined / denominator) if denominator else 0.0
    print(
        f"[qc] quarantaine: {quarantined:,} lignes, ratio={ratio:.4%} "
        f"(max={max_ratio:.2%})",
        flush=True,
    )
    if ratio > max_ratio:
        fail(failures, f"taux de quarantaine {ratio:.4%} > {max_ratio:.2%}")


def main() -> None:
    parser = argparse.ArgumentParser(description="Controles qualite de la zone silver")
    parser.add_argument("--date", default=dt.date.today().isoformat(),
                        help="date d'execution AAAA-MM-JJ")
    parser.add_argument("--catalog", default="lakehouse")
    parser.add_argument("--max-quarantine-ratio", type=float, default=0.10,
                        help="taux de quarantaine maximal accepte (0.10 = 10%%)")
    args = parser.parse_args()
    dt.date.fromisoformat(args.date)
    if not 0 <= args.max_quarantine_ratio <= 1:
        parser.error("--max-quarantine-ratio doit etre entre 0 et 1")

    spark = SparkSession.builder.appName(f"quality-controls-{args.date}").getOrCreate()
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    failures: list[str] = []
    try:
        total = 0
        for spec in SPECS:
            total += check_table(spark, args.catalog, spec, args.date, failures)

        check_orphans(spark, args.catalog, "orders", "customer_id_hash",
                      "customers", "customer_id_hash", failures)
        check_orphans(spark, args.catalog, "order_items", "order_id",
                      "orders", "order_id", failures)
        check_orphans(spark, args.catalog, "order_items", "product_id",
                      "products", "product_id", failures)
        check_orphans(spark, args.catalog, "order_items", "seller_id",
                      "sellers", "seller_id", failures)
        check_orphans(spark, args.catalog, "order_payments", "order_id",
                      "orders", "order_id", failures)
        check_orphans(spark, args.catalog, "order_reviews", "order_id",
                      "orders", "order_id", failures)

        check_quarantine(spark, args.catalog, args.date, args.max_quarantine_ratio,
                         total, failures)

        if failures:
            print(f"[qc] QUALITY_STATUS=FAILED ({len(failures)} controle(s))", flush=True)
            sys.exit(1)
        print("[qc] QUALITY_STATUS=OK", flush=True)
    except Exception as exc:
        print(f"[qc] ECHEC: exception {exc.__class__.__name__}", flush=True)
        print("[qc] QUALITY_STATUS=FAILED", flush=True)
        sys.exit(1)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
