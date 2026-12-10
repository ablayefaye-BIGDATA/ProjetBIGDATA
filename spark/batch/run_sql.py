"""Exécute un fichier de requêtes Spark SQL commentées et affiche le résultat de chacune.

Format attendu : les requêtes sont séparées par « ; » en fin de ligne ; chaque requête est
précédée d'un bloc de commentaires dont la première ligne « -- Requête ... » sert de titre.
Les lignes de commentaire ne sont jamais envoyées à Spark (un « ; » dans un commentaire ne
termine donc pas une requête).

Lancement (le dossier sql/ du dépôt est monté en lecture seule sur /opt/sql) :
    docker exec spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 \
      --driver-memory 512m --executor-memory 1g --total-executor-cores 1 \
      /opt/spark-apps/batch/run_sql.py /opt/sql/analyses/requetes_gold.sql
"""

from __future__ import annotations

import argparse
import time
from typing import List, Optional, Tuple

from pyspark.sql import DataFrame, SparkSession

GOLD_PREFIX = "lakehouse.gold."


def parse_statements(text: str) -> List[Tuple[str, str]]:
    """Découpe le fichier en (titre, requête). Le titre vaut "" si aucun « -- Requête » ne précède."""
    statements = []
    title, body = "", []
    for line in text.splitlines():
        stripped = line.strip()
        if stripped.startswith("--"):
            if stripped[2:].strip().lower().startswith("requête") and not body:
                title = stripped[2:].strip()
            continue
        if not stripped and not body:
            continue
        body.append(line.rstrip())
        if stripped.endswith(";"):
            sql = "\n".join(body).rstrip().rstrip(";").strip()
            statements.append((title, sql))
            title, body = "", []
    if any(line.strip() for line in body):
        raise ValueError("dernière requête non terminée par « ; »")
    return statements


def run_file(spark: SparkSession, path: str, table_prefix: Optional[str] = None) -> List[Tuple[str, DataFrame]]:
    """Prépare chaque requête du fichier. `table_prefix` remplace « lakehouse.gold. » (tests)."""
    with open(path, encoding="utf-8") as handle:
        statements = parse_statements(handle.read())
    results = []
    for title, sql in statements:
        if table_prefix is not None:
            sql = sql.replace(GOLD_PREFIX, table_prefix)
        results.append((title, spark.sql(sql)))
    return results


def main() -> None:
    parser = argparse.ArgumentParser(description="Exécute un fichier de requêtes Spark SQL commentées")
    parser.add_argument("path", help="fichier .sql")
    parser.add_argument("--limit", type=int, default=30, help="lignes affichées par requête")
    args = parser.parse_args()

    spark = SparkSession.builder.appName("run-sql").getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    try:
        for title, df in run_file(spark, args.path):
            start = time.time()
            df = df.cache()  # calculé une fois, puis affiché depuis le cache
            rows = df.collect()
            print(f"\n[sql] {title or 'requête sans titre'} : {len(rows)} ligne(s), {time.time() - start:.1f} s",
                  flush=True)
            df.show(args.limit, truncate=False)
            df.unpersist()
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
