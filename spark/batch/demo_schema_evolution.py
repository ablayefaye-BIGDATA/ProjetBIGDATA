"""Démonstration de l'évolution de schéma Iceberg (exigence R4 / étape 3).

Scénario, affiché pas à pas avec les requêtes SQL exécutées, sur une table de démonstration
lakehouse.demo.ventes_evolution (un mois de gold.fait_ventes : les tables de production ne sont
pas modifiées) :
  1. création de la table (version 1 du schéma) et liste de ses fichiers de données ;
  2. ALTER TABLE ... ADD COLUMN canal_vente STRING : les anciennes lignes lisent NULL, et aucun
     fichier de données n'est réécrit (seules les métadonnées changent) ;
  3. écriture de nouvelles lignes qui renseignent la nouvelle colonne ;
  4. élargissement de type (nb_echeances INT -> BIGINT) et renommage (frais_port -> frais_livraison),
     eux aussi sans réécriture ;
  5. lecture de l'instantané d'avant l'ajout (VERSION AS OF) : la table repart sur son ancien schéma.
La table est recréée à chaque lancement : le script peut être relancé.

En production, le même mécanisme a servi à ajouter la colonne origine aux tables bronze déjà
chargées (olist_to_bronze.py, fonction evolve_schema).

Lancement :
    docker exec spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 \\
      --driver-memory 512m --executor-memory 1g --total-executor-cores 1 \\
      /opt/spark-apps/batch/demo_schema_evolution.py
"""

from __future__ import annotations

from pyspark.sql import SparkSession

TABLE = "lakehouse.demo.ventes_evolution"
MONTH = "2018-01"
COLUMNS = "order_id, order_item_id, purchase_ts, produit_key, prix, frais_port, nb_echeances, origine"


def sql(spark: SparkSession, statement: str, show: bool = True):
    print("\n[schema] SQL> %s" % statement, flush=True)
    df = spark.sql(statement)
    if show:
        df.show(truncate=False)
    return df


def data_files(spark: SparkSession):
    return {r.file_path for r in spark.sql("SELECT file_path FROM %s.files" % TABLE).collect()}


def main() -> None:
    spark = SparkSession.builder.appName("demo-schema-evolution").getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    try:
        print("[schema] 1. Table de démonstration, schéma initial", flush=True)
        sql(spark, "CREATE NAMESPACE IF NOT EXISTS lakehouse.demo", show=False)
        sql(spark, "DROP TABLE IF EXISTS %s PURGE" % TABLE, show=False)
        sql(spark, "CREATE TABLE %s USING iceberg TBLPROPERTIES ('format-version'='2') AS "
                   "SELECT %s FROM lakehouse.gold.fait_ventes "
                   "WHERE date_format(purchase_ts, 'yyyy-MM') = '%s'" % (TABLE, COLUMNS, MONTH), show=False)
        sql(spark, "DESCRIBE TABLE %s" % TABLE)
        initial = sql(spark, "SELECT snapshot_id FROM %s.snapshots" % TABLE, show=False).first().snapshot_id
        rows = spark.table(TABLE).count()
        files_before = data_files(spark)
        print("[schema] %d lignes, %d fichier(s) de données" % (rows, len(files_before)), flush=True)

        print("[schema] 2. Ajout d'une colonne", flush=True)
        sql(spark, "ALTER TABLE %s ADD COLUMN canal_vente STRING COMMENT 'web, mobile ou marketplace'" % TABLE,
            show=False)
        nulls = sql(spark, "SELECT count(*) AS lignes, count(canal_vente) AS canal_renseigne FROM %s" % TABLE).first()
        files_after_alter = data_files(spark)

        print("[schema] 3. Nouvelles lignes avec la nouvelle colonne", flush=True)
        sql(spark, "INSERT INTO %s SELECT order_id, order_item_id + 100, purchase_ts, produit_key, prix, "
                   "frais_port, nb_echeances, origine, 'web' FROM %s LIMIT 3" % (TABLE, TABLE), show=False)
        sql(spark, "SELECT coalesce(canal_vente, 'NULL (ancienne ligne)') AS canal_vente, count(*) AS lignes "
                   "FROM %s GROUP BY 1 ORDER BY 1" % TABLE)

        print("[schema] 4. Élargissement de type et renommage", flush=True)
        sql(spark, "ALTER TABLE %s ALTER COLUMN nb_echeances TYPE BIGINT" % TABLE, show=False)
        sql(spark, "ALTER TABLE %s RENAME COLUMN frais_port TO frais_livraison" % TABLE, show=False)
        sql(spark, "DESCRIBE TABLE %s" % TABLE)
        sql(spark, "SELECT snapshot_id, committed_at, operation FROM %s.snapshots ORDER BY committed_at" % TABLE)

        print("[schema] 5. Lecture de l'instantané d'avant l'ajout", flush=True)
        old = sql(spark, "SELECT * FROM %s VERSION AS OF %d LIMIT 3" % (TABLE, initial))

        assert nulls.lignes == rows and nulls.canal_renseigne == 0, nulls
        assert files_after_alter == files_before, "ALTER TABLE a réécrit des fichiers de données"
        assert "canal_vente" not in old.columns and "frais_port" in old.columns, old.columns
        assert "frais_livraison" in spark.table(TABLE).columns
        print("\n[schema] OK : colonne ajoutée sans réécrire les %d fichier(s) de données, anciennes lignes "
              "à NULL, type élargi, colonne renommée, ancien schéma relu par VERSION AS OF."
              % len(files_before), flush=True)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
