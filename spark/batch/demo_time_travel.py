"""Démonstration du time travel Iceberg sur une table gold (exigence R4 / étape 3).

Scénario, affiché pas à pas avec les requêtes SQL exécutées :
  1. historique des instantanés de lakehouse.gold.ind_panier_moyen ;
  2. une mise à jour erronée est simulée (panier moyen multiplié par 100 sur 2018) ;
  3. lecture de l'état actuel (faux) et de l'état antérieur avec VERSION AS OF / TIMESTAMP AS OF ;
  4. retour à l'instantané d'avant l'erreur (CALL system.rollback_to_snapshot) et vérification.
La table finit dans son état initial : le script peut être relancé.

Lancement :
    docker exec spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 \
      --driver-memory 512m --executor-memory 1g --total-executor-cores 1 \
      /opt/spark-apps/batch/demo_time_travel.py
"""

from __future__ import annotations

from pyspark.sql import SparkSession

TABLE = "lakehouse.gold.ind_panier_moyen"
CHECK = "SELECT round(avg(panier_moyen), 2) AS panier_moyen_2018 FROM {source} WHERE annee_mois LIKE '2018-%'"


def sql(spark: SparkSession, statement: str, show: bool = True):
    print(f"\n[time-travel] SQL> {statement}", flush=True)
    df = spark.sql(statement)
    if show:
        df.show(truncate=False)
    return df


def main() -> None:
    spark = SparkSession.builder.appName("demo-time-travel").getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    try:
        print("[time-travel] 1. Instantanés existants", flush=True)
        sql(spark, f"SELECT snapshot_id, committed_at, operation FROM {TABLE}.snapshots ORDER BY committed_at")
        before = sql(spark, f"SELECT snapshot_id, committed_at FROM {TABLE}.snapshots "
                            "ORDER BY committed_at DESC LIMIT 1", show=False).first()
        good_value = sql(spark, CHECK.format(source=TABLE)).first()[0]

        print("[time-travel] 2. Mise à jour erronée simulée", flush=True)
        sql(spark, f"UPDATE {TABLE} SET panier_moyen = panier_moyen * 100 WHERE annee_mois LIKE '2018-%'", show=False)
        bad_value = sql(spark, CHECK.format(source=TABLE)).first()[0]

        print("[time-travel] 3. Lecture de l'état d'avant l'erreur", flush=True)
        by_version = sql(spark, CHECK.format(source=f"{TABLE} VERSION AS OF {before.snapshot_id}")).first()[0]
        by_time = sql(spark, CHECK.format(
            source=f"{TABLE} TIMESTAMP AS OF '{before.committed_at:%Y-%m-%d %H:%M:%S.%f}'")).first()[0]
        sql(spark, f"SELECT snapshot_id, committed_at, operation FROM {TABLE}.snapshots ORDER BY committed_at")

        print("[time-travel] 4. Retour à l'instantané d'avant l'erreur", flush=True)
        sql(spark, f"CALL lakehouse.system.rollback_to_snapshot('gold.ind_panier_moyen', {before.snapshot_id})")
        restored = sql(spark, CHECK.format(source=TABLE)).first()[0]

        assert bad_value != good_value, "la mise à jour simulée n'a rien changé"
        assert by_version == by_time == restored == good_value, (good_value, by_version, by_time, restored)
        print(f"\n[time-travel] OK : valeur correcte {good_value}, valeur erronée {bad_value}, "
              f"relue par VERSION AS OF et TIMESTAMP AS OF puis restaurée.", flush=True)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
