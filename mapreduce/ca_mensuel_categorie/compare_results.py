"""Vérifie que MapReduce, Spark et la table gold donnent le même indicateur.

Compare, par (annee_mois, categorie), le CA, le nombre de commandes et le nombre d'articles :
  - sortie MapReduce   (/datalake/comparaison/mapreduce, TSV) ;
  - sortie Spark       (/datalake/comparaison/spark, TSV) ;
  - lakehouse.gold.ind_ca_mensuel_categorie (calculée depuis silver par silver_to_gold.py).
"""

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

BASE = "hdfs://namenode:8020/datalake/comparaison"
SCHEMA = "annee_mois string, categorie string, ca decimal(18,2), nb_commandes bigint, nb_articles bigint"
COLUMNS = [c.split()[0] for c in SCHEMA.split(", ")]
MEASURES = ["ca", "nb_commandes", "nb_articles"]


def differences(left, right):
    """Nombre de clés absentes d'un côté ou avec une mesure différente."""
    joined = left.alias("l").join(right.alias("r"), ["annee_mois", "categorie"], "full_outer")
    differ = F.lit(False)
    for m in MEASURES:
        differ = differ | ~F.col("l." + m).eqNullSafe(F.col("r." + m))
    return joined.where(differ).count()


def main():
    spark = SparkSession.builder.appName("comparaison-verification").getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    results = {
        "mapreduce": spark.read.csv(BASE + "/mapreduce", sep="\t", schema=SCHEMA),
        "spark": spark.read.csv(BASE + "/spark", sep="\t", schema=SCHEMA),
        "gold": spark.table("lakehouse.gold.ind_ca_mensuel_categorie").select(*COLUMNS),
    }
    for name, df in results.items():
        totals = df.agg(F.count(F.lit(1)), F.sum("ca"), F.sum("nb_commandes"), F.sum("nb_articles")).first()
        print("[verif] %-9s : %d lignes, CA total %s, %d commandes, %d articles" % ((name,) + tuple(totals)),
              flush=True)
    for left, right in (("mapreduce", "spark"), ("mapreduce", "gold")):
        print("[verif] %s / %s : %d différence(s)" % (left, right, differences(results[left], results[right])),
              flush=True)
    spark.stop()



if __name__ == "__main__":
    main()
