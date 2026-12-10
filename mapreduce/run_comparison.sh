#!/usr/bin/env bash
# Comparaison MapReduce / Spark sur l'indicateur 6 (CA mensuel par catégorie), étape 4 du sujet.
#
# Lance, sur les mêmes CSV bronze de HDFS (réels + synthétiques) :
#   1. MapReduce : 2 jobs Hadoop Streaming en Python dans le conteneur namenode (exécuteur local
#      de Hadoop : le cluster n'a pas de YARN), jointure côté reduce + somme avec combiner ;
#      CombineTextInputFormat regroupe les 201 petits fichiers synthétiques en quelques splits,
#      stream.map.input.ignoreKey évite qu'il passe au mapper la position de chaque ligne ;
#   2. Spark : le même calcul sur le cluster Spark, limité à 1 cœur comme MapReduce ;
#   3. la vérification que les deux résultats (et la table gold) sont identiques ;
#   4. le comptage des lignes de code des deux versions.
#
# Usage, depuis la racine du dépôt, plateforme démarrée et zone bronze chargée :
#   bash mapreduce/run_comparison.sh [AAAA-MM-JJ]
set -euo pipefail
export MSYS_NO_PATHCONV=1  # Git Bash sous Windows : ne pas réécrire les chemins Linux

DATE="${1:-2026-12-07}"
HERE="$(cd "$(dirname "$0")" && (pwd -W 2>/dev/null || pwd))"  # pwd -W : chemin Windows sous Git Bash
JOB="$HERE/ca_mensuel_categorie"
BRONZE="hdfs://namenode:8020/datalake/bronze"
OUT="/datalake/comparaison"
STREAMING="/opt/hadoop/share/hadoop/tools/lib/hadoop-streaming-3.3.6.jar"
LOGS="$(mktemp -d)"
SUBMIT=(docker exec spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077
        --driver-memory 512m --executor-memory 1g --total-executor-cores 1)
# Premier Python 3 qui s'exécute vraiment (sous Windows, « python3 » peut être un raccourci du
# Microsoft Store) ; PYTHON=... permet d'imposer celui de l'environnement virtuel.
if [ -z "${PYTHON:-}" ]; then
  for candidate in python3 python py; do
    if "$candidate" -c "import sys; sys.exit(sys.version_info[0] != 3)" >/dev/null 2>&1; then PYTHON="$candidate"; break; fi
  done
fi

echo "== Copie des scripts dans les conteneurs"
docker exec namenode mkdir -p /tmp/mr
for f in mapper_jointure.py reducer_jointure.py reducer_somme.py; do docker cp "$JOB/$f" "namenode:/tmp/mr/$f"; done
for f in spark_ca_mensuel_categorie.py compare_results.py; do docker cp "$JOB/$f" "spark-master:/tmp/$f"; done
# Petites tables du cache distribué : copiées en local (l'exécuteur local de Hadoop ne sait pas
# les localiser depuis HDFS).
for f in olist_products_dataset.csv product_category_name_translation.csv; do
  docker exec namenode hdfs dfs -get -f "$BRONZE/olist/date=$DATE/$f" "/tmp/mr/$f"
done
docker exec namenode hdfs dfs -rm -r -f -skipTrash "$OUT" >/dev/null

echo "== MapReduce (Hadoop Streaming, Python $(docker exec namenode python -V 2>&1 | cut -d' ' -f2))"
start=$(date +%s)
docker exec namenode hadoop jar "$STREAMING" \
  -D mapreduce.framework.name=local -D mapreduce.job.name=ca-mensuel-jointure \
  -D mapreduce.input.fileinputformat.split.maxsize=134217728 -D stream.map.input.ignoreKey=true \
  -files "/tmp/mr/mapper_jointure.py,/tmp/mr/reducer_jointure.py,/tmp/mr/olist_products_dataset.csv,/tmp/mr/product_category_name_translation.csv" \
  -inputformat org.apache.hadoop.mapred.lib.CombineTextInputFormat \
  -input "$BRONZE/olist/date=$DATE/olist_orders_dataset.csv" -input "$BRONZE/olist/date=$DATE/olist_order_items_dataset.csv" \
  -input "$BRONZE/synth/date=$DATE/olist_orders_dataset.csv" -input "$BRONZE/synth/date=$DATE/olist_order_items_dataset.csv" \
  -output "$OUT/mapreduce_jointure" \
  -mapper "python mapper_jointure.py" -reducer "python reducer_jointure.py" > "$LOGS/job1.log" 2>&1 \
  || { tail -40 "$LOGS/job1.log"; exit 1; }
job1=$(( $(date +%s) - start ))
docker exec namenode hadoop jar "$STREAMING" \
  -D mapreduce.framework.name=local -D mapreduce.job.name=ca-mensuel-somme \
  -files "/tmp/mr/reducer_somme.py" \
  -input "$OUT/mapreduce_jointure" -output "$OUT/mapreduce" \
  -mapper cat -combiner "python reducer_somme.py" -reducer "python reducer_somme.py --final" > "$LOGS/job2.log" 2>&1 \
  || { tail -40 "$LOGS/job2.log"; exit 1; }
mapreduce=$(( $(date +%s) - start ))
for job in job1 job2; do  # compteurs du job complet (pas ceux de chaque tâche)
  sed -n '/completed successfully/,$p' "$LOGS/$job.log" \
    | grep -E "Map input records|Map output records|Combine output records|Reduce output records|articles_|lignes_" \
    | sed "s/^[[:space:]]*/   $job : /"
done
echo "   durée : job 1 = ${job1} s, total = ${mapreduce} s"

echo "== Spark (1 cœur)"
start=$(date +%s)
"${SUBMIT[@]}" /tmp/spark_ca_mensuel_categorie.py --date "$DATE" --output "hdfs://namenode:8020$OUT/spark" 2>&1 \
  | grep -E "^\[spark\]|Error|Exception" | sed "s/^/   /"
spark=$(( $(date +%s) - start ))
echo "   durée totale (démarrage compris) : ${spark} s"

echo "== Vérification des résultats"
"${SUBMIT[@]}" /tmp/compare_results.py 2>&1 | grep -E "^\[verif\]|Error|Exception" | sed "s/^/   /"

echo "== Lignes de code (sans commentaires, docstrings ni lignes vides)"
"$PYTHON" "$HERE/count_loc.py" "$JOB/mapper_jointure.py" "$JOB/reducer_jointure.py" "$JOB/reducer_somme.py" | sed "s|$HERE/||; s/^/   MapReduce /"
"$PYTHON" "$HERE/count_loc.py" "$JOB/spark_ca_mensuel_categorie.py" | sed "s|$HERE/||; s/^/   Spark     /"
echo "   + lancement MapReduce : 2 commandes hadoop jar (voir ce script) ; Spark : 1 spark-submit"

echo "== Résumé : MapReduce ${mapreduce} s, Spark ${spark} s (journaux Hadoop : $LOGS)"
