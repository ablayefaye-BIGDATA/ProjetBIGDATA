# Job de streaming (étape 5) : `streaming_indicateurs.py`

Lit le topic Kafka `datapulse_events`, puis :

| Zone | Table Iceberg | Contenu |
|------|---------------|---------|
| bronze | `lakehouse.bronze.flux_evenements` | le message Kafka brut, sans transformation |
| silver | `lakehouse.silver.evenements_temps_reel` | événements nettoyés, sans doublon, client pseudonymisé (sel + SHA-256) |
| gold | `lakehouse.gold.indicateurs_temps_reel` | compteurs par fenêtre d'1 minute et par catégorie (`__TOUS__` = totaux) |

Puis il publie les indicateurs du tableau de bord dans MongoDB (`datapulse.indicateurs`).
Les tables sont créées au démarrage à partir de `sql/ddl/04_streaming.sql`.

## Choix techniques (à reprendre dans le rapport)

- **Fenêtres** : 1 minute, par catégorie. Une commande produit une ligne « totaux »
  (`__TOUS__`) et une ligne par article acheté, ce qui donne le chiffre d'affaires par catégorie.
- **Watermark** : 5 minutes. Un événement en retard de plus de 5 minutes est ignoré ; en
  dessous, la fenêtre concernée est corrigée. Il sert aussi à libérer la mémoire du dédoublonnage.
- **Mode `update` + `MERGE`** : les résultats apparaissent dès le lot suivant (30 s) au lieu
  d'attendre la fin de la fenêtre ; le `MERGE` met à jour la ligne de la fenêtre au lieu de la dupliquer.
- **Checkpoint** : `hdfs://namenode:8020/datalake/checkpoints/streaming/<bronze|silver|gold>`.
  Le job peut être arrêté et relancé : il reprend là où il s'était arrêté, sans perte ni doublon.
- **Écriture MongoDB idempotente** : `_id = indicateur_id|catégorie`, donc un document remplacé
  à chaque lot (la collection ne grossit pas). Le chargeur batch utilise le même mécanisme.
- **Indicateurs croisés** : lisent `gold.ref_indice_horaire` et `gold.ref_part_categorie`
  (calculées sur les lignes `reel` d'Olist). Absentes : ces deux indicateurs sont ignorés.

## Lancement

Le service `spark-streaming` démarre avec la plateforme (`docker compose up -d`) et reste
actif (`restart: unless-stopped`). Il attend `spark-master`, puis lance :

```bash
/opt/spark/bin/spark-submit \
  --master spark://spark-master:7077 \
  --packages org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.6.1,org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3,org.mongodb.spark:mongo-spark-connector_2.12:10.4.0 \
  --driver-memory 1g --executor-memory 2g --total-executor-cores 2 \
  /opt/spark-apps/streaming/streaming_indicateurs.py
```

Pour un diagnostic manuel, la même commande peut être lancée dans `spark-master`, mais il
ne faut pas faire tourner deux drivers sur les mêmes checkpoints :

```bash
docker exec -d spark-master /opt/spark/bin/spark-submit \
  --master spark://spark-master:7077 \
  --packages org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.6.1,org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3,org.mongodb.spark:mongo-spark-connector_2.12:10.4.0 \
  --driver-memory 1g --executor-memory 2g --total-executor-cores 2 \
  /opt/spark-apps/streaming/streaming_indicateurs.py
```

Ressources conformes au profil léger du sujet (page 8) : driver 1 Go, executor 2 Go,
2 coeurs. Les batches passent en moins de 30 secondes (testé sur 183 lots consécutifs).
Le job est conçu pour tourner en service permanent ; en production, il est lancé
via Airflow ou un conteneur dédié avec `restart: unless-stopped`.

## Supervision

```bash
bash serving/check_serving_health.sh
```

Le script vérifie que le conteneur `spark-streaming` tourne, que les sept indicateurs temps
réel existent dans MongoDB et que le plus récent a moins de `FRESHNESS_MAX_SECONDS` (300 s par
défaut). Il est appelé par la tâche Airflow `streaming_health`. `verify.sh` affiche en plus
`SERVING_LIVE_*` et `SERVING_BATCH_*` pour distinguer le temps réel des cartes batch.

## Tests

```bash
pytest tests/test_streaming_indicateurs.py
```

