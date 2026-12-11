# Traitements batch : contrat pour le DAG Airflow `datapulse_daily`

Ce document décrit, pour l'orchestration (étape 7 du sujet), les tâches batch à enchaîner chaque
jour, leurs commandes et leur comportement. Tous les jobs prennent la **date d'exécution**
`--date AAAA-MM-JJ` (dans Airflow : `{{ ds }}`) et sont **idempotents** : relancer une tâche ou
une date passée ne crée pas de doublons.

## Enchaînement quotidien

```text
download_olist -> bronze_olist -> synth_history -> bronze_synth -> bronze_to_silver -> quality_controls -> silver_to_gold -> quality_checks -> load_serving_batch -> streaming_health
```

| # | Tâche | Conteneur | Commande | Durée mesurée* | Idempotence |
|---|---|---|---|---|---|
| 1 | `telecharger_olist` | `airflow-scheduler` | `python /opt/airflow/ingestion/olist/download_olist.py --date {{ ds }}` | 3 s si les fichiers sont déjà en cache, sinon selon le réseau (téléchargement Kaggle) | dépôt HDFS `bronze/olist/date=…` remplacé ; rien n'est réécrit si le manifeste est identique |
| 2 | `olist_vers_bronze` | `spark-master` | `spark-submit … olist_to_bronze.py --date {{ ds }} --source olist` | 37 s | partition `_ingest_date` remplacée (`overwritePartitions`) |
| 3 | `bronze_vers_silver` | `spark-master` | `spark-submit … bronze_to_silver.py --date {{ ds }}` | 6 à 8 min | tables silver remplacées ; quarantaine remplacée pour `_run_date` |
| 4 | `controles_silver` | `spark-master` | `spark-submit … quality_controls.py --date {{ ds }}` | – | résultats remplacés pour `_run_date` |
| 5 | `silver_vers_gold` | `spark-master` | `spark-submit … silver_to_gold.py --date {{ ds }}` | 2 min 06 à 2 min 24 | tables gold remplacées (un instantané Iceberg par exécution) |
| 6 | `controles_qualite` | `spark-master` | `spark-submit … quality_checks.py --date {{ ds }}` | 1 min 33 (89 contrôles) | résultats remplacés pour `_run_date` |
| 7 | `chargement_serving` | `spark-master` (via `docker exec` depuis `airflow-scheduler`) | `spark-submit --packages <iceberg>,<mongo> /opt/spark-serving/load_serving_batch.py --date {{ ds }}` | ~25 s (44 documents) | documents batch `replace` + `upsert` |
| 8 | `sante_streaming` | `airflow-scheduler` | `bash /opt/airflow/serving/check_serving_health.sh` | – | lecture seule ; échoue si streaming vide ou stale |

\* Profil léger, 1 cœur Spark, bronze de 5,59 millions de lignes. Préfixe `spark-submit` commun :

```bash
/opt/spark/bin/spark-submit --master spark://spark-master:7077 \
  --driver-memory 512m --executor-memory 1g --total-executor-cores 1 /opt/spark-apps/batch/<job>.py --date {{ ds }}
```

**Une seule fois, pas chaque jour** : l'historique synthétique (complément de volume de la fiche).

```bash
spark-submit … generate_synth_history.py --date 2026-12-07   # écrit bronze/synth/date=…
spark-submit … olist_to_bronze.py --date 2026-12-07 --source synth
```

`bronze_to_silver` lit la dernière partition `synth` disponible (≤ date d'exécution) : il n'est
pas nécessaire de régénérer le synthétique chaque jour.

## Restitution des cartes batch (tâche 6)

`silver_to_gold.py` écrit **`lakehouse.gold.serving_indicateurs_batch`**, déjà au format des
documents de `datapulse.indicateurs` (contrat serving de `GRADING.md`) : 44 lignes, soit 20 pour
`ca_par_categorie` (CA historique des 20 premières catégories) et 24 pour `commandes_par_heure`
(`periode` = `00h` … `23h`, la carte triant sur ce champ). Le chargeur MongoDB n'a qu'à copier
les lignes, sans `_processed_at` :

```python
rows = [r.asDict() for r in spark.table("lakehouse.gold.serving_indicateurs_batch").drop("_processed_at").collect()]
collection.delete_many({"indicateur_id": {"$in": ["ca_par_categorie", "commandes_par_heure"]}})
collection.insert_many(rows)  # remplacer, pas ajouter : sinon les cartes mélangeraient plusieurs jours
```

`updated_at` et `window_end` sont des **chaînes ISO UTC** (`2026-12-10T13:33:21Z`), comme dans le
contrat. Le streaming doit garder ce même type : dans MongoDB, une date BSON est toujours triée
avant une chaîne, et `verify.sh` (tri sur `updated_at` décroissant) prendrait alors un document
batch de la veille pour le plus récent, ce qui donnerait `SERVING_FRESH=false`.

## Codes de sortie, reprises et alertes

- Chaque job sort avec un **code non nul en cas d'erreur** : la tâche Airflow échoue, puis les
  `retries` relancent la tâche (sans risque grâce à l'idempotence) et l'alerte part si l'échec
  persiste.
- `controles_qualite` sort en **code 1 si un seul contrôle échoue**. Il affiche le détail et
  l'enregistre dans `lakehouse.audit.controles_qualite` (une ligne par contrôle et par date :
  `controle`, `table_controlee`, `detail`, `valeur`, `seuil`, `statut` = `OK` / `ECHEC`).
- Incident observé une fois (10/12/2026) : la JVM du driver s'est arrêtée sur une erreur de
  segmentation de son ramasse-miettes (Java 11, conteneur limité à 768 Mo), avant tout calcul ;
  la relance identique a réussi. Prévoir au moins 2 `retries` sur les tâches Spark.
- `bronze_to_silver` a besoin de la variable `PSEUDONYMIZATION_SALT` dans le conteneur
  `spark-master` (déjà transmise par `infra/spark/compose.yml`) ; sinon il s'arrête avant tout
  traitement.

## Contrôles qualité (`quality_checks.py`)

Ce sont les 3 contrôles exigés par le sujet (étape 9), plus 3 contrôles complémentaires :

| Contrôle | Ce qui est vérifié | Seuil |
|---|---|---|
| **unicite** | aucune clé métier en double : 7 tables silver, 8 tables gold | 0 doublon |
| **non_nul** | colonnes obligatoires (identifiants, dates d'achat, montants, origine…) : 10 tables | 0 valeur nulle |
| **fraicheur** | silver contient les données réelles ingérées à la date d'exécution ; le dernier instantané Iceberg des tables gold a moins de `--max-age-hours` (24 h par défaut) | 0 jour de retard, ≤ 24 h |
| integrite | chaque clé de `fait_ventes` existe dans sa dimension ; chaque commande silver a son client | 0 orpheline |
| quarantaine | part des lignes rejetées le jour même | ≤ 1 % (`--max-quarantine-rate`) |
| volume | chaque table contrôlée a au moins une ligne | ≥ 1 |

Requête utile au tableau de bord ou à `verify.sh` :

```sql
SELECT _run_date, statut, count(*) FROM lakehouse.audit.controles_qualite GROUP BY _run_date, statut ORDER BY _run_date DESC;
```

## À décider pour le DAG : comment Airflow lance `spark-submit`

Le conteneur Airflow n'a **ni Spark ni accès à Docker**. Or PySpark exige que le driver et les
exécuteurs utilisent **la même version mineure de Python**. Les exécuteurs sont en Python 3.8
(image `apache/spark:3.5.3-python3`), alors qu'Airflow 2.10 est en Python 3.12 : lancer le driver
depuis Airflow ne fonctionnerait pas sans une image adaptée. Il y a trois options :

1. **Socket Docker monté dans Airflow** (`/var/run/docker.sock`), tâches `docker exec spark-master spark-submit …`
   (`BashOperator`). C'est le plus simple et ça reprend exactement les commandes ci-dessus.
   Mais **donner le socket revient à donner les droits root sur l'hôte** : acceptable en local,
   à éviter en production.
2. **SSH vers `spark-master`** (`SSHOperator`) : un serveur SSH à ajouter dans l'image Spark,
   avec une clé dédiée.
3. **Image Airflow personnalisée** avec Java, le client Spark 3.5 et Python 3.8 pour le driver :
   c'est la plus propre, mais aussi la plus lourde à construire.
