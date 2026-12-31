# Traitements batch : contrat pour le DAG Airflow `datapulse_daily`

Ce document décrit, pour l'orchestration (étape 7 du sujet), les tâches batch à enchaîner chaque
jour, leurs commandes et leur comportement. Tous les jobs prennent la **date d'exécution**
`--date AAAA-MM-JJ` (dans Airflow : `{{ ds }}`) et sont **idempotents** : relancer une tâche ou
une date passée ne crée pas de doublons.

## Enchaînement quotidien

```text
download_olist -> bronze_olist -> synth_history -> bronze_synth -> silver
  -> quality_controls (silver) -> gold -> quality_gold -> serving_batch
```

| # | Tâche du DAG | Conteneur | Commande | Durée mesurée* | Idempotence |
|---|---|---|---|---|---|
| 1 | `download_olist` | `airflow-scheduler` | `python /opt/airflow/ingestion/olist/download_olist.py --date {{ ds }}` | 3 s si les fichiers sont déjà en cache, sinon selon le réseau (téléchargement Kaggle) | dépôt HDFS `bronze/olist/date=…` remplacé ; rien n'est réécrit si le manifeste est identique |
| 2 | `bronze_olist` | `spark-master` | `spark-submit … olist_to_bronze.py --date {{ ds }} --source olist` | 37 s | partition `_ingest_date` remplacée (`overwritePartitions`) |
| 3-4 | `synth_history`, `bronze_synth` | `spark-master` | `generate_synth_history.py --replicas 8`, puis `olist_to_bronze.py --source synth` | quelques minutes | déterministe (graine 42), partition remplacée |
| 5 | `silver` | `spark-master` | `spark-submit … bronze_to_silver.py --date {{ ds }}` | 6 à 8 min | tables silver remplacées ; quarantaine remplacée pour `_run_date` |
| 6 | `quality_controls` | `spark-master` | `spark-submit … quality_checks.py --layer silver --date {{ ds }} --max-quarantine-ratio 0.10` | 1 min 59 (53 contrôles) | résultats silver remplacés pour `_run_date` |
| 7 | `gold` | `spark-master` | `spark-submit … silver_to_gold.py --date {{ ds }}` | 2 min 06 à 2 min 24 | tables gold remplacées (un instantané Iceberg par exécution) |
| 8 | `quality_gold` | `spark-master` | `spark-submit … quality_checks.py --layer gold --date {{ ds }}` | 1 min 04 (54 contrôles) | résultats gold remplacés pour `_run_date` |
| 9 | `serving_batch` | `spark-master` | `spark-submit … --packages org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.6.1,org.mongodb.spark:mongo-spark-connector_2.12:10.4.0 /opt/spark-serving/load_serving_batch.py --date {{ ds }}` | 25 à 31 s | 44 documents remplacés (`_id` stables, upsert) |

\* Profil léger, 1 cœur Spark, bronze de 5,59 millions de lignes. Préfixe `spark-submit` commun :

```bash
/opt/spark/bin/spark-submit --master spark://spark-master:7077 \
  --driver-memory 512m --executor-memory 1g --total-executor-cores 1 /opt/spark-apps/batch/<job>.py --date {{ ds }}
```

`bronze_to_silver` lit la dernière partition `synth` disponible (≤ date d'exécution).

## Restitution des cartes batch (tâche `serving_batch`)

`silver_to_gold.py` écrit **`lakehouse.gold.serving_indicateurs_batch`**, déjà au format des
documents de `datapulse.indicateurs` (contrat serving de `GRADING.md`) : 44 lignes, soit 20 pour
`ca_par_categorie` (CA historique des 20 premières catégories) et 24 pour `commandes_par_heure`
(`periode` = `00h` … `23h`, la carte triant sur ce champ).

[`serving/load_serving_batch.py`](../../serving/load_serving_batch.py) (monté sur `/opt/spark-serving`) les copie dans MongoDB avec le connecteur Spark (même connecteur que le
streaming) :

- `_id` = `<indicateur_id>|<rang>` (`ca_par_categorie|01` … `commandes_par_heure|24`), écriture en
  remplacement (`operationType=replace`, upsert) : une relance réécrit les 44 mêmes documents,
  sans doublon, et les documents du streaming ne sont pas touchés ;
- refus de publier si une carte n'a pas exactement 20 ou 24 lignes, ou si la table contient un
  autre indicateur ;
- `MONGO_URI` lu dans l'environnement de `spark-master` (`infra/spark/compose.yml`) ; sans lui,
  le job échoue avant tout chargement.

`updated_at` et `window_end` sont des **chaînes ISO UTC** (`2026-12-10T13:33:21Z`), comme dans le
streaming : dans MongoDB, une date BSON est toujours triée avant une chaîne, et `verify.sh` (tri
sur `updated_at` décroissant) prendrait alors un document batch de la veille pour le plus récent.

## Codes de sortie, reprises et alertes

- Chaque job sort avec un **code non nul en cas d'erreur** : la tâche Airflow échoue, puis les
  `retries` relancent la tâche (sans risque grâce à l'idempotence) et l'alerte part si l'échec
  persiste.
- `quality_controls` et `quality_gold` sortent en **code 1 si un seul contrôle échoue** (dernière ligne `QUALITY_STATUS=FAILED`). Il affiche le détail et
  l'enregistre dans `lakehouse.audit.controles_qualite` (une ligne par contrôle et par date :
  `controle`, `table_controlee`, `detail`, `valeur`, `seuil`, `statut` = `OK` / `ECHEC`).
- Incident observé une fois (10/12/2026) : la JVM du driver s'est arrêtée sur une erreur de
  segmentation de son ramasse-miettes (Java 11, conteneur limité à 768 Mo), avant tout calcul ;
  la relance identique a réussi. Prévoir au moins 2 `retries` sur les tâches Spark.
- `bronze_to_silver` a besoin de la variable `PSEUDONYMIZATION_SALT` dans le conteneur
  `spark-master` (déjà transmise par `infra/spark/compose.yml`) ; sinon il s'arrête avant tout
  traitement.

## Contrôles qualité (`quality_checks.py`)

Une seule implémentation (l'ancien `quality_controls.py` y a été fusionné), lancée deux fois par
le DAG. Détail par table et justification : [`docs/data_engineering.md`](../../docs/data_engineering.md#6-contrôles-qualité).

| Contrôle | Ce qui est vérifié | Silver | Gold | Seuil |
|---|---|---:|---:|---|
| volume | chaque table contrôlée a au moins une ligne | 7 | 9 | ≥ 1 |
| **unicite** | aucune clé métier en double | 7 | 9 | 0 doublon |
| **non_nul** | colonnes obligatoires (identifiants, dates, montants, origine…) | 24 | 21 | 0 valeur nulle |
| bornes | prix et montants > 0, port et paiements ≥ 0, notes 1-5, numéros ≥ 1, parts 0-1 | 7 | 6 | 0 valeur hors bornes |
| integrite | clés étrangères silver (commande, client, produit, vendeur) et gold (4 dimensions) | 6 | 4 | 0 orpheline |
| **fraicheur** | silver : données réelles de la date d'exécution ; gold : dernier instantané Iceberg de moins de `--max-age-hours` (24 h) | 1 | 5 | 0 jour, ≤ 24 h |
| quarantaine | part des lignes rejetées le jour même | 1 | – | `--max-quarantine-ratio` (DAG : 10 %, défaut : 1 %) |

En gras, les 3 contrôles exigés par le sujet (étape 9).

Requête utile au tableau de bord ou à `verify.sh` :

```sql
SELECT _run_date, statut, count(*) FROM lakehouse.audit.controles_qualite GROUP BY _run_date, statut ORDER BY _run_date DESC;
```

## Lancement de `spark-submit` depuis Airflow

Le conteneur Airflow n'a pas Spark, et PySpark exige la même version mineure de Python pour le
driver et les exécuteurs (3.8 dans l'image Spark, 3.12 dans Airflow). Le DAG lance donc les jobs
**dans `spark-master`** par `docker exec`, grâce au socket Docker monté uniquement dans
`airflow-scheduler`. C'est simple et reprend exactement les commandes ci-dessus, mais le socket
donne des droits équivalents à root sur l'hôte : acceptable en local, à remplacer en production
(proxy de socket restreint, `SSHOperator`, ou image Airflow avec un client Spark).
