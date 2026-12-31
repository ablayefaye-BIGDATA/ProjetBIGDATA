# DataPulse – Groupe N – Thème T4 (Commerce en ligne, Olist)

Projet Big Data, Master 2 Informatique Génie Logiciel, UASZ, 2025-2026 (Pr Marie NDIAYE).

Plateforme qui croise un historique de commerce en ligne (traité en batch) avec un flux d'événements en continu (traité en temps réel) pour publier des indicateurs sur un tableau de bord.

## Membres

| Membre | Rôle | Dossiers principaux |
|---|---|---|
| Ablaye FAYE | Responsable de l'intégration : infrastructure Docker, hébergement, HTTPS, sécurité, DAG Airflow, `verify.sh`, `GRADING.md` | `infra/`, `airflow/`, `verify.sh`, `GRADING.md` |
| Omar FAYE | Ingestion batch, jobs PySpark bronze → silver → gold, tables Iceberg, schéma en étoile, MapReduce, tests PySpark | `ingestion/`, `spark/batch/`, `sql/`, `mapreduce/`, `tests/` |
| Mouhamed SOW | Producteur Kafka, générateurs, Spark Streaming, restitution MongoDB, tableau de bord Metabase | `ingestion/`, `spark/streaming/`, `serving/`, `dashboard/` |

## Liens

- Dépôt : https://github.com/ablayefaye-BIGDATA/ProjetBIGDATA
- Plateforme déployée (VPS `2.31.1.163`, HTTP sans domaine) :
  - Tableau de bord Metabase (via proxy Caddy) : http://2.31.1.163:8088/dashboard/2
  - Vue live 60 s : http://2.31.1.163:8088/dashboard-live?src=/dashboard
  - Airflow : http://2.31.1.163:8081
  - Spark UI (basic auth `admin` / `correcteur`) : http://2.31.1.163:8082
  - HDFS NameNode (basic auth `admin` / `correcteur`) : http://2.31.1.163:8083
  - Kafdrop, interface Kafka (basic auth `admin` / `correcteur`) : http://2.31.1.163:8084
  - Identifiants : annexe confidentielle du rapport (jamais dans Git)
- Vidéo de démonstration : \<lien non répertorié\> (à compléter)
- Fiche de vérification pour le correcteur : voir [GRADING.md](GRADING.md)


## Pull requests, CI/CD et déploiement

### Principe
Tout ce qui est **fusionné dans `main` est déployé en production** (si le déploiement est activé). Rien n'arrive dans `main` sans passer par une pull request, relue et validée par les contrôles automatiques.

```
branche feat/xxx ──► pull request ──► contrôles automatiques + relecture ──► fusion dans main ──► déploiement
```

### Règles de pull request
1. **Personne ne commite directement sur `main`.** Une branche par tâche, puis une pull request.
2. **Nom de branche** : `feat/<sujet>`, `fix/<sujet>`, `docs/<sujet>`, `test/<sujet>`, `chore/<sujet>` ou `refactor/<sujet>` (minuscules, chiffres, tirets). Exemple : `feat/batch-bronze-olist`.
3. **Titre de la pull request** : `type(portée): description`. Exemple : `feat(infra): ajout du catalogue Iceberg`.
4. **Chaque commit** suit le même format : `feat:`, `fix:`, `docs:`, `test:`, `chore:` ou `refactor:`.
5. **Description obligatoire** : remplir le modèle proposé automatiquement (description, comment tester, checklist). Toutes les cases de la checklist doivent être cochées.
6. **Une approbation minimum** d'un autre membre du groupe. On ne valide pas sa propre pull request.
7. **Tous les contrôles automatiques doivent être verts** et **toutes les discussions résolues** avant la fusion.
8. **Interdits dans une pull request** : fichiers `.env`, clés (`.pem`, `.key`), données (`.csv`, `.parquet`, hors dossier `tests/`).
9. **Petites pull requests** : une pull request, un sujet. Elle doit pouvoir se relire en quelques minutes.
10. Si un contrôle échoue, on corrige dans la même branche (un nouveau commit relance les contrôles). On ne contourne jamais une règle.

### Ce que vérifient les pipelines (dossier `.github/workflows/`)

| Fichier | Quand | Contrôle |
|---|---|---|
| `pr-rules.yml` | Sur chaque pull request | Nom de branche, titre, messages de commit, description et checklist, fichiers interdits |
| `ci-cd.yml`, job *Qualité du code* | Pull request et `main` | Syntaxe YAML, `shellcheck` sur `verify.sh`, validité de `docker compose config` |
| `ci-cd.yml`, job *Détection de secrets* | Pull request et `main` | Recherche de mots de passe et clés dans tout l'historique Git (gitleaks) |
| `ci-cd.yml`, job *Tests unitaires* | Pull request et `main` | `pytest tests/` |
| `ci-cd.yml`, job *Déploiement en production* | Uniquement après fusion dans `main` | Mise à jour du serveur, redémarrage des services, retour arrière automatique en cas d'échec |

### Réglages GitHub à faire une fois (responsable de l'intégration)
**Settings → Branches → Add branch ruleset (ou Add rule) sur `main`** :
- Require a pull request before merging, avec **1 approbation** minimum
- Dismiss stale pull request approvals when new commits are pushed
- Require conversation resolution before merging
- Require status checks to pass before merging, en sélectionnant : *Règles de pull request*, *Qualité du code*, *Détection de secrets*, *Tests unitaires* (ces noms n'apparaissent dans la liste qu'après un premier passage des pipelines)
- Require branches to be up to date before merging
- Block force pushes et restrict deletions
- Cocher aussi « Do not allow bypassing the above settings » pour que la règle s'applique à tous
- **Settings → General → Pull Requests** : n'autoriser que *Squash merging* et activer *Automatically delete head branches*

### Déploiement en production
Le déploiement est **désactivé tant que `DEPLOY_ENABLED` n'est pas à `true`** (l'hébergement n'est pas encore décidé). Pour l'activer :

1. **Sur le serveur** : Docker et Docker Compose installés, un utilisateur de déploiement dans le groupe `docker`, le dépôt cloné dans un dossier sans espace (par exemple `/opt/datapulse`), et le fichier `.env` créé **à la main sur le serveur** (jamais dans Git) à partir de `.env.example`.
2. **Créer une clé SSH dédiée** : `ssh-keygen -t ed25519 -f deploy_key -N ""`. Ajouter `deploy_key.pub` dans `~/.ssh/authorized_keys` de l'utilisateur de déploiement.
3. **Récupérer l'empreinte du serveur** : `ssh-keyscan -p 22 <adresse-du-serveur>`.
4. **Dans GitHub, Settings → Secrets and variables → Actions** :
   - Secrets : `SSH_PRIVATE_KEY` (contenu de `deploy_key`) et `SSH_KNOWN_HOSTS` (sortie de `ssh-keyscan`)
   - Variables : `SSH_HOST`, `SSH_USER`, `DEPLOY_PATH`, `SSH_PORT` (optionnelle, 22 par défaut) et enfin `DEPLOY_ENABLED = true`
5. Supprimer ensuite la clé privée de votre machine.

À chaque fusion dans `main`, le serveur récupère la version exacte validée, reconstruit et relance les conteneurs, attend 30 secondes puis vérifie qu'aucun service ne redémarre en boucle ou ne s'est arrêté en erreur. **Si un service est en échec, la version précédente est remise automatiquement** et le déploiement est marqué en échec. Les données (volumes HDFS, Kafka, MongoDB) ne sont jamais effacées par un déploiement.

### Limites à connaître
- Un déploiement reste un redémarrage : de courtes interruptions du tableau de bord sont possibles.
- Un retour arrière remet le **code** de la version précédente, pas les données : une migration de données se prépare à part.
- Si le serveur n'est pas joignable depuis Internet en SSH (machine d'un membre derrière Cloudflare Tunnel), il faut un *runner* GitHub auto-hébergé sur cette machine (voir la documentation GitHub Actions « self-hosted runners »).

## Architecture

```
Voie batch :  Olist + historique généré → Airflow (Python) → HDFS → Iceberg bronze → silver → gold (PySpark)
Voie temps réel : générateur Python → Kafka (3 partitions) → Spark Structured Streaming → Iceberg gold + MongoDB
Restitution : MongoDB → Metabase (HTTPS, compte correcteur en lecture seule)
Orchestration : Airflow (batch quotidien + supervision du streaming)
```

(Ajouter ici le schéma d'architecture au format image.)

## Où en est le projet

| Brique | État | Détail |
|---|---|---|
| Dépôt GitHub et squelette | ✅ Fait | Arborescence imposée par le sujet, CI, modèle de `GRADING.md` |
| Kafka (KRaft, 1 broker) + Kafdrop | ✅ Fait | `infra/kafka/compose.yml` |
| HDFS (1 NameNode + 1 DataNode, réplication 1) | ✅ Fait | `infra/hadoop/compose.yml` |
| Spark (1 master + 1 worker + streaming) | ✅ Fait | `infra/spark/compose.yml`, test d'écriture/lecture HDFS réussi, service `spark-streaming` |
| Catalogue Iceberg (Hadoop) | ✅ Fait | `infra/spark/spark-defaults.conf`, catalogue nommé `lakehouse` |
| Airflow + PostgreSQL | ✅ Fait | Ablaye : `hello_datapulse` + `datapulse_daily`, contrôles qualité bloquants, retries ; run production à exécuter |
| MongoDB + Metabase | ✅ Infra + dashboard | Ablaye : dashboard 8 cartes, correcteur lecture seule ; Mouhamed : données serving à alimenter |
| Ingestion batch, jobs PySpark, schéma en étoile | ✅ Fait | Omar : bronze, silver et gold (schéma en étoile, indicateurs 6 à 9, références 4 et 5, cartes batch), time travel et évolution de schéma démontrés, 8 requêtes SQL, comparaison MapReduce / Spark, 107 contrôles qualité, chargement MongoDB ; documentation : [`docs/data_engineering.md`](docs/data_engineering.md) |
| Producteur Kafka, streaming, restitution | ✅ Fait | Ablaye : intégration producer + topic 3 partitions + verify (code producer : Mouhamed) ; Mouhamed : streaming et restitution |
| `verify.sh`, hébergement, HTTPS | 🔄 Partiel | Ablaye : `verify.sh`, proxy Caddy, déploiement VPS `2.31.1.163` en HTTP (8081, 8082–8084, 8088) avec `basic_auth`, HTTPS interne + template production `infra/proxy/compose.prod.yml` ; domaine/TLS restant |

Cette table est mise à jour à chaque fusion dans `main`.

## Prérequis

- Docker Desktop (avec WSL2 sous Windows) et **Docker Compose 2.20 ou plus** (`docker compose version`)
- Git
- Au moins **10 Go de mémoire alloués à Docker** pour faire tourner toute la plateforme (Docker Desktop → Settings → Resources, ou `.wslconfig` sous Windows)
- Python 3.11 pour les tests locaux

## Installation pas à pas

1. Cloner le dépôt :
   ```bash
   git clone https://github.com/ablayefaye-BIGDATA/ProjetBIGDATA.git
   cd ProjetBIGDATA
   ```
2. Configurer votre identité Git (chaque membre commite avec son propre compte) :
   ```bash
   git config user.name "Votre Nom"
   git config user.email "votre-email-github"
   ```
3. Créer votre fichier de configuration local :
   ```bash
   cp .env.example .env
   ```
   Renseignez des mots de passe réels dans `.env`. **Ce fichier ne doit jamais être commité** (il est dans `.gitignore`).
4. Démarrer la plateforme :
   ```bash
   docker compose up -d
   docker compose ps
   ```
   Le premier démarrage télécharge plusieurs images lourdes (compter plusieurs minutes).
5. Charger les données :
   - **Olist → HDFS (fichiers bruts)** : téléchargement automatique depuis Kaggle (sans clé API ; sinon renseigner `KAGGLE_USERNAME` et `KAGGLE_KEY`), dépôt dans `/datalake/bronze/olist/date=AAAA-MM-JJ/` via WebHDFS. Idempotent : une relance pour la même date ne refait rien.
     ```bash
     docker exec airflow-scheduler python /opt/airflow/ingestion/olist/download_olist.py --date 2026-12-07
     ```
   - **HDFS → tables Iceberg bronze** (`lakehouse.bronze.olist_*`, 9 tables, environ 1,55 million de lignes, colonnes en texte, partition `_ingest_date`) :
     ```bash
     docker exec spark-master /opt/spark/bin/spark-submit \
       --master spark://spark-master:7077 --executor-memory 1g --total-executor-cores 1 \
       /opt/spark-apps/batch/olist_to_bronze.py --date 2026-12-07
     ```
   - **Historique synthétique** (Olist seul fait 1,55 million de lignes, le sujet en exige 5 millions) : chaque commande Olist valide (au moins un article et un paiement, dates dans l'ordre) est copiée 8 fois ; la copie n°k est décalée de k années en semaines entières (heure et jour de semaine exacts, mois à 3 jours près), avec un prix à ±10 % et des paiements dont le total égale exactement articles + port. Résultat : environ 4,03 millions de lignes dans `/datalake/bronze/synth/date=…/`, puis dans `lakehouse.bronze.synth_*` (5 tables). Total bronze : environ 5,59 millions de lignes. Chaque ligne bronze porte une colonne `origine` (`reel` ou `synthetique`). Déterministe (graine 42) et idempotent.
     ```bash
     docker exec spark-master /opt/spark/bin/spark-submit \
       --master spark://spark-master:7077 --executor-memory 1g --total-executor-cores 1 \
       /opt/spark-apps/batch/generate_synth_history.py --date 2026-12-07 --replicas 8
     docker exec spark-master /opt/spark/bin/spark-submit \
       --master spark://spark-master:7077 --executor-memory 1g --total-executor-cores 1 \
       /opt/spark-apps/batch/olist_to_bronze.py --date 2026-12-07 --source synth
     ```
   - **Producteur Kafka** (clics, paniers, commandes synthétiques, clé `session_id`) : le service `producer` tourne en permanence à 20 événements/s et le service one-shot `kafka-init` crée le topic `datapulse_events` avec 3 partitions.
     ```bash
     docker compose up -d kafka-init producer
     docker logs producer --tail 20
     docker exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 \
       --describe --topic datapulse_events
     ```
     Le message est du JSON sans PII lisible dans `verify.sh` (`session_id` et `customer_id` masqués en `[REDACTED]`).
   - **Bronze → silver** (nettoyage, typage, pseudonymisation des clients, quarantaine) : nécessite `PSEUDONYMIZATION_SALT` dans `.env` (transmis au conteneur `spark-master`, à recréer avec `docker compose up -d spark-master` après modification). Les lignes rejetées vont dans `lakehouse.silver.quarantaine` avec leur motif. Environ 8 minutes sur le profil léger.
     ```bash
     docker exec spark-master /opt/spark/bin/spark-submit \
       --master spark://spark-master:7077 --driver-memory 512m --executor-memory 1g --total-executor-cores 1 \
       /opt/spark-apps/batch/bronze_to_silver.py --date 2026-12-07
     ```
   - **Silver → gold** (schéma en étoile `fait_ventes` + `dim_temps`, `dim_produit`, `dim_geographie`, `dim_vendeur` ; indicateurs 6 à 9 `ind_*` ; références des indicateurs croisés 4 et 5 `ref_*`, calculées sur les seules données réelles). Aucune donnée personnelle en gold.
     ```bash
     docker exec spark-master /opt/spark/bin/spark-submit \
       --master spark://spark-master:7077 --driver-memory 512m --executor-memory 1g --total-executor-cores 1 \
       /opt/spark-apps/batch/silver_to_gold.py
     ```
   - **Démonstration du time travel** (mise à jour erronée simulée, lecture `VERSION AS OF` / `TIMESTAMP AS OF`, retour arrière) : même commande avec `/opt/spark-apps/batch/demo_time_travel.py`.
   - **Démonstration de l'évolution de schéma** (`ALTER TABLE … ADD COLUMN`, élargissement de type, renommage, sans réécriture des fichiers ; ancien schéma relu par `VERSION AS OF`, sur la table `lakehouse.demo.ventes_evolution`) : même commande avec `/opt/spark-apps/batch/demo_schema_evolution.py`.
   - **Requêtes analytiques** (8 requêtes Spark SQL commentées sur le schéma en étoile, dont un contrôle de cohérence des cartes du tableau de bord, `sql/analyses/requetes_gold.sql`) : même commande avec `/opt/spark-apps/batch/run_sql.py /opt/sql/analyses/requetes_gold.sql` (le dossier `sql/` est monté sur `/opt/sql` ; recréer `spark-master` une fois avec `docker compose up -d spark-master`).
   - **Comparaison MapReduce / Spark** (indicateur 6 calculé par 2 jobs Hadoop Streaming puis par Spark, résultats vérifiés identiques) : `bash mapreduce/run_comparison.sh 2026-12-07`. Résultats et analyse dans [`mapreduce/README.md`](mapreduce/README.md).
   - **Contrôles qualité** (107 contrôles : volume, unicité, non-nul, bornes, intégrité, fraîcheur, quarantaine ; résultats dans `lakehouse.audit.controles_qualite`, code de sortie 1 en cas d'échec) : même commande `spark-submit` avec `/opt/spark-apps/batch/quality_checks.py --date 2026-12-07 [--layer silver|gold]`.
   - **Cartes batch → MongoDB** (`gold.serving_indicateurs_batch` copiée dans `datapulse.indicateurs`) : même commande avec `--packages org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.6.1,org.mongodb.spark:mongo-spark-connector_2.12:10.4.0 /opt/spark-serving/load_serving_batch.py --date 2026-12-07` (script `serving/load_serving_batch.py`, dossier `serving/` monté sur `/opt/spark-serving`). Enchaînement et commandes du DAG quotidien : [`spark/batch/README.md`](spark/batch/README.md).
6. Vérifier : `./verify.sh` puis `make test` (ou `make test-docker` si Python 3.11 + Java 17 ne sont pas installés localement)

**Chaque membre fait tourner sa propre copie de la plateforme sur sa machine** : les données et les topics créés chez l'un ne sont pas visibles chez les autres. Seul le code est partagé, via GitHub.

## Services et adresses

En local, les ports sont liés à `127.0.0.1` (votre machine). Sur le VPS `2.31.1.163`, seuls les ports **8081** (Airflow) et **8082, 8083, 8084, 8088** (proxy Caddy, avec `basic_auth`) sont exposés publiquement en HTTP ; les ports 3000, 8080, 9000, 9870, 27017 et 8443–8446 restent liés à `127.0.0.1`. Les adresses internes sont celles à utiliser **entre conteneurs**, par exemple dans vos jobs Spark.

| Service | Interface locale | Interface publique (VPS `2.31.1.163`) | Adresse interne (Docker) |
|---|---|---|---|
| Kafka | n/a | non exposé | `kafka:9092` (services internes PLAINTEXT local) ; `kafka:9094` (SASL/SCRAM) |
| Kafdrop (interface Kafka) | http://localhost:8084 (proxy `admin`) ; http://localhost:9000 (direct local) | http://2.31.1.163:8084 (proxy `basic_auth`) | `kafka:9092` local admin ; `kafka:9094` correcteur SASL read-only |
| HDFS NameNode | http://localhost:8083 (proxy `basic_auth`) ; http://localhost:9870 (direct local) | http://2.31.1.163:8083 (proxy `basic_auth`) | `hdfs://namenode:8020` |
| Spark master | http://localhost:8082 (proxy `basic_auth`) ; http://localhost:8080 (direct local) | http://2.31.1.163:8082 (proxy `basic_auth`) | `spark://spark-master:7077` |
| Spark streaming | n/a (logs `docker compose logs spark-streaming`) | non exposé | `spark://spark-master:7077`, Kafka, HDFS, MongoDB |
| Catalogue Iceberg | n/a | non exposé | catalogue `lakehouse` (tables `lakehouse.bronze.*`, `lakehouse.silver.*`, `lakehouse.gold.*`) |
| Airflow | http://localhost:8081 | http://2.31.1.163:8081 | n/a |
| MongoDB | `localhost:27017` | non exposé | `mongo:27017` |
| Metabase | http://localhost:3000 | via le proxy : http://2.31.1.163:8088/dashboard/2 (port 3000 non exposé) | n/a |
| Proxy Caddy | http://localhost:8088/dashboard-live?src=/dashboard ; `https://localhost:8443` | http://2.31.1.163:8088/dashboard ; http://2.31.1.163:8088/dashboard-live?src=/dashboard | `https://localhost:8444` Spark ; `https://localhost:8445` HDFS ; `https://localhost:8446` Kafka |
| Producer Kafka | n/a (logs `docker compose logs producer`) | non exposé | `kafka:9092`, topic `datapulse_events` |

## Commandes utiles

```bash
docker compose up -d            # démarrer
docker compose ps               # état des services
docker compose logs <service> --tail 30
docker compose down             # arrêter (les données sont conservées)
docker compose down -v          # arrêter ET effacer les données (volumes) : à éviter
docker stats --no-stream        # consommation mémoire (budget total : 11 Go)
```

Lancer un job Spark (le dossier `spark/` du dépôt est visible dans le conteneur sous `/opt/spark-apps`) :
```bash
docker exec spark-master /opt/spark/bin/spark-submit \
  --master spark://spark-master:7077 --executor-memory 1g --total-executor-cores 1 \
  /opt/spark-apps/batch/<votre_job>.py
```

Explorer HDFS :
```bash
docker exec namenode hdfs dfs -ls /datalake
```

Créer un topic Kafka à 3 partitions :
```bash
docker exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 \
  --create --topic <nom> --partitions 3 --replication-factor 1
```

## Ce que chacun doit faire maintenant

### Omar : batch et lakehouse
1. Écrire le script de téléchargement automatique d'Olist dans `ingestion/` (pas de copie manuelle) et le dépôt des fichiers bruts dans `/datalake/bronze/olist/date=AAAA-MM-JJ/` sur HDFS. L'ingestion doit être **idempotente** (la relancer pour la même date ne duplique rien).
2. Créer vos tables Iceberg avec le catalogue `lakehouse` (exemple dans `spark/batch/iceberg_smoke_test.py`).
3. Écrire les jobs PySpark bronze → silver → gold dans `spark/batch/` : typage, dédoublonnage, valeurs manquantes, **pseudonymisation des identifiants clients dès la zone silver** (hachage avec sel lu depuis `.env`), table `quarantaine` pour les rejets.
4. Déposer les requêtes SQL commentées dans `sql/`, le job MapReduce comparatif dans `mapreduce/`, et au moins 5 tests PySpark dans `tests/`.

### Pipeline quotidien `datapulse_daily`

DAG Airflow `datapulse_daily`, planification `@daily`, `catchup=False`, `max_active_runs=1`, retries 2, paused par défaut. Chaîne : `download_olist` → `bronze_olist` → `synth_history` → `bronze_synth` → `silver` → `quality_controls` → `gold` → `quality_gold` → `serving_batch`. `synth_history` génère un historique synthétique additionnel (`replicas=8`) à partir d'Olist ; il ne remplace pas les données réelles. Les tâches Spark sont lancées via `docker exec spark-master` ; le socket Docker est monté dans Airflow (accès root-équivalent, à protéger en production).

Contrôles bloquants (`spark/batch/quality_checks.py`, une seule implémentation, `QUALITY_STATUS=OK` / `QUALITY_STATUS=FAILED`) lancés deux fois : `--layer silver` (tâche `quality_controls`, avant le gold) puis `--layer gold` (tâche `quality_gold`, avant la publication) : tables présentes et non vides, clés métier non nulles/uniques, valeurs et notes dans leurs bornes, références commande/client/produit/vendeur et dimensions, fraîcheur, taux de quarantaine `max_quarantine_ratio=0.10`. Le job ne corrige rien ; toute violation fait échouer la tâche. `serving_batch` publie ensuite les cartes batch dans MongoDB. Détail : [`docs/data_engineering.md`](docs/data_engineering.md).

```bash
docker exec airflow-scheduler airflow dags list-import-errors
docker exec airflow-scheduler airflow dags show datapulse_daily
docker exec airflow-scheduler airflow dags trigger datapulse_daily
```

Prérequis pour un run complet : accès Kaggle si nécessaire, données Olist téléchargeables, ressources Spark, disponibilité HDFS, `PSEUDONYMIZATION_SALT`, service `spark-streaming` démarré et producer actif. Un run exige que les contrôles aient réellement des données à valider.

### Mouhamed : temps réel et restitution
1. ~~Producteur Kafka~~ **code Mouhamed, service intégré par Ablaye** : `ingestion/producer.py` + `infra/ingestion` (JSON, clé `session_id`, 3 partitions, 20 evt/s). Le producer tourne dans le réseau Docker.
2. ~~Écrire le job Spark Structured Streaming~~ **Fait** : `spark/streaming/streaming_indicateurs.py`, fenêtres, watermark, checkpoints HDFS et service permanent `spark-streaming`.
3. ~~Définir le modèle MongoDB et alimenter `datapulse.indicateurs`~~ **Fait** : `serving/load_serving_batch.py` charge les cartes batch, `spark/streaming/streaming_indicateurs.py` publie le temps réel et `serving/check_serving_health.sh` supervise la fraîcheur.

### Ablaye : infrastructure et intégration
Fait : Airflow + PostgreSQL (infra + `datapulse_daily` + contrôles qualité), MongoDB + Metabase (infra), dashboard 8 cartes, vue live, compte `correcteur` lecture seule, proxy local Caddy HTTP/HTTPS + authentification, `verify.sh`, `GRADING.md`.
Correcteur supplémentaire : Kafka `correcteur` SASL/SCRAM read-only + ACL, HDFS `correcteur` ACL `r-x`, MongoDB `correcteur` rôle `read`, Metabase `correcteur` Viewer/read-only, Airflow `correcteur` Viewer. Spark n'a pas d'autorisation lecture seule backend.
Restant : hébergement HTTPS/domaine réel, production Kafka SASL_SSL/mTLS + ACL renforcées, HDFS Kerberos/KDC ou Knox/Ranger + TLS, relecture des pull requests. (Run réel local de bout en bout déjà exécuté : `datapulse_daily` 2026-12-09 en `success`, 44 documents batch chargés, streaming 7/7 frais.)

## Règles de travail

- **Une branche par tâche** (`feat/<partie>-<sujet>`, par exemple `feat/batch-bronze-olist`), puis une **pull request** relue par un autre membre. **Personne ne commite directement sur `main`.**
- Messages de commit préfixés : `feat:`, `fix:`, `docs:`, `test:`, `chore:`.
- Quand vous ajoutez un vrai fichier dans un dossier, supprimez son `.gitkeep`.
- **Aucun mot de passe ni clé dans Git** (pénalité de −2 points si un secret figure dans l'historique). Tout passe par `.env` (local, ignoré) et `.env.example` (modèle sans valeur réelle).
- Pas de données volumineuses dans Git (CSV, Parquet) : un script de téléchargement suffit.
- Pour ajouter un service Docker : un fichier `infra/<service>/compose.yml`, déclaré dans la liste `include:` du `docker-compose.yml` racine. Chaque service a un `mem_limit`, `restart: unless-stopped`, et ses ports liés à `127.0.0.1`.
- Budget mémoire total de la plateforme : **moins de 11 Go**. Relevez `docker stats` après chaque ajout.
- Chaque membre doit pouvoir **expliquer tout le code du dépôt**. Tout usage d'outils d'IA générative est à déclarer dans l'annexe E du rapport.

## Arborescence

```
.
├── README.md, GRADING.md, docker-compose.yml, .env.example, Makefile, verify.sh
├── infra/            # un sous-dossier par service (kafka, hadoop, spark, airflow, mongo, metabase, proxy)
├── ingestion/        # producteur Kafka, générateurs, scripts de téléchargement
├── spark/batch/      # jobs bronze → silver → gold
├── spark/streaming/  # job Structured Streaming
├── mapreduce/        # job comparatif et mesures
├── sql/              # DDL Iceberg et requêtes analytiques commentées
├── airflow/dags/     # DAG
├── serving/          # modèle MongoDB, scripts de chargement
├── dashboard/        # export du tableau de bord
├── api/              # facultatif (API REST avec /health)
├── tests/            # tests unitaires PySpark et contrôles qualité
└── .github/workflows/  # intégration continue
```

## Sources et licences

- **Brazilian E-Commerce Public Dataset by Olist** (Kaggle) : licence CC BY-NC-SA 4.0, à confirmer sur la page du jeu de données.
- **Générateurs** (historique synthétique `spark/batch/generate_synth_history.py`, calé sur Olist ; clics, paniers, commandes) : code du groupe. Les données synthétiques dérivent d'Olist et restent soumises à sa licence CC BY-NC-SA 4.0.
