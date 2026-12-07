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
- Plateforme en ligne : https://\<domaine\> (à compléter après le déploiement)
- Vidéo de démonstration : \<lien non répertorié\> (à compléter)
- Fiche de vérification pour le correcteur : voir [GRADING.md](GRADING.md)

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
| Spark (1 master + 1 worker) | ✅ Fait | `infra/spark/compose.yml`, test d'écriture/lecture HDFS réussi |
| Catalogue Iceberg (Hadoop) | 🔄 En cours | `infra/spark/spark-defaults.conf`, catalogue nommé `lakehouse` |
| Airflow + PostgreSQL | ⬜ À faire | Ablaye |
| MongoDB + Metabase | ⬜ À faire | Ablaye (infra), Mouhamed (données et dashboard) |
| Ingestion batch, jobs PySpark, schéma en étoile | ⬜ À faire | Omar |
| Producteur Kafka, streaming, restitution | ⬜ À faire | Mouhamed |
| `verify.sh`, hébergement, HTTPS | ⬜ À faire | Ablaye (squelette de `verify.sh` déjà présent) |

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
5. Charger les données : *(à documenter par Omar et Mouhamed : téléchargement d'Olist et lancement du générateur)*
6. Vérifier : `./verify.sh` puis `make test`

**Chaque membre fait tourner sa propre copie de la plateforme sur sa machine** : les données et les topics créés chez l'un ne sont pas visibles chez les autres. Seul le code est partagé, via GitHub.

## Services et adresses

Les interfaces ne sont ouvertes que sur `127.0.0.1` (votre machine). Les adresses internes sont celles à utiliser **entre conteneurs**, par exemple dans vos jobs Spark.

| Service | Interface locale | Adresse interne (Docker) |
|---|---|---|
| Kafka | n/a | `kafka:9092` |
| Kafdrop (interface Kafka) | http://localhost:9000 | n/a |
| HDFS NameNode | http://localhost:9870 | `hdfs://namenode:8020` |
| Spark master | http://localhost:8080 | `spark://spark-master:7077` |
| Catalogue Iceberg | n/a | catalogue `lakehouse` (tables `lakehouse.bronze.*`, `lakehouse.silver.*`, `lakehouse.gold.*`) |
| Airflow | http://localhost:8081 *(à venir)* | n/a |
| MongoDB | `localhost:27017` *(à venir)* | `mongo:27017` |
| Metabase | http://localhost:3000 *(à venir)* | n/a |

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

### Mouhamed : temps réel et restitution
1. Écrire le producteur Kafka (JSON, clé `session_id`, gestion des erreurs et reconnexions) et le générateur de clics, paniers et commandes dans `ingestion/`. **Kafka n'est joignable que depuis le réseau Docker** (`kafka:9092`, port non publié sur votre machine) : le producteur doit donc tourner dans un conteneur. Convenez avec Ablaye du service à ajouter.
2. Créer le topic principal avec **3 partitions** et justifier la clé de partitionnement dans le rapport.
3. Écrire le job Spark Structured Streaming dans `spark/streaming/` : fenêtres temporelles, watermark, checkpoint. Il lit Kafka via le paquet `org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3` (option `--packages` de `spark-submit`).
4. Définir le modèle de données MongoDB dans `serving/` à partir des requêtes du tableau de bord, puis préparer le dashboard Metabase (export dans `dashboard/`).

### Ablaye : infrastructure et intégration
Airflow + PostgreSQL, MongoDB + Metabase, `verify.sh`, hébergement, HTTPS et sécurité, DAG Airflow et contrôles qualité, `GRADING.md`, relecture des pull requests.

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
- **Générateurs Python** (historique synthétique, clics, paniers, commandes) : code du groupe.
