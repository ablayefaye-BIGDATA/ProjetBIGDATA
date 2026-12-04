# DataPulse - Groupe N - Theme T4 (Commerce en ligne, Olist)

Projet Big Data, Master 2 Informatique Genie Logiciel, UASZ, 2025-2026 (Pr Marie NDIAYE).

## Membres
1. Nom 1 (role)
2. Nom 2 (role)
3. Nom 3 (role)
4. Nom 4 (role)

## Liens
- Plateforme : https://<domaine>
- Video de demonstration : <lien non repertorie>
- Fiche de verification pour le correcteur : voir [GRADING.md](GRADING.md)

## Architecture
Voie batch et voie temps reel alimentant un lakehouse HDFS + Apache Iceberg (bronze, silver, gold),
base de restitution MongoDB, tableau de bord Metabase, orchestration Airflow.
(Ajouter ici le schema d'architecture.)

## Installation pas a pas
1. Cloner : `git clone <url> && cd datapulse-groupeN`
2. Configurer : `cp .env.example .env` puis renseigner les valeurs
3. Demarrer : `docker compose up -d`
4. Charger les donnees : (documenter ici le telechargement d'Olist et le lancement du generateur)
5. Verifier : `./verify.sh` puis `make test`

## Arborescence
Voir l'arborescence imposee par le sujet (infra/, ingestion/, spark/, mapreduce/, sql/, airflow/dags/,
serving/, dashboard/, api/, tests/, .github/workflows/, verify.sh).

## Sources et licences
- Olist Brazilian E-Commerce (Kaggle) : licence a confirmer
- Generateurs Python : code du groupe
